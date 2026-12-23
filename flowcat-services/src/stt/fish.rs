// SPDX-License-Identifier: Apache-2.0
//! Fish Audio [realtime recognition](https://docs.fish.audio/api-reference/endpoint/websocket/asr-realtime).

use flowcat_core::error::{FlowcatError, Result};
use flowcat_core::processor::frame::{AudioFrame, Frame, Language, StartParams};
use serde_json::{json, Value};

use async_trait::async_trait;
use flowcat_core::service::{Endpointing, Session, SttCommand, SttService};
use futures::{SinkExt, StreamExt};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::mpsc,
    time::timeout,
};
use tokio_tungstenite::{tungstenite::Message, WebSocketStream};

use crate::fish::{connect, decode, encode};
use flowcat_core::processor::metrics::MetricsData;

const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
enum Detection {
    Auto,
    Vad,
    Manual,
}

/// Persistent Fish ASR. Use `open_stream` once per call, then feed mono PCM.
/// Defaults to automatic turn detection with drafts and eager interim results.
#[derive(Clone)]
pub struct FishStt {
    key: String,
    model: String,
    rate: u32,
    mode: Detection,
    language: Option<String>,
    drafts: bool,
    eager: bool,
    silence_ms: Option<u32>,
    muted: bool,
}
impl FishStt {
    pub fn new(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            model: "transcribe-stream-2".into(),
            rate: 16000,
            mode: Detection::Auto,
            language: None,
            drafts: true,
            eager: true,
            silence_ms: None,
            muted: false,
        }
    }
    pub fn endpointing(mut self, mode: Endpointing) -> Self {
        self.mode = match mode {
            Endpointing::Provider => Detection::Auto,
            Endpointing::Manual => Detection::Manual,
        };
        self
    }
    /// Use provider VAD with a fixed silence threshold and no eager events.
    pub fn vad(mut self) -> Self {
        self.mode = Detection::Vad;
        self
    }
    pub fn model(mut self, model: impl Into<String>) -> Self {
        self.model = model.into();
        self
    }
    /// Input sample rate when opening a session without calling start.
    pub fn sample_rate(mut self, rate: u32) -> Self {
        self.rate = rate;
        self
    }
    pub fn language(mut self, language: impl Into<String>) -> Self {
        self.language = Some(language.into());
        self
    }
    pub fn drafts(mut self, value: bool) -> Self {
        self.drafts = value;
        self
    }
    pub fn eager(mut self, value: bool) -> Self {
        self.eager = value;
        self
    }
    pub fn silence_timeout_ms(mut self, value: u32) -> Self {
        self.silence_ms = Some(value);
        self
    }

    fn config(&self) -> Result<Value> {
        let auto = self.mode == Detection::Auto;
        let min = if auto { 3000 } else { 300 };
        if !matches!(
            self.rate,
            8000 | 12000 | 16000 | 22050 | 24000 | 32000 | 44100 | 48000
        ) || !matches!(
            self.model.as_str(),
            "transcribe-stream-1" | "transcribe-stream-2"
        ) || self
            .silence_ms
            .is_some_and(|ms| !(min..=60000).contains(&ms))
            || self
                .language
                .as_ref()
                .is_some_and(|s| s.trim().is_empty() || s.len() > 128)
        {
            return Err(protocol("invalid configuration"));
        }
        let mut config = json!({
            "type":"config",
            "audio":{"format":"pcm_s16le","channels":1,"sample_rate":self.rate},
            "turn_detection":{"mode":self.mode,"eager":auto && self.eager},
            "results":{"drafts":self.drafts,"diarize":false,"tag_audio_events":false}
        });
        if let Some(ms) = self.silence_ms {
            config["turn_detection"]["silence_timeout_ms"] = json!(ms);
        }
        if let Some(lang) = &self.language {
            config["language_hints"] = json!([lang]);
        }
        Ok(config)
    }

    /// Run the same recognizer on an already upgraded WebSocket, e.g. a
    /// duplex stream for offline tests. The caller owns the handshake and
    /// transport limits. No API key is transmitted by this method.
    pub fn open_on<S: AsyncRead + AsyncWrite + Send + Unpin + 'static>(
        &self,
        ws: WebSocketStream<S>,
    ) -> Result<Session<SttCommand>> {
        self.config()?;
        let settings = self.clone();
        Ok(Session::spawn(32, move |rx, events| async move {
            settings.run(ws, rx, events).await
        }))
    }

    async fn run<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        mut ws: WebSocketStream<S>,
        mut rx: mpsc::Receiver<SttCommand>,
        out: mpsc::Sender<Frame>,
    ) -> Result<()> {
        let config = self.config()?;
        timeout(TIMEOUT, async {
            ws.send(encode(&config)?).await.map_err(|_| network())?;
            let start = receive(&mut ws).await?;
            let actual = &start["config"];
            if start["type"] != "session_started"
                || actual["model"] != self.model
                || actual["audio"] != config["audio"]
                || actual["turn_detection"]["mode"] != config["turn_detection"]["mode"]
            {
                return Err(protocol("session configuration mismatch"));
            }
            Ok(())
        })
        .await
        .map_err(|_| network())??;

        let (mut sink, mut stream) = ws.split();
        let write = async {
            let mut muted = self.muted;
            let mut pending_samples = 0usize;
            // Muted or ignored commands do not reset the provider's idle timer.
            let mut idle = tokio::time::Instant::now() + TIMEOUT;
            loop {
                let cmd = tokio::select! {
                    biased;
                    _ = tokio::time::sleep_until(idle) => Err(()),
                    cmd = rx.recv() => Ok(cmd),
                };
                let finishing = matches!(cmd, Ok(None | Some(SttCommand::Finish)));
                // Count only complete writes. Flush the fractional tail before
                // audio_done, while the reader can still deliver transcripts.
                if pending_samples >= self.rate as usize || (finishing && pending_samples > 0) {
                    metric(
                        &out,
                        MetricsData::SttUsage {
                            processor: self.name().into(),
                            audio_seconds: pending_samples as f64 / self.rate as f64,
                        },
                    )
                    .await?;
                    pending_samples = 0;
                }
                let msg = match cmd {
                    Err(_) => encode(&json!({"type":"keepalive"}))?,
                    Ok(None | Some(SttCommand::Finish)) => encode(&json!({"type":"audio_done"}))?,
                    Ok(Some(SttCommand::Mute(value))) => {
                        muted = value;
                        continue;
                    }
                    Ok(Some(SttCommand::AgentSpeaking(speaking))) => {
                        encode(&json!({"type":"agent_speaking","speaking":speaking}))?
                    }
                    Ok(Some(SttCommand::Finalize)) if self.mode == Detection::Manual => {
                        encode(&json!({"type":"finalize"}))?
                    }
                    Ok(Some(SttCommand::Audio(frame))) if !muted && !frame.pcm.is_empty() => {
                        pending_samples += frame.pcm.len();
                        audio_packet(&frame, self.rate)?
                    }
                    _ => continue,
                };
                timeout(TIMEOUT, sink.send(msg))
                    .await
                    .map_err(|_| network())?
                    .map_err(|_| network())?;
                idle = tokio::time::Instant::now() + TIMEOUT;
                if finishing {
                    return Ok::<_, FlowcatError>(());
                }
            }
        };
        // Keep reading while writes are backpressured. Both futures are owned
        // by the session, including during the bounded audio_done drain.
        let read = async {
            let mut turns = Turns::default();
            let mut opened = None;
            loop {
                let msg = receive(&mut stream).await?;
                if msg["type"] == "session_done" {
                    return Ok::<_, FlowcatError>(());
                }
                // Duration from the provider opening a turn to committing it,
                // including the speech itself and any endpointing delay.
                let elapsed = match msg["type"].as_str() {
                    Some("speech_start") => {
                        opened = Some(tokio::time::Instant::now());
                        None
                    }
                    Some("committed") => opened.take().map(|t| t.elapsed().as_secs_f64()),
                    _ => None,
                };
                for event in turns.accept(msg, self.mode)? {
                    out.send(event)
                        .await
                        .map_err(|_| FlowcatError::Session("Fish ASR consumer closed".into()))?;
                }
                if let Some(seconds) = elapsed {
                    metric(
                        &out,
                        MetricsData::Processing {
                            processor: self.name().into(),
                            model: Some(self.model.clone()),
                            seconds,
                        },
                    )
                    .await?;
                }
            }
        };
        tokio::pin!(read);
        tokio::select! {
            biased;
            result = write => result?,
            result = &mut read => {
                result?;
                return Err(protocol("unexpected session_done"));
            }
        }
        timeout(TIMEOUT, read).await.map_err(|_| network())?
    }
}

#[async_trait]
impl SttService for FishStt {
    fn name(&self) -> &str {
        "FishStt"
    }
    async fn start(&mut self, params: &StartParams) -> Result<()> {
        self.rate = params.audio_in_sample_rate;
        self.config().map(|_| ())
    }
    fn reports_usage(&self) -> bool {
        true
    }
    fn streaming_mode(&self) -> Option<Endpointing> {
        Some(match self.mode {
            Detection::Manual => Endpointing::Manual,
            Detection::Auto | Detection::Vad => Endpointing::Provider,
        })
    }
    fn open_stream(&mut self) -> Result<Session<SttCommand>> {
        self.config()?;
        let settings = self.clone();
        Ok(Session::spawn(32, move |rx, events| async move {
            let ws = connect("/v1/asr/realtime", &settings.key, &settings.model).await?;
            settings.run(ws, rx, events).await
        }))
    }
    async fn run_stt(&mut self, _audio: Arc<AudioFrame>) -> Result<Vec<Frame>> {
        Err(FlowcatError::Session(
            "Fish ASR requires open_stream".into(),
        ))
    }
    async fn set_muted(&mut self, muted: bool) {
        self.muted = muted;
    }
}

async fn metric(out: &mpsc::Sender<Frame>, data: MetricsData) -> Result<()> {
    out.send(Frame::Metrics(vec![data]))
        .await
        .map_err(|_| FlowcatError::Session("Fish ASR consumer closed".into()))
}

fn network() -> FlowcatError {
    FlowcatError::Network("Fish ASR disconnected or timed out".into())
}
fn protocol(reason: &str) -> FlowcatError {
    FlowcatError::Protocol(format!("Fish ASR {reason}"))
}

fn audio_packet(frame: &AudioFrame, rate: u32) -> Result<Message> {
    if frame.sample_rate != rate || frame.num_channels != 1 || frame.pcm.len() > rate as usize {
        return Err(FlowcatError::Codec(
            "Fish ASR requires at most one second of mono PCM at the configured rate".into(),
        ));
    }
    #[derive(serde::Serialize)]
    struct Audio {
        r#type: &'static str,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    }
    encode(&Audio {
        r#type: "audio",
        data: frame.pcm.iter().flat_map(|x| x.to_le_bytes()).collect(),
    })
}

async fn receive(
    stream: &mut (impl futures::Stream<Item = tokio_tungstenite::tungstenite::Result<Message>> + Unpin),
) -> Result<Value> {
    loop {
        match stream.next().await {
            Some(Ok(Message::Binary(bytes))) => {
                let msg: Value = decode(&bytes)?;
                if msg["type"] == "error" && msg["recoverable"] != true {
                    let code = msg["code"].as_u64().unwrap_or_default();
                    return Err(protocol(&format!("provider error {code}")));
                }
                return Ok(msg);
            }
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
            Some(Ok(Message::Text(_))) => return Err(protocol("expected binary event")),
            _ => return Err(network()),
        }
    }
}

#[derive(Default)]
struct Turns {
    last: Option<u64>,
    speaking: bool,
    interim: bool,
}
impl Turns {
    fn accept(&mut self, msg: Value, mode: Detection) -> Result<Vec<Frame>> {
        let kind = msg["type"]
            .as_str()
            .ok_or_else(|| protocol("missing event type"))?;
        match kind {
            "error" => {
                let code = msg["code"].as_u64().unwrap_or_default();
                return Ok(vec![Frame::Error {
                    message: format!("Fish ASR recoverable provider error {code}"),
                    fatal: false,
                    processor: Some("FishStt".into()),
                }]);
            }
            "draft" | "eager_end_of_turn" | "turn_resumed" | "committed" | "user_turn_taken"
            | "speech_start" => {}
            "session_started" => return Err(protocol("duplicate session_started")),
            _ => return Ok(vec![]),
        }
        let index = msg["turn_index"]
            .as_u64()
            .ok_or_else(|| protocol("invalid turn index"))?;
        let mut frames = vec![];
        if self.last.is_some_and(|last| index <= last) {
            return Ok(frames);
        }
        if matches!(kind, "speech_start" | "user_turn_taken") {
            // speech_start alone includes backchannels and noise.
            if matches!(
                (mode, kind),
                (Detection::Auto, "user_turn_taken") | (Detection::Vad, "speech_start")
            ) && !self.speaking
            {
                self.speaking = true;
                frames.push(Frame::UserStartedSpeaking);
            }
            return Ok(frames);
        }
        let user_id = Arc::from("user");
        let language = msg["language_code"]
            .as_str()
            .map(|s| Language(s.to_owned()));
        let text = if kind == "turn_resumed" {
            ""
        } else {
            msg["text"]
                .as_str()
                .ok_or_else(|| protocol("missing transcript"))?
        };
        if kind == "committed" {
            self.last = Some(index);
            if std::mem::take(&mut self.speaking) {
                frames.push(Frame::UserStoppedSpeaking);
            }
            let user = match msg.get("user_turn") {
                None => true,
                Some(value) => value
                    .as_bool()
                    .ok_or_else(|| protocol("invalid user_turn"))?,
            };
            if user && !text.trim().is_empty() {
                frames.push(Frame::Transcription {
                    text: text.into(),
                    user_id,
                    language,
                    final_: true,
                });
            } else if self.interim {
                frames.push(Frame::InterimTranscription {
                    text: String::new(),
                    user_id,
                    language: None,
                });
            }
            self.interim = false;
        } else {
            self.interim = !text.is_empty();
            frames.push(Frame::InterimTranscription {
                text: text.into(),
                user_id,
                language,
            });
        }
        Ok(frames)
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finals_are_unique_by_turn_even_when_words_repeat() {
        let mut state = Turns::default();
        for (index, text, user, expected) in [
            (0, "hello", true, true),
            (0, "hello", true, false),
            (1, "   ", true, false),
            (2, "okay", false, false),
            (3, "hello", true, true),
            (0, "late", true, false),
        ] {
            let frames = state.accept(json!({"type":"committed","turn_index":index,"text":text,"user_turn":user,"language_code":"en"}),Detection::Manual).unwrap();
            if expected {
                assert!(
                    matches!(&frames[..], [Frame::Transcription{text,final_:true,language:Some(Language(code)),..}] if text=="hello" && code=="en")
                );
            } else {
                assert!(frames.is_empty());
            }
        }
        assert!(state
            .accept(
                json!({"type":"committed","text":"missing index"}),
                Detection::Manual
            )
            .is_err());
    }

    #[test]
    fn auto_waits_for_user_turn_and_retracts_eager_drafts() {
        let mut state = Turns::default();
        let mut push = |kind, text| {
            state
                .accept(
                    json!({"type":kind,"turn_index":0,"text":text}),
                    Detection::Auto,
                )
                .unwrap()
        };
        assert!(push("speech_start", "").is_empty());
        assert!(push("user_backchannel", "").is_empty());
        assert!(matches!(
            &push("user_turn_taken", "")[..],
            [Frame::UserStartedSpeaking]
        ));
        for (kind, text) in [
            ("draft", "a"),
            ("draft", "ab"),
            ("eager_end_of_turn", "abc"),
            ("turn_resumed", ""),
        ] {
            assert!(
                matches!(&push(kind,text)[..],[Frame::InterimTranscription{text:t,..}] if t==text)
            );
        }
        assert!(
            matches!(&push("committed","abcd")[..],[Frame::UserStoppedSpeaking,Frame::Transcription{text,final_:true,..}] if text=="abcd")
        );
        assert!(push("draft", "late").is_empty());
    }
    use futures::FutureExt;
    use tokio::io::{duplex, DuplexStream};
    use tokio_tungstenite::tungstenite::protocol::Role;

    type Peer = WebSocketStream<DuplexStream>;

    async fn pair() -> (Peer, Peer) {
        let (a, b) = duplex(1024);
        (
            WebSocketStream::from_raw_socket(a, Role::Client, None).await,
            WebSocketStream::from_raw_socket(b, Role::Server, None).await,
        )
    }

    async fn packet(ws: &mut Peer) -> Vec<u8> {
        let Message::Binary(bytes) = ws.next().await.unwrap().unwrap() else {
            panic!("expected binary")
        };
        bytes.to_vec()
    }

    async fn read(ws: &mut Peer) -> Value {
        rmp_serde::from_slice(&packet(ws).await).unwrap()
    }

    async fn send(ws: &mut Peer, msg: Value) {
        ws.send(Message::binary(rmp_serde::to_vec_named(&msg).unwrap()))
            .await
            .unwrap();
    }

    fn ready(mode: &str) -> Value {
        json!({"type":"session_started","config":{"model":"transcribe-stream-2","audio":{"channels":1,"format":"pcm_s16le","sample_rate":16000},"turn_detection":{"mode":mode}}})
    }

    fn audio(samples: Vec<i16>) -> SttCommand {
        SttCommand::Audio(Arc::new(AudioFrame::mono(samples, 16000)))
    }

    #[tokio::test]
    async fn recoverable_error_keeps_turns_alive() {
        let (client, mut peer) = pair().await;
        let mut session = FishStt::new("key")
            .endpointing(Endpointing::Manual)
            .open_on(client)
            .unwrap();
        read(&mut peer).await;
        send(&mut peer, ready("manual")).await;
        send(
            &mut peer,
            json!({"type":"error","recoverable":true,"code":500,"message":"private"}),
        )
        .await;
        assert!(
            matches!(session.events.recv().await,Some(Frame::Error{fatal:false,message,..}) if !message.contains("private"))
        );
        for i in 0..2 {
            send(
                &mut peer,
                json!({"type":"committed","turn_index":i,"text":"yes"}),
            )
            .await;
            assert!(matches!(
                session.events.recv().await,
                Some(Frame::Transcription { final_: true, .. })
            ));
        }
    }
    #[tokio::test]
    async fn manual_session_sends_binary_pcm_then_drains_finals() {
        let stt = FishStt::new("key")
            .endpointing(Endpointing::Manual)
            .language("fr");
        let (client, mut peer) = pair().await;
        let (tx, rx) = mpsc::channel(8);
        let (out, mut events) = mpsc::channel(8);
        let server = async {
            tx.send(audio(vec![-2, 256])).await.unwrap();
            let config = read(&mut peer).await;
            assert_eq!(config["type"], "config");
            assert_eq!(config["audio"], ready("manual")["config"]["audio"]);
            assert_eq!(config["turn_detection"]["mode"], "manual");
            assert_eq!(config["language_hints"], json!(["fr"]));
            assert_eq!(config["results"]["drafts"], true);
            assert!(peer.next().now_or_never().is_none());
            send(&mut peer, ready("manual")).await;
            send(&mut peer, json!({"type":"speech_start","turn_index":0})).await;
            assert_eq!(
                packet(&mut peer).await,
                b"\x82\xa4type\xa5audio\xa4data\xc4\x04\xfe\xff\x00\x01"
            );
            tx.send(SttCommand::Finalize).await.unwrap();
            assert_eq!(read(&mut peer).await, json!({"type":"finalize"}));
            send(
                &mut peer,
                json!({"type":"draft","turn_index":0,"text":"sal"}),
            )
            .await;
            assert!(
                matches!(events.recv().await,Some(Frame::InterimTranscription{text,..}) if text=="sal")
            );
            tx.send(SttCommand::Finish).await.unwrap();
            assert_eq!(read(&mut peer).await, json!({"type":"audio_done"}));
            send(
                &mut peer,
                json!({"type":"committed","turn_index":0,"text":"salut"}),
            )
            .await;
            send(&mut peer, json!({"type":"session_done"})).await;
            let mut final_seen = false;
            let mut duration = None;
            let mut processing = None;
            while let Some(event) = events.recv().await {
                match event {
                    Frame::Transcription {
                        text, final_: true, ..
                    } => {
                        assert_eq!(text, "salut");
                        assert!(!final_seen);
                        final_seen = true;
                    }
                    Frame::Metrics(data) => {
                        for metric in data {
                            match metric {
                                MetricsData::SttUsage { audio_seconds, .. } => {
                                    duration = Some(audio_seconds)
                                }
                                MetricsData::Processing { seconds, .. } => {
                                    processing = Some(seconds)
                                }
                                _ => panic!("unexpected metric"),
                            }
                        }
                    }
                    _ => panic!("unexpected manual event"),
                }
            }
            assert_eq!(duration, Some(2.0 / 16000.0));
            assert!(processing.is_some_and(|s| s >= 0.0));
            assert!(final_seen && stt.reports_usage());
        };
        let (result, ()) = timeout(Duration::from_secs(2), async {
            tokio::join!(stt.run(client, rx, out), server)
        })
        .await
        .unwrap();
        result.unwrap();
    }

    #[tokio::test]
    async fn auto_keeps_silence_and_skips_local_finalization_and_muted_audio() {
        let stt = FishStt::new("key")
            .silence_timeout_ms(4000)
            .drafts(false)
            .eager(true);
        let (client, mut peer) = pair().await;
        let (tx, rx) = mpsc::channel(8);
        let (out, _events) = mpsc::channel(1);
        let server = async {
            let config = read(&mut peer).await;
            assert_eq!(
                config["turn_detection"],
                json!({"mode":"auto","eager":true,"silence_timeout_ms":4000})
            );
            assert_eq!(config["results"]["drafts"], false);
            send(&mut peer, ready("auto")).await;
            for cmd in [
                SttCommand::Mute(true),
                audio(vec![456]),
                SttCommand::Mute(false),
                audio(vec![0]),
                SttCommand::Finalize,
                SttCommand::AgentSpeaking(true),
                SttCommand::Finish,
            ] {
                tx.send(cmd).await.unwrap();
            }
            assert_eq!(
                packet(&mut peer).await,
                b"\x82\xa4type\xa5audio\xa4data\xc4\x02\x00\x00"
            );
            assert_eq!(
                read(&mut peer).await,
                json!({"type":"agent_speaking","speaking":true})
            );
            assert_eq!(read(&mut peer).await, json!({"type":"audio_done"}));
            send(&mut peer, json!({"type":"session_done"})).await;
        };
        let (result, ()) = timeout(Duration::from_secs(2), async {
            tokio::join!(stt.run(client, rx, out), server)
        })
        .await
        .unwrap();
        result.unwrap();
    }

    #[tokio::test]
    async fn rejects_mismatched_startup_provider_errors_and_early_disconnect() {
        for msg in [
            ready("manual"),
            json!({"type":"error","message":"sensitive"}),
            json!({"type":"session_done"}),
            ready("auto"),
        ] {
            let stt = FishStt::new("key");
            let (client, mut peer) = pair().await;
            let (_tx, rx) = mpsc::channel(1);
            let (out, _events) = mpsc::channel(1);
            let server = async move {
                read(&mut peer).await;
                send(&mut peer, msg).await;
                drop(peer);
            };
            let (result, ()) = timeout(Duration::from_secs(2), async {
                tokio::join!(stt.run(client, rx, out), server)
            })
            .await
            .unwrap();
            assert!(!result.unwrap_err().to_string().contains("sensitive"));
        }
    }
    #[tokio::test]
    async fn invalid_settings_and_frames_fail_before_sending_audio() {
        for mut stt in [
            FishStt::new("key").sample_rate(12345),
            FishStt::new("key").model("unknown"),
            FishStt::new("key").silence_timeout_ms(2999),
            FishStt::new("key").language(" "),
        ] {
            assert!(stt.open_stream().is_err());
        }
        let mut stt = FishStt::new("key");
        stt.start(&StartParams {
            audio_in_sample_rate: 8000,
            ..Default::default()
        })
        .await
        .unwrap();
        assert_eq!(stt.config().unwrap()["audio"]["sample_rate"], 8000);
        for frame in [
            AudioFrame::mono(vec![0], 16000),
            AudioFrame::mono(vec![0; 8001], 8000),
            AudioFrame {
                pcm: vec![1, 2],
                sample_rate: 8000,
                num_channels: 2,
            },
        ] {
            assert!(audio_packet(&frame, 8000).is_err());
        }
    }

    #[tokio::test]
    async fn reads_during_blocked_write_and_cancels_both_halves() {
        let stt = FishStt::new("key");
        let (client, mut peer) = pair().await;
        let mut session = stt.open_on(client).unwrap();
        timeout(Duration::from_secs(2),async {
            read(&mut peer).await;
            // The worker waits on session_started. Fill every command slot,
            // then let the first write stall on the small duplex buffer.
            session.commands.send(audio(vec![0;8000])).await.unwrap();
            while session.commands.capacity() > 0 {
                session.commands.try_send(SttCommand::Mute(true)).unwrap();
            }
            send(&mut peer,ready("auto")).await;
            session.commands.send(SttCommand::Finish).await.unwrap();
            send(&mut peer,json!({"type":"draft","turn_index":0,"text":"partial"})).await;
            assert!(matches!(session.events.recv().await,Some(Frame::InterimTranscription{text,..}) if text=="partial"));
            session.cancel();
            assert!(session.join().await.is_err());
            assert!(matches!(peer.next().await,Some(Err(_))|None));
        }).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires FISH_API_KEY and uses billable realtime ASR"]
    async fn live_zero_pcm_completes_without_transcript() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let mut stt = FishStt::new(std::env::var("FISH_API_KEY").expect("FISH_API_KEY"))
            .endpointing(Endpointing::Manual);
        let mut session = stt.open_stream().unwrap();
        session.commands.send(audio(vec![0; 320])).await.unwrap();
        session.commands.send(SttCommand::Finish).await.unwrap();
        while let Some(frame) = session.events.recv().await {
            assert!(!matches!(frame, Frame::Transcription { .. }));
        }
        session.join().await.unwrap();
    }

    #[test]
    fn vad_owns_turns_and_uses_speech_start_without_eager_results() {
        let stt = FishStt::new("key").vad().silence_timeout_ms(700);
        assert_eq!(stt.streaming_mode(), Some(Endpointing::Provider));
        assert_eq!(
            stt.config().unwrap()["turn_detection"],
            json!({"mode":"vad","eager":false,"silence_timeout_ms":700})
        );
        let mut turns = Turns::default();
        assert!(matches!(
            &turns
                .accept(json!({"type":"speech_start","turn_index":0}), stt.mode)
                .unwrap()[..],
            [Frame::UserStartedSpeaking]
        ));
        assert!(matches!(
            &turns
                .accept(
                    json!({"type":"committed","turn_index":0,"text":"hi"}),
                    stt.mode
                )
                .unwrap()[..],
            [Frame::UserStoppedSpeaking, Frame::Transcription { .. }]
        ));
    }
}
