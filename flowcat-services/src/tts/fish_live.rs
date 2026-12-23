// SPDX-License-Identifier: Apache-2.0
//! [Fish Audio live synthesis](https://docs.fish.audio/api-reference/endpoint/websocket/tts-live).
//! Each response owns its socket. Use the streaming TTS adapter or `open_stream`.

use crate::fish::{connect, decode, encode};
use async_trait::async_trait;
use flowcat_core::processor::metrics::MetricsData;
use flowcat_core::{
    error::{FlowcatError, Result},
    processor::frame::{AudioFrame, Frame, StartParams},
    service::{Aggregation, Session, TtsCommand, TtsService},
};
use futures::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::json;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::mpsc,
    time::{timeout, Duration, Instant},
};
use tokio_tungstenite::{
    tungstenite::{
        protocol::{frame::coding::CloseCode, CloseFrame},
        Message,
    },
    WebSocketStream,
};

/// Streaming-only PCM synthesis with one voice reference.
#[derive(Clone)]
pub struct FishLiveTts {
    key: String,
    voice: String,
    model: String,
    rate: u32,
    aggregation: Aggregation,
    latency: String,
    chunk_length: Option<u16>,
    prosody: Option<(f32, f32)>,
}

impl FishLiveTts {
    /// Use an already upgraded socket (e.g. an in-memory protocol fixture).
    /// The caller owns authentication and model selection during upgrade.
    pub fn open_on<S: AsyncRead + AsyncWrite + Send + Unpin + 'static>(
        &self,
        socket: WebSocketStream<S>,
    ) -> Result<Session<TtsCommand>> {
        self.validate()?;
        let config = self.clone();
        Ok(Session::spawn(8, move |commands, events| {
            run(socket, config, commands, events)
        }))
    }
    /// Defaults to s3-pro and 24 kHz mono.
    pub fn new(key: impl Into<String>, voice: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            voice: voice.into(),
            model: "s3-pro".into(),
            rate: 24_000,
            aggregation: Aggregation::default(),
            latency: "low".into(),
            chunk_length: None,
            prosody: None,
        }
    }
    pub fn model(mut self, model: impl Into<String>) -> Self {
        self.model = model.into();
        self
    }
    pub fn with_sample_rate(mut self, rate: u32) -> Self {
        self.rate = rate;
        self
    }
    pub fn with_aggregation(mut self, aggregation: Aggregation) -> Self {
        self.aggregation = aggregation;
        self
    }

    /// Fish latency mode, one of low (default), balanced, or normal.
    pub fn with_latency(mut self, latency: impl Into<String>) -> Self {
        self.latency = latency.into();
        self
    }

    /// Provider text chunk size in characters (100 to 300).
    pub fn with_chunk_length(mut self, length: u16) -> Self {
        self.chunk_length = Some(length);
        self
    }

    /// Speed multiplier (0.5 to 2) and volume adjustment in dB (-20 to 20).
    pub fn with_prosody(mut self, speed: f32, volume: f32) -> Self {
        self.prosody = Some((speed, volume));
        self
    }

    fn start_message(&self) -> Result<Message> {
        let mut request = json!({
            "text":"","reference_id":self.voice,"sample_rate":self.rate,
            "latency":self.latency,"format":"pcm"
        });
        if let Some(length) = self.chunk_length {
            request["chunk_length"] = json!(length);
        }
        if let Some((speed, volume)) = self.prosody {
            request["prosody"] = json!({"speed":speed,"volume":volume});
        }
        encode(&json!({"event":"start","request":request}))
    }

    fn validate(&self) -> Result<()> {
        if !matches!(
            self.model.as_str(),
            "s3-pro" | "s3-pro-free" | "s2.1-pro" | "s2-pro" | "drama-3" | "s1"
        ) || self.voice.trim().is_empty()
            || self.voice.len() > 256
            || !matches!(self.latency.as_str(), "low" | "normal" | "balanced")
            || self.chunk_length.is_some_and(|n| !(100..=300).contains(&n))
            || self.prosody.is_some_and(|(speed, volume)| {
                !(0.5..=2.).contains(&speed) || !(-20.0..=20.).contains(&volume)
            })
            || !matches!(self.rate, 8000 | 16000 | 24000 | 32000 | 44100)
        {
            return Err(FlowcatError::Session(
                "invalid Fish synthesis configuration".into(),
            ));
        }
        Ok(())
    }
}

#[async_trait]
impl TtsService for FishLiveTts {
    fn name(&self) -> &str {
        "fish-live"
    }
    fn sample_rate(&self) -> u32 {
        self.rate
    }
    fn aggregation(&self) -> Option<Aggregation> {
        Some(self.aggregation.clone())
    }
    async fn start(&mut self, _: &StartParams) -> Result<()> {
        self.validate()
    }
    async fn run_tts(&mut self, _: &str) -> Result<Vec<Frame>> {
        Err(FlowcatError::Session(
            "Fish Live requires open_stream".into(),
        ))
    }
    fn open_stream(&mut self) -> Result<Session<TtsCommand>> {
        self.validate()?;
        let config = self.clone();
        Ok(Session::spawn(8, move |commands, events| async move {
            let socket = connect("/v1/tts/live", &config.key, &config.model).await?;
            run(socket, config, commands, events).await
        }))
    }
}

#[derive(Deserialize)]
#[serde(tag = "event", rename_all = "lowercase")]
enum Response {
    Audio {
        #[serde(deserialize_with = "binary")]
        audio: Vec<u8>,
    },
    Finish {
        reason: String,
    },
    Error,
}

// ByteBuf also accepts strings and lists. Only MessagePack bin is PCM.
fn binary<'de, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Vec<u8>, D::Error> {
    struct Binary;
    impl serde::de::Visitor<'_> for Binary {
        type Value = Vec<u8>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("binary PCM")
        }
        fn visit_bytes<E>(self, bytes: &[u8]) -> std::result::Result<Vec<u8>, E> {
            Ok(bytes.to_vec())
        }
        fn visit_byte_buf<E>(self, bytes: Vec<u8>) -> std::result::Result<Vec<u8>, E> {
            Ok(bytes)
        }
    }
    d.deserialize_any(Binary)
}

fn stalled(_: tokio::time::error::Elapsed) -> FlowcatError {
    FlowcatError::Network("Fish synthesis timeout".into())
}

async fn run<S: AsyncRead + AsyncWrite + Unpin>(
    socket: WebSocketStream<S>,
    config: FishLiveTts,
    mut commands: mpsc::Receiver<TtsCommand>,
    events: mpsc::Sender<Frame>,
) -> Result<()> {
    let rate = config.rate;
    let (mut sink, mut source) = socket.split();
    let disconnected = |_| FlowcatError::Network("Fish synthesis disconnected".into());
    let wait = Duration::from_secs(30);
    let start = config.start_message()?;
    timeout(wait, sink.send(start))
        .await
        .map_err(stalled)?
        .map_err(disconnected)?;

    let write = async {
        let mut submitted = None;
        let mut characters = 0u64;
        loop {
            let command = commands.recv().await.ok_or_else(|| {
                FlowcatError::Session("Fish commands closed before finish".into())
            })?;
            let request = match command {
                TtsCommand::Text(text) => {
                    let count = text.chars().take(4097).count();
                    if !(1..=4096).contains(&count) {
                        return Err(FlowcatError::Protocol("invalid Fish text length".into()));
                    }
                    characters += count as u64;
                    submitted.get_or_insert_with(Instant::now);
                    json!({"event":"text","text":text})
                }
                TtsCommand::Flush => json!({"event":"flush"}),
                TtsCommand::Finish => break,
            };
            timeout(wait, sink.send(encode(&request)?))
                .await
                .map_err(stalled)?
                .map_err(disconnected)?;
        }
        timeout(wait, sink.send(encode(&json!({"event":"stop"}))?))
            .await
            .map_err(stalled)?
            .map_err(disconnected)?;
        Ok((submitted, characters))
    };

    let read = async {
        let mut low = None;
        let mut first_audio = None;
        let mut deadline = Instant::now() + wait;
        loop {
            let bytes = match tokio::time::timeout_at(deadline, source.next())
                .await
                .map_err(stalled)?
            {
                Some(Ok(Message::Binary(data))) => data,
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                _ => return Err(FlowcatError::Network("Fish closed before finish".into())),
            };
            match decode::<Response>(&bytes)? {
                Response::Audio { audio } => {
                    if !audio.is_empty() {
                        first_audio.get_or_insert_with(Instant::now);
                        deadline = Instant::now() + wait;
                    }
                    let mut pcm = Vec::with_capacity(audio.len().div_ceil(2));
                    for byte in audio {
                        if let Some(lo) = low.take() {
                            pcm.push(i16::from_le_bytes([lo, byte]));
                        } else {
                            low = Some(byte);
                        }
                    }
                    if !pcm.is_empty() {
                        let frame = Frame::TtsAudio {
                            audio: AudioFrame::mono(pcm, rate).into(),
                            context_id: None,
                        };
                        timeout(wait, events.send(frame))
                            .await
                            .map_err(stalled)?
                            .map_err(|_| {
                                FlowcatError::Session("Fish audio receiver dropped".into())
                            })?;
                    }
                }
                Response::Finish { reason } if reason == "stop" => {
                    if low.is_some() {
                        return Err(FlowcatError::Codec("truncated Fish PCM sample".into()));
                    }
                    return Ok(first_audio);
                }
                Response::Finish { .. } | Response::Error => {
                    return Err(FlowcatError::Protocol("Fish synthesis failed".into()))
                }
            }
        }
    };
    // Poll both halves in this worker. No blocked send can starve the other half.
    tokio::pin!(read);
    let (submitted, characters) = tokio::select! {
        result=write=>result?,
        result=&mut read=>{
            result?;
            return Err(FlowcatError::Protocol("Fish finished before stop".into()))
        }
    };
    let first_audio = timeout(wait, read).await.map_err(stalled)??;
    let close = Message::Close(Some(CloseFrame {
        code: CloseCode::Normal,
        reason: Default::default(),
    }));
    timeout(wait, sink.send(close))
        .await
        .map_err(stalled)?
        .map_err(disconnected)?;
    // Account only for a completed response, independent of transport chunking.
    let mut metrics = vec![MetricsData::TtsUsage {
        processor: config.name().into(),
        characters,
    }];
    if let (Some(start), Some(end)) = (submitted, first_audio) {
        metrics.push(MetricsData::Ttfb {
            processor: config.name().into(),
            model: Some(config.model),
            seconds: end.duration_since(start).as_secs_f64(),
        });
    }
    timeout(wait, events.send(Frame::Metrics(metrics)))
        .await
        .map_err(stalled)?
        .map_err(|_| FlowcatError::Session("Fish metrics receiver dropped".into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};
    use tokio::io::{duplex, AsyncReadExt, DuplexStream};
    use tokio_tungstenite::tungstenite::protocol::Role;

    type Peer = WebSocketStream<DuplexStream>;
    #[tokio::test(start_paused = true)]
    async fn keepalives_do_not_extend_finish_deadline() {
        let (ws, mut peer) = sockets().await;
        let session = FishLiveTts::new("key", "voice").open_on(ws).unwrap();
        session.commands.send(TtsCommand::Finish).await.unwrap();
        packet(&mut peer).await;
        packet(&mut peer).await;
        tokio::time::advance(Duration::from_secs(21)).await;
        peer.send(Message::Pong(Default::default())).await.unwrap();
        tokio::task::yield_now().await;
        let result = timeout(Duration::from_secs(11), session.join()).await;
        assert!(matches!(result, Ok(Err(_))));
    }

    #[test]
    fn rejects_nonbinary_audio() {
        for invalid in [json!("xy"), json!([1, 2])] {
            let msg = encode(&json!({"event":"audio","audio":invalid})).unwrap();
            assert!(decode::<Response>(&msg.into_data()).is_err());
        }
    }

    #[test]
    fn validates_before_connecting() {
        assert!(FishLiveTts::new("key", "voice")
            .model("typo")
            .open_stream()
            .is_err());
        assert!(FishLiveTts::new("key", "  ").open_stream().is_err());
        let mut service = FishLiveTts::new("key", "voice").with_sample_rate(48000);
        assert!(FishLiveTts::new("key", "v")
            .with_chunk_length(301)
            .open_stream()
            .is_err());
        assert!(FishLiveTts::new("key", "v")
            .with_prosody(f32::NAN, 1.)
            .open_stream()
            .is_err());
        assert!(service.aggregation().is_some());
        assert!(service.open_stream().is_err());
    }

    async fn sockets() -> (Peer, Peer) {
        let (client, server) = duplex(256);
        (
            Peer::from_raw_socket(client, Role::Client, None).await,
            Peer::from_raw_socket(server, Role::Server, None).await,
        )
    }

    async fn packet(peer: &mut Peer) -> Value {
        let Message::Binary(bytes) = peer.next().await.unwrap().unwrap() else {
            panic!("expected binary")
        };
        rmp_serde::from_slice(&bytes).unwrap()
    }

    fn audio(bytes: &[u8]) -> Message {
        let mut raw = b"\x82\xa5event\xa5audio\xa5audio\xc4".to_vec();
        raw.push(bytes.len().try_into().unwrap());
        raw.extend(bytes);
        Message::binary(raw)
    }

    fn finish(reason: &str) -> Message {
        Message::binary(
            rmp_serde::to_vec_named(&json!({"event":"finish","reason":reason})).unwrap(),
        )
    }

    #[tokio::test]
    async fn streams_before_stop_and_drains_split_sample() {
        let (client, mut peer) = sockets().await;
        let (tx, rx) = mpsc::channel(1);
        let (out, mut events) = mpsc::channel(1);
        let script = async {
            assert_eq!(
                packet(&mut peer).await,
                json!({"event":"start","request":{"text":"","format":"pcm","reference_id":"v","sample_rate":16000,"latency":"balanced","chunk_length":150,"prosody":{"speed":1.25,"volume":-1.0}}})
            );
            tx.send(TtsCommand::Text("héllo ".into())).await.unwrap();
            assert_eq!(
                packet(&mut peer).await,
                json!({"event":"text","text":"héllo "})
            );
            tx.send(TtsCommand::Flush).await.unwrap();
            assert_eq!(packet(&mut peer).await, json!({"event":"flush"}));
            peer.send(audio(&[1, 0, 0xfe])).await.unwrap();
            let Some(Frame::TtsAudio { audio: first, .. }) = events.recv().await else {
                panic!()
            };
            assert_eq!(first.pcm, [1]);
            assert_eq!(first.sample_rate, 16000);
            tx.send(TtsCommand::Finish).await.unwrap();
            assert_eq!(packet(&mut peer).await, json!({"event":"stop"}));
            peer.send(audio(&[0xff])).await.unwrap();
            peer.send(finish("stop")).await.unwrap();
            let Some(Frame::TtsAudio { audio: last, .. }) = events.recv().await else {
                panic!()
            };
            assert_eq!(last.pcm, [-2]);
            let Some(Frame::Metrics(metrics)) = events.recv().await else {
                panic!("expected metrics")
            };
            assert!(
                matches!(&metrics[..],[MetricsData::TtsUsage{characters:6,..},MetricsData::Ttfb{seconds,..}] if *seconds>=0.)
            );
            assert!(events.recv().await.is_none());
            assert!(
                matches!(peer.next().await,Some(Ok(Message::Close(Some(frame)))) if u16::from(frame.code)==1000)
            );
        };
        timeout(Duration::from_secs(2), async {
            let (result, ()) = tokio::join!(
                run(
                    client,
                    FishLiveTts::new("key", "v")
                        .with_sample_rate(16000)
                        .with_latency("balanced")
                        .with_chunk_length(150)
                        .with_prosody(1.25, -1.),
                    rx,
                    out
                ),
                script
            );
            result.unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn rejects_partial_sample_error_and_early_finish() {
        for (stop, frames) in [
            (true, vec![audio(&[1]), finish("stop")]),
            (true, vec![finish("error")]),
            (false, vec![finish("stop")]),
            (
                false,
                vec![Message::binary(b"\x81\xa5event\xa5error".to_vec())],
            ),
            (false, vec![Message::Close(None)]),
        ] {
            let (client, mut peer) = sockets().await;
            let (tx, rx) = mpsc::channel(1);
            let (out, mut events) = mpsc::channel(1);
            let script = async {
                packet(&mut peer).await;
                if stop {
                    tx.send(TtsCommand::Finish).await.unwrap();
                    packet(&mut peer).await;
                }
                for frame in frames {
                    peer.send(frame).await.unwrap();
                }
            };
            timeout(Duration::from_secs(2), async {
                let (result, ()) = tokio::join!(
                    run(
                        client,
                        FishLiveTts::new("key", "v").with_sample_rate(16000),
                        rx,
                        out
                    ),
                    script
                );
                assert!(result.is_err());
                assert!(events.recv().await.is_none());
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn reads_audio_while_write_stalled_and_cancels_without_draining() {
        let (client, mut peer) = sockets().await;
        let mut session = Session::spawn(1, move |rx, out| {
            run(
                client,
                FishLiveTts::new("key", "v").with_sample_rate(16000),
                rx,
                out,
            )
        });
        timeout(Duration::from_secs(2),async{
            packet(&mut peer).await;
            session.commands.send(TtsCommand::Text("héllo ".into())).await.unwrap();
            packet(&mut peer).await;
            session.commands.send(TtsCommand::Text("x".repeat(4096))).await.unwrap();
            // One byte proves the write started. It cannot fit in the duplex buffer.
            peer.get_mut().read_u8().await.unwrap();
            peer.send(audio(&[0,128])).await.unwrap();
            assert!(matches!(session.events.recv().await,Some(Frame::TtsAudio{audio,..}) if audio.pcm==[i16::MIN]));
            session.cancel();
            assert!(session.join().await.is_err());
            peer.get_mut().read_to_end(&mut Vec::new()).await.unwrap();
        }).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires FISH_API_KEY and FISH_VOICE_ID"]
    async fn fish_live_smoke() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let mut tts = FishLiveTts::new(
            std::env::var("FISH_API_KEY").unwrap(),
            std::env::var("FISH_VOICE_ID").unwrap(),
        );
        let mut session = tts.open_stream().unwrap();
        for cmd in [
            TtsCommand::Text("Hello from Flowcat.".into()),
            TtsCommand::Flush,
            TtsCommand::Finish,
        ] {
            session.commands.send(cmd).await.unwrap();
        }
        let mut samples = 0;
        while let Some(frame) = session.events.recv().await {
            if let Frame::TtsAudio { audio, .. } = frame {
                samples += audio.len();
            }
        }
        session.join().await.unwrap();
        assert!(samples > 0);
    }
}
