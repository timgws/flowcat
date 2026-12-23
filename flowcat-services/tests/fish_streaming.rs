// SPDX-License-Identifier: Apache-2.0
//! Exercise both Fish workers through the cascaded pipeline without network I/O.
#![cfg(all(feature = "stt-fish", feature = "tts-fish-live"))]

use async_trait::async_trait;
use flowcat_core::{
    observer::{FrameEvent, FrameObserver},
    pipeline::{build_cascaded_task_with_observers, CascadedConfig},
    processor::frame::{AudioFrame, Frame, LlmContext, StartParams},
    service::{
        Aggregation, Endpointing, LlmService, Session, SttCommand, SttService, Tool, TtsCommand,
        TtsService,
    },
    Result,
};
use flowcat_services::{stt::FishStt, tts::FishLiveTts};
use futures::{stream, SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{duplex, DuplexStream},
    sync::{mpsc, Barrier, Notify},
};
use tokio_tungstenite::{
    tungstenite::{protocol::Role, Message},
    WebSocketStream,
};

type Socket = WebSocketStream<DuplexStream>;

async fn pair() -> (Socket, Socket) {
    let (client, server) = duplex(4096);
    (
        Socket::from_raw_socket(client, Role::Client, None).await,
        Socket::from_raw_socket(server, Role::Server, None).await,
    )
}

async fn packet<T: serde::de::DeserializeOwned>(peer: &mut Socket) -> T {
    let Message::Binary(bytes) = peer.next().await.unwrap().unwrap() else {
        panic!("expected a binary Fish packet")
    };
    rmp_serde::from_slice(&bytes).unwrap()
}

async fn send(peer: &mut Socket, value: impl serde::Serialize) {
    peer.send(Message::binary(rmp_serde::to_vec_named(&value).unwrap()))
        .await
        .unwrap();
}

// Replace only the connection step. A second session in either direction is a bug.
struct Offline<T>(T, Option<Socket>);

#[async_trait]
impl SttService for Offline<FishStt> {
    async fn set_muted(&mut self, muted: bool) {
        self.0.set_muted(muted).await
    }
    fn name(&self) -> &str {
        self.0.name()
    }
    async fn start(&mut self, params: &StartParams) -> Result<()> {
        self.0.start(params).await
    }
    fn streaming_mode(&self) -> Option<Endpointing> {
        self.0.streaming_mode()
    }
    fn reports_usage(&self) -> bool {
        self.0.reports_usage()
    }
    fn open_stream(&mut self) -> Result<Session<SttCommand>> {
        self.0.open_on(self.1.take().unwrap())
    }
    async fn run_stt(&mut self, _: Arc<AudioFrame>) -> Result<Vec<Frame>> {
        panic!("buffered STT")
    }
}

#[async_trait]
impl TtsService for Offline<FishLiveTts> {
    fn name(&self) -> &str {
        self.0.name()
    }
    fn sample_rate(&self) -> u32 {
        self.0.sample_rate()
    }
    async fn start(&mut self, params: &StartParams) -> Result<()> {
        self.0.start(params).await
    }
    fn aggregation(&self) -> Option<Aggregation> {
        self.0.aggregation()
    }
    fn open_stream(&mut self) -> Result<Session<TtsCommand>> {
        self.0.open_on(self.1.take().unwrap())
    }
    async fn run_tts(&mut self, _: &str) -> Result<Vec<Frame>> {
        panic!("buffered TTS")
    }
}

struct SlowEcho(Arc<Notify>);

#[async_trait]
impl LlmService for SlowEcho {
    fn name(&self) -> &str {
        "slow-echo"
    }
    async fn start(&mut self, _: &StartParams) -> Result<()> {
        Ok(())
    }
    fn set_tools(&mut self, _: Vec<Tool>) {}
    async fn run_llm<'a>(
        &'a mut self,
        ctx: &'a LlmContext,
    ) -> Result<stream::BoxStream<'a, Frame>> {
        let [message] = ctx.messages.as_slice() else {
            panic!("expected one user turn")
        };
        let text = message["content"].as_str().unwrap();
        let heard = self.0.clone();
        Ok(
            stream::iter([Frame::LlmResponseStart, Frame::LlmText(format!("{text}!"))])
                .chain(stream::once(async move {
                    heard.notified().await;
                    Frame::LlmResponseEnd
                }))
                .boxed(),
        )
    }
}

struct Tap(mpsc::UnboundedSender<Frame>);

#[async_trait]
impl FrameObserver for Tap {
    async fn on_process(&self, e: &FrameEvent<'_>) {
        if matches!(
            e.frame,
            Frame::OutputAudio(_) | Frame::TtsStopped { .. } | Frame::Error { .. }
        ) {
            self.0.send(e.frame.clone()).unwrap();
        }
    }
}

async fn call(word: &str, marker: i16, both: &Barrier) {
    let (input, mut asr) = pair().await;
    let (output, mut tts) = pair().await;
    let heard = Arc::new(Notify::new());
    let (tx, mut rx) = mpsc::unbounded_channel();
    let task = build_cascaded_task_with_observers(
        Offline(
            FishStt::new("offline").endpointing(Endpointing::Manual),
            Some(input),
        ),
        SlowEcho(heard.clone()),
        Offline(FishLiveTts::new("offline", word), Some(output)),
        CascadedConfig::default(),
        vec![Arc::new(Tap(tx))],
    );
    let head = task.queue_sender();
    task.queue_frame(Frame::InputAudio(Arc::new(AudioFrame::mono(
        vec![marker; 320],
        16000,
    ))))
    .await;

    let drive = async {
        #[derive(serde::Deserialize)]
        struct Input {
            r#type: String,
            data: serde_bytes::ByteBuf,
        }
        let config = packet::<Value>(&mut asr).await;
        assert_eq!(config["type"], "config");
        send(
            &mut asr,
            json!({"type":"session_started","config":{
                "model":"transcribe-stream-2",
                "audio":{"channels":1,"format":"pcm_s16le","sample_rate":16000},
                "turn_detection":{"mode":"manual"}
            }}),
        )
        .await;
        let input: Input = packet(&mut asr).await;
        assert_eq!(input.r#type, "audio");
        assert_eq!(input.data.as_ref(), marker.to_le_bytes().repeat(320));
        head.send(Frame::UserStoppedSpeaking).unwrap();
        assert_eq!(packet::<Value>(&mut asr).await["type"], "finalize");
        send(
            &mut asr,
            json!({"type":"draft","turn_index":0,"text":"unfinished"}),
        )
        .await;
        send(
            &mut asr,
            json!({"type":"committed","turn_index":0,"text":word}),
        )
        .await;

        let start = packet::<Value>(&mut tts).await;
        assert_eq!(start["event"], "start");
        assert_eq!(start["request"]["reference_id"], word);
        assert_eq!(
            packet::<Value>(&mut tts).await,
            json!({"event":"text","text":format!("{word}!")})
        );
        assert_eq!(packet::<Value>(&mut tts).await["event"], "flush");
        #[derive(serde::Serialize)]
        struct Chunk {
            event: &'static str,
            audio: serde_bytes::ByteBuf,
        }
        send(
            &mut tts,
            Chunk {
                event: "audio",
                audio: marker.to_le_bytes().repeat(480).into(),
            },
        )
        .await;

        let Some(Frame::OutputAudio(audio)) = rx.recv().await else {
            panic!("expected early PCM")
        };
        assert_eq!(audio.sample_rate, 24000);
        assert_eq!(audio.pcm, vec![marker; 480]);
        // Hold both responses open until each sink has its own PCM.
        both.wait().await;
        heard.notify_one();
        assert_eq!(packet::<Value>(&mut tts).await["event"], "stop");
        send(&mut tts, json!({"event":"finish","reason":"stop"})).await;
        assert!(matches!(rx.recv().await, Some(Frame::TtsStopped { .. })));
        head.send(Frame::End { reason: None }).unwrap();
        assert_eq!(packet::<Value>(&mut asr).await["type"], "audio_done");
        send(&mut asr, json!({"type":"session_done"})).await;
    };
    let (result, ()) = tokio::join!(task.run(), drive);
    result.unwrap();
    assert!(rx.try_recv().is_err(), "unexpected extra audio or error");
}

#[tokio::test]
async fn concurrent_fish_calls_deliver_isolated_pcm_before_llm_end() {
    let both = Barrier::new(2);
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(call("alpha", 1234, &both), call("beta", -4321, &both));
    })
    .await
    .expect("Fish pipeline stalled");
}
