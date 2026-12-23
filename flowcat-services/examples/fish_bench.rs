// SPDX-License-Identifier: Apache-2.0
//! Offline Fish worker benchmark. See docs/fish-benchmarks.md for boundaries.
use flowcat_core::{
    processor::{
        frame::{AudioFrame, Frame},
        metrics::MetricsData,
    },
    service::{Endpointing, SttCommand, TtsCommand},
};
use flowcat_services::{stt::FishStt, tts::FishLiveTts};
use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{duplex, AsyncRead, AsyncWrite, DuplexStream},
    sync::Barrier,
    task::JoinSet,
};
use tokio_tungstenite::{
    tungstenite::{protocol::Role, Message},
    WebSocketStream,
};

type Peer = WebSocketStream<DuplexStream>;
async fn pair() -> (Peer, Peer) {
    let (a, b) = duplex(4096);
    (
        Peer::from_raw_socket(a, Role::Client, None).await,
        Peer::from_raw_socket(b, Role::Server, None).await,
    )
}

async fn expect<S: AsyncRead + AsyncWrite + Unpin>(
    ws: &mut WebSocketStream<S>,
    field: &str,
    name: &str,
) {
    #[derive(serde::Deserialize)]
    struct Packet {
        #[serde(rename = "type")]
        kind: Option<String>,
        event: Option<String>,
        data: Option<serde_bytes::ByteBuf>,
    }
    let Message::Binary(bytes) = ws.next().await.unwrap().unwrap() else {
        panic!("expected binary packet")
    };
    let msg: Packet = rmp_serde::from_slice(&bytes).unwrap();
    let actual = if field == "type" { msg.kind } else { msg.event };
    assert_eq!(actual.as_deref(), Some(name));
    if name == "audio" {
        assert_eq!(msg.data.unwrap().len(), 640);
    }
}

async fn reply<S: AsyncRead + AsyncWrite + Unpin>(ws: &mut WebSocketStream<S>, value: Value) {
    ws.send(Message::binary(rmp_serde::to_vec_named(&value).unwrap()))
        .await
        .unwrap();
}

async fn synthesize(interrupt: bool) -> (Duration, Duration) {
    #[derive(serde::Serialize)]
    struct Chunk<'a> {
        event: &'a str,
        #[serde(with = "serde_bytes")]
        audio: &'a [u8],
    }
    let (socket, mut peer) = pair().await;
    let provider = FishLiveTts::new("offline", "voice");
    let token = Instant::now();
    let mut tts = provider.open_on(socket).unwrap();
    tts.commands
        .send(TtsCommand::Text("Hello!".into()))
        .await
        .unwrap();
    tts.commands.send(TtsCommand::Flush).await.unwrap();
    for name in ["start", "text", "flush"] {
        expect(&mut peer, "event", name).await;
    }
    let chunk = Chunk {
        event: "audio",
        audio: &[1; 960],
    };
    peer.send(Message::binary(rmp_serde::to_vec_named(&chunk).unwrap()))
        .await
        .unwrap();
    let Some(Frame::TtsAudio { audio, .. }) = tts.events.recv().await else {
        panic!("expected audio")
    };
    let pcm = token.elapsed();
    assert_eq!(audio.pcm.len(), 480);
    assert_eq!(audio.sample_rate, 24000);
    if interrupt {
        let cancel = Instant::now();
        tts.cancel();
        assert!(tts.join().await.is_err());
        return (pcm, cancel.elapsed());
    }
    tts.commands.send(TtsCommand::Finish).await.unwrap();
    expect(&mut peer, "event", "stop").await;
    reply(&mut peer, json!({"event":"finish","reason":"stop"})).await;
    let mut ttfb = None;
    while let Some(Frame::Metrics(metrics)) = tts.events.recv().await {
        for metric in metrics {
            if let MetricsData::Ttfb { seconds, .. } = metric {
                ttfb = Some(Duration::from_secs_f64(seconds));
            }
        }
    }
    tts.join().await.unwrap();
    (pcm, ttfb.expect("completed response must report TTFB"))
}

const METRICS: [&str; 5] = [
    "audio_to_draft",
    "finalize_to_final",
    "tts_ttfb",
    "token_to_pcm",
    "cancel_to_join",
];
type Sample = [Duration; METRICS.len()];

async fn transcript(events: &mut tokio::sync::mpsc::Receiver<Frame>) -> Frame {
    loop {
        match events.recv().await.expect("ASR ended before transcript") {
            Frame::Metrics(_) => continue,
            frame => return frame,
        }
    }
}

async fn session(barrier: Arc<Barrier>, turns: usize) -> Vec<Sample> {
    let (socket, mut peer) = pair().await;
    let mut stt = FishStt::new("offline")
        .endpointing(Endpointing::Manual)
        .open_on(socket)
        .unwrap();
    expect(&mut peer, "type", "config").await;
    reply(&mut peer, json!({"type":"session_started","config":{
        "model":"transcribe-stream-2","audio":{"format":"pcm_s16le","channels":1,"sample_rate":16000},
        "turn_detection":{"mode":"manual"}
    }})).await;
    let audio = Arc::new(AudioFrame::mono(vec![1; 320], 16000));
    let mut samples = Vec::with_capacity(turns);
    for turn in 0..=turns {
        barrier.wait().await;
        let start = Instant::now();
        stt.commands
            .send(SttCommand::Audio(audio.clone()))
            .await
            .unwrap();
        expect(&mut peer, "type", "audio").await;
        reply(
            &mut peer,
            json!({"type":"draft","turn_index":turn,"text":"hi"}),
        )
        .await;
        assert!(
            matches!(transcript(&mut stt.events).await,Frame::InterimTranscription{text,..} if text=="hi")
        );
        let draft = start.elapsed();
        let finalize = Instant::now();
        stt.commands.send(SttCommand::Finalize).await.unwrap();
        expect(&mut peer, "type", "finalize").await;
        reply(
            &mut peer,
            json!({"type":"committed","turn_index":turn,"text":"hi"}),
        )
        .await;
        assert!(matches!(
            transcript(&mut stt.events).await,
            Frame::Transcription { final_: true, text, .. } if text=="hi"
        ));
        let committed = finalize.elapsed();
        let (pcm, ttfb) = synthesize(false).await;
        let (_, cancel) = synthesize(true).await;
        if turn > 0 {
            samples.push([draft, committed, ttfb, pcm, cancel]);
        }
    }
    stt.commands.send(SttCommand::Finish).await.unwrap();
    expect(&mut peer, "type", "audio_done").await;
    reply(&mut peer, json!({"type":"session_done"})).await;
    while let Some(event) = stt.events.recv().await {
        assert!(matches!(event, Frame::Metrics(_)));
    }
    stt.join().await.unwrap();
    samples
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut args = std::env::args().skip(1);
    let concurrency: usize = args.next().unwrap_or_else(|| "8".into()).parse().unwrap();
    let turns: usize = args.next().unwrap_or_else(|| "250".into()).parse().unwrap();
    assert!(
        concurrency > 0 && turns > 0 && args.next().is_none(),
        "usage: fish_bench [sessions] [turns]"
    );
    let barrier = Arc::new(Barrier::new(concurrency));
    let mut jobs = JoinSet::new();
    let start = Instant::now();
    for _ in 0..concurrency {
        jobs.spawn(session(barrier.clone(), turns));
    }
    let mut samples = Vec::new();
    while let Some(job) = tokio::time::timeout(Duration::from_secs(120), jobs.join_next())
        .await
        .expect("benchmark stalled")
    {
        samples.extend(job.unwrap());
    }
    println!(
        "offline sessions={concurrency} turns={turns} samples={} wall_s={:.3}",
        samples.len(),
        start.elapsed().as_secs_f64()
    );
    println!("metric p50_us p95_us p99_us");
    for (i, name) in METRICS.iter().enumerate() {
        samples.sort_unstable_by_key(|s| s[i]);
        let percentile =
            |p: usize| samples[(samples.len() * p).div_ceil(100) - 1][i].as_secs_f64() * 1e6;
        println!(
            "{name} {:.2} {:.2} {:.2}",
            percentile(50),
            percentile(95),
            percentile(99)
        );
    }
}
