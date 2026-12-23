// SPDX-License-Identifier: Apache-2.0
//! One synthetic speech turn on stdin, streaming reply on stdout.
//! See docs/fish-audio.md for credentials and PCM formats.

use async_trait::async_trait;
use flowcat_core::{
    observer::{FrameEvent, FrameObserver},
    pipeline::cascaded::{build_cascaded_task_with_observers, CascadedConfig},
    processor::frame::{AudioFrame, Frame},
    service::Endpointing,
};
use flowcat_services::{llm::OpenAiLlmBuilder, stt::FishStt, tts::FishLiveTts};
use std::{env, error::Error, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::{mpsc, Notify},
    time::{sleep, timeout},
};

struct Tap {
    received: Arc<Notify>,
    output: mpsc::Sender<Frame>,
}

#[async_trait]
impl FrameObserver for Tap {
    async fn on_process(&self, event: &FrameEvent<'_>) {
        match (event.processor, event.frame) {
            ("Stt", Frame::InputAudio(_)) => self.received.notify_one(),
            ("Sink", Frame::OutputAudio(_) | Frame::TtsStopped { .. })
            | (_, Frame::Error { .. }) => {
                let _ = self.output.send(event.frame.clone()).await;
            }
            _ => {}
        }
    }
}

fn required(name: &str) -> Result<String, String> {
    env::var(name)
        .ok()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| format!("Set {name}"))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let fish = required("FISH_API_KEY")?;
    let stt = FishStt::new(&fish).endpointing(Endpointing::Manual);
    let llm = OpenAiLlmBuilder::new(required("OPENAI_API_KEY")?)
        .model(required("OPENAI_MODEL")?)
        .build();
    let tts = FishLiveTts::new(fish, required("FISH_VOICE_ID")?);

    // Validate the short fixture before opening any provider connection.
    const LIMIT: usize = 30 * 16_000 * 2;
    let mut pcm = Vec::new();
    tokio::io::stdin()
        .take(LIMIT as u64 + 1)
        .read_to_end(&mut pcm)
        .await?;
    let (words, remainder) = pcm.as_chunks::<2>();
    if pcm.is_empty() || pcm.len() > LIMIT || !remainder.is_empty() || pcm.starts_with(b"RIFF") {
        return Err("Expected 0 < duration <= 30 seconds of raw mono 16 kHz s16le".into());
    }

    let received = Arc::new(Notify::new());
    let (output, mut frames) = mpsc::channel(16);
    let config = CascadedConfig {
        system_prompt: Some("Reply in one short spoken sentence.".into()),
        ..Default::default()
    };
    let task = build_cascaded_task_with_observers(
        stt,
        llm,
        tts,
        config,
        vec![Arc::new(Tap {
            received: received.clone(),
            output,
        })],
    );
    let input = task.queue_sender();
    let feed = async {
        for chunk in words.chunks(320) {
            let samples = chunk.iter().copied().map(i16::from_le_bytes).collect();
            let audio = AudioFrame::mono(samples, 16_000);
            input
                .send(Frame::InputAudio(Arc::new(audio)))
                .map_err(|_| "Input closed")?;
            // A system frame could otherwise overtake pending audio.
            received.notified().await;
            sleep(Duration::from_millis(20)).await;
        }
        input
            .send(Frame::UserStoppedSpeaking)
            .map_err(|_| "Input closed")
    };
    let write = async {
        let mut stdout = tokio::io::stdout();
        while let Some(frame) = frames.recv().await {
            match frame {
                Frame::OutputAudio(audio) => {
                    let bytes: Vec<_> = audio.pcm.iter().flat_map(|s| s.to_le_bytes()).collect();
                    stdout
                        .write_all(&bytes)
                        .await
                        .map_err(|_| "Output failed")?;
                    stdout.flush().await.map_err(|_| "Output failed")?;
                }
                Frame::TtsStopped { .. } => {
                    return input
                        .send(Frame::End { reason: None })
                        .map_err(|_| "Pipeline closed");
                }
                _ => return Err("Provider or pipeline error"),
            }
        }
        Err("Missing end of speech")
    };
    let run = async { task.run().await.map_err(|_| "Pipeline failed") };
    timeout(Duration::from_secs(90), async {
        tokio::try_join!(run, feed, write)
    })
    .await
    .map_err(|_| "Timed out waiting for the spoken reply")??;
    Ok(())
}
