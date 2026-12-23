// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::audio::{MockVad, VadProcessor};
use crate::pipeline::s2s_test_mocks::{Captured, MockBrain, MockSession};
use crate::processor::frame::AudioFrame;
use crate::service::{Aggregation, MockLlm, MockStt, Session, TtsCommand};
use crate::transport::MediaIn;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;

const RATE: u32 = 16_000;

#[derive(Debug, PartialEq)]
enum Playback {
    Audio(i16),
    Clear,
}

struct Carrier {
    inbound: mpsc::UnboundedReceiver<MediaIn>,
    playback: mpsc::UnboundedSender<Playback>,
}

#[async_trait]
impl MediaTransport for Carrier {
    fn carrier_rate(&self) -> u32 {
        RATE
    }

    async fn recv(&mut self) -> Option<MediaIn> {
        self.inbound.recv().await
    }

    async fn send_audio(&mut self, chunk: AudioChunk) -> Result<()> {
        self.playback.send(Playback::Audio(chunk.pcm[0])).unwrap();
        Ok(())
    }

    async fn send_clear(&mut self) -> Result<()> {
        self.playback.send(Playback::Clear).unwrap();
        Ok(())
    }
}

struct StalledTts {
    workers: std::vec::IntoIter<oneshot::Receiver<()>>,
}

#[async_trait]
impl TtsService for StalledTts {
    fn name(&self) -> &str {
        "StalledTts"
    }
    fn sample_rate(&self) -> u32 {
        RATE
    }
    async fn start(&mut self, _: &StartParams) -> Result<()> {
        Ok(())
    }
    fn aggregation(&self) -> Option<Aggregation> {
        Some(Aggregation::default())
    }
    async fn run_tts(&mut self, _: &str) -> Result<Vec<Frame>> {
        panic!("unexpected buffered synthesis")
    }

    fn open_stream(&mut self) -> Result<Session<TtsCommand>> {
        let wait = self.workers.next().unwrap();
        Ok(Session::spawn(2, move |mut commands, events| async move {
            while let Some(command) = commands.recv().await {
                match command {
                    TtsCommand::Text(text) => {
                        let sample = if text.contains("replacement") {
                            222
                        } else {
                            111
                        };
                        events
                            .send(Frame::TtsAudio {
                                audio: Arc::new(AudioFrame::mono(vec![sample; 1600], RATE)),
                                context_id: None,
                            })
                            .await
                            .unwrap();
                        // Simulate a stalled provider even if the command stream closes.
                        wait.await.unwrap();
                        break;
                    }
                    TtsCommand::Finish => break,
                    TtsCommand::Flush => {}
                }
            }
            Ok(())
        }))
    }
}

#[tokio::test]
async fn speech_cancels_stalled_greeting_and_plays_replacement_before_hangup() {
    let (caller, inbound) = mpsc::unbounded_channel();
    let (playback, mut heard) = mpsc::unbounded_channel();
    let (mut greeting, first) = oneshot::channel();
    let (mut replacement, second) = oneshot::channel();
    let captured = Arc::new(Mutex::new(Captured::default()));
    let task = build_cascaded_call_duplex(
        Carrier { inbound, playback },
        VadProcessor::new(MockVad::with_script(RATE, 512, vec![1.0]), 512),
        MockStt::new("replacement."),
        MockLlm::new(""),
        StalledTts {
            workers: vec![first, second].into_iter(),
        },
        MockBrain::new(Default::default()),
        MockSession::new(captured.clone()),
        1,
        "test".into(),
        CascadedConfig::default(),
        vec![],
    )
    .await
    .unwrap();

    let call = tokio::spawn(task.run());
    let limit = Duration::from_secs(2);
    caller
        .send(MediaIn::StreamStart {
            call_id: "duplex".into(),
        })
        .unwrap();
    // No inbound media until the caller hears the greeting. A receive that
    // monopolizes the transport would deadlock the first outbound write.
    assert_eq!(
        timeout(limit, heard.recv())
            .await
            .expect("greeting blocked"),
        Some(Playback::Audio(111))
    );
    caller
        .send(MediaIn::Audio(AudioChunk::new(vec![10_000; 8192], RATE)))
        .unwrap();
    assert_eq!(
        timeout(limit, heard.recv()).await.expect("clear blocked"),
        Some(Playback::Clear)
    );
    timeout(limit, greeting.closed())
        .await
        .expect("greeting worker survived barge-in");
    assert_eq!(
        timeout(limit, heard.recv())
            .await
            .expect("replacement blocked"),
        Some(Playback::Audio(222))
    );
    assert!(!replacement.is_closed());
    caller.send(MediaIn::Stop).unwrap();
    timeout(limit, call)
        .await
        .expect("hangup blocked")
        .unwrap()
        .unwrap();
    timeout(limit, replacement.closed())
        .await
        .expect("replacement worker survived hangup");
    assert_eq!(captured.lock().unwrap().complete_calls, 1);
}
