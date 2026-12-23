// SPDX-License-Identifier: Apache-2.0

//! Per-dialog telephone events. Inbound keys never enter the audio or observer pipeline.
use super::rfc4733::{decode_event, DtmfSymbol};
use super::sdp::EventFormat;
use crate::{error::FlowcatError, KeypadEntry};
use std::collections::VecDeque;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

const CAPACITY: usize = 32;

/// Track only completed presses. A missing end never synthesizes a digit.
/// Each dialog needs its own history, even when callers share a gateway.
#[derive(Default)]
pub struct PressHistory(VecDeque<(u32, u32, u8)>);

impl std::fmt::Debug for PressHistory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PressHistory(..)")
    }
}

impl PressHistory {
    /// Accept one complete four-byte report, suppressing repeated terminal packets.
    pub fn complete(&mut self, ssrc: u32, timestamp: u32, payload: &[u8]) -> Option<DtmfSymbol> {
        let event = decode_event(payload)?;
        let id = (ssrc, timestamp, event.symbol.event_code());
        if !event.end || event.duration == 0 || self.0.contains(&id) {
            return None;
        }
        if self.0.len() == 64 {
            self.0.pop_front();
        }
        self.0.push_back(id);
        Some(event.symbol)
    }
}

/// Exclusive input stream. Treat overflow as loss of the entire input sequence.
pub struct KeypadReceiver {
    rx: mpsc::Receiver<KeypadEntry>,
    overflow: CancellationToken,
    hangup: CancellationToken,
}

impl KeypadReceiver {
    /// Returns None on call teardown, even if unread digits remain.
    pub async fn recv(&mut self) -> Result<Option<KeypadEntry>, FlowcatError> {
        tokio::select! {
            biased;
            _ = self.hangup.cancelled() => Ok(None),
            _ = self.overflow.cancelled() => Err(FlowcatError::Transport("keypad input overflow".into())),
            key = self.rx.recv() => Ok(key),
        }
    }
}

pub(super) struct EventSink {
    pub(super) format: EventFormat,
    history: PressHistory,
    tx: mpsc::Sender<KeypadEntry>,
    overflow: CancellationToken,
}

pub(super) fn channel(
    format: EventFormat,
    hangup: CancellationToken,
) -> (EventSink, KeypadReceiver) {
    let (tx, rx) = mpsc::channel(CAPACITY);
    let overflow = CancellationToken::new();
    (
        EventSink {
            format,
            history: PressHistory::default(),
            tx,
            overflow: overflow.clone(),
        },
        KeypadReceiver {
            rx,
            overflow,
            hangup,
        },
    )
}

impl EventSink {
    pub(super) fn accept(&mut self, ssrc: u32, timestamp: u32, payload: &[u8]) {
        if self.overflow.is_cancelled() || !self.valid(payload) {
            return;
        }
        if let Some(key) = self
            .history
            .complete(ssrc, timestamp, payload)
            .and_then(DtmfSymbol::to_keypad_entry)
        {
            if self.tx.try_send(key).is_err() {
                self.overflow.cancel();
            }
        }
    }

    pub(super) fn valid(&self, payload: &[u8]) -> bool {
        matches!(decode_event(payload), Some(e) if e.duration != 0 && self.format.allowed & (1 << e.symbol.event_code()) != 0)
    }
}

/// How the pipeline should handle outbound digit frames.
#[derive(Clone)]
pub enum KeypadOutput {
    /// Leave frames to another processor.
    PassThrough,
    /// The transport owns keypad output but the peer did not negotiate it.
    Unavailable,
    Ready(KeypadSender),
}

pub(super) enum Command {
    Send(KeySequence),
    Drain(oneshot::Sender<()>),
}

/// A call-scoped output handle. Dropping the call invalidates all clones.
#[derive(Clone)]
pub struct KeypadSender {
    format: EventFormat,
    tx: mpsc::Sender<Command>,
    hangup: CancellationToken,
}

pub(super) struct KeySequence {
    pub(super) keys: Vec<KeypadEntry>,
    pub(super) pt: u8,
    pub(super) done: oneshot::Sender<()>,
}

impl KeypadSender {
    pub(super) fn new(
        format: EventFormat,
        tx: mpsc::Sender<Command>,
        hangup: CancellationToken,
    ) -> Self {
        Self { format, tx, hangup }
    }

    /// Wait for local transmission. A failure can mean partial delivery.
    pub async fn send_key(&self, key: KeypadEntry) -> Result<(), FlowcatError> {
        self.send_keys(&[key]).await
    }

    /// Validate the entire sequence before submitting it to the single RTP
    /// sender. Local completion cannot confirm reception. Never retry implicitly.
    pub async fn send_keys(&self, keys: &[KeypadEntry]) -> Result<(), FlowcatError> {
        let completion = self.submit(keys)?;
        tokio::select! {
            result = completion => result.map_err(|_| FlowcatError::Transport("keypad delivery uncertain".into())),
            _ = self.hangup.cancelled() => Err(FlowcatError::Transport("call ended during keypad output".into())),
        }
    }

    fn submit(&self, keys: &[KeypadEntry]) -> Result<oneshot::Receiver<()>, FlowcatError> {
        if keys.is_empty()
            || keys.len() > CAPACITY
            || keys.iter().any(|&key| {
                self.format.allowed & (1 << DtmfSymbol::from_keypad_entry(key).event_code()) == 0
            })
        {
            return Err(FlowcatError::Protocol("unsupported keypad sequence".into()));
        }
        let (done, completion) = oneshot::channel();
        let command = KeySequence {
            keys: keys.to_vec(),
            pt: self.format.pt,
            done,
        };
        if self.hangup.is_cancelled() || self.tx.try_send(Command::Send(command)).is_err() {
            return Err(FlowcatError::Protocol("keypad output unavailable".into()));
        }
        Ok(completion)
    }
}

/// Keep pipeline processing responsive. The bounded TX queue limits outstanding
/// receipts. Only normal End waits for local completion.
#[derive(Default)]
pub(crate) struct PendingKeys(VecDeque<oneshot::Receiver<()>>);

fn uncertain() -> FlowcatError {
    FlowcatError::Transport("keypad delivery uncertain".into())
}

impl PendingKeys {
    pub(crate) fn enqueue(
        &mut self,
        output: KeypadOutput,
        keys: &[KeypadEntry],
    ) -> Result<(), FlowcatError> {
        let KeypadOutput::Ready(sender) = output else {
            return Err(FlowcatError::Protocol(
                "telephone events were not negotiated".into(),
            ));
        };
        while let Some(receipt) = self.0.front_mut() {
            match receipt.try_recv() {
                Ok(()) => {
                    self.0.pop_front();
                }
                Err(oneshot::error::TryRecvError::Empty) => break,
                Err(oneshot::error::TryRecvError::Closed) => return Err(uncertain()),
            }
        }
        self.0.push_back(sender.submit(keys)?);
        Ok(())
    }

    pub(crate) async fn finish(
        &mut self,
        output: KeypadOutput,
        limit: std::time::Duration,
    ) -> Result<(), FlowcatError> {
        let KeypadOutput::Ready(sender) = output else {
            return Ok(());
        };
        tokio::time::timeout(limit, async {
            for receipt in self.0.drain(..) {
                receipt.await.map_err(|_| uncertain())?;
            }
            // The TX clock pauses speech during digits. Wait for actual queued
            // audio, including audio submitted while the keypad owned the sender.
            tokio::select! {
                biased;
                _ = sender.hangup.cancelled() => Ok(()),
                result = async {
                    let (ack, done) = oneshot::channel();
                    sender.tx.send(Command::Drain(ack)).await.map_err(|_| uncertain())?;
                    done.await.map_err(|_| uncertain())
                } => result,
            }
        })
        .await
        .map_err(|_| uncertain())?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn event_tx_hangup_during_audio_drain_is_not_a_lost_key() {
        let (tx, mut rx) = mpsc::channel(1);
        let stop = CancellationToken::new();
        let sender = KeypadSender::new(
            EventFormat {
                pt: 101,
                allowed: 0xfff,
            },
            tx,
            stop.clone(),
        );
        let mut pending = PendingKeys::default();
        let finish = pending.finish(
            KeypadOutput::Ready(sender),
            std::time::Duration::from_secs(1),
        );
        let close = async {
            let Some(Command::Drain(ack)) = rx.recv().await else {
                panic!("expected audio drain")
            };
            stop.cancel();
            drop(ack);
        };
        let (result, ()) = tokio::join!(finish, close);
        assert!(result.is_ok());
    }
}
