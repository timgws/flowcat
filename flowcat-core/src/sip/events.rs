// SPDX-License-Identifier: Apache-2.0

//! Per-dialog telephone events. Inbound keys never enter the audio or observer pipeline.
use super::rfc4733::{decode_event, DtmfSymbol};
use super::sdp::EventFormat;
use crate::{error::FlowcatError, KeypadEntry};
use std::collections::VecDeque;
use tokio::sync::mpsc;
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
