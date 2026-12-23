// SPDX-License-Identifier: Apache-2.0
use super::{Arc, AudioFrame, Frame, Result};
use tokio::{sync::mpsc, task::JoinHandle};

/// Exactly one component owns turn finalization.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Endpointing {
    /// The application or a local VAD sends Finalize.
    Manual,
    /// The remote recognizer consumes continuous audio including silence.
    Provider,
}

/// Ordered input for a persistent recognizer.
#[derive(Debug)]
pub enum SttCommand {
    Audio(Arc<AudioFrame>),
    Finalize,
    AgentSpeaking(bool),
    Mute(bool),
    Finish,
}

/// Ordered input for a single synthesis response.
#[derive(Debug)]
pub enum TtsCommand {
    Text(String),
    Flush,
    /// Drain remaining speech. For interruption use Session::cancel.
    Finish,
}

/// Bounded duplex session. Drain events concurrently with sending commands.
/// Workers must own all I/O futures so aborting the worker releases both halves.
pub struct Session<C> {
    pub commands: mpsc::Sender<C>,
    pub events: mpsc::Receiver<Frame>,
    worker: JoinHandle<Result<()>>,
}
impl<C: Send + 'static> Session<C> {
    /// Spawn a worker with bounded queues in each direction.
    pub fn spawn<F, Fut>(capacity: usize, run: F) -> Self
    where
        F: FnOnce(mpsc::Receiver<C>, mpsc::Sender<Frame>) -> Fut,
        Fut: std::future::Future<Output = Result<()>> + Send + 'static,
    {
        let (commands, rx) = mpsc::channel(capacity);
        let (tx, events) = mpsc::channel(capacity);
        Self {
            commands,
            events,
            worker: tokio::spawn(run(rx, tx)),
        }
    }
    /// Abort even if a queue or socket is blocked.
    pub fn cancel(&self) {
        self.worker.abort();
    }
    /// Call after draining events to observe any provider error.
    pub async fn join(mut self) -> Result<()> {
        (&mut self.worker)
            .await
            .map_err(|_| crate::FlowcatError::Session("speech worker cancelled or failed".into()))?
    }
}
impl<C> Drop for Session<C> {
    fn drop(&mut self) {
        self.worker.abort();
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn streaming_cancel_full_output() {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let session = Session::<TtsCommand>::spawn(1, move |_, events| async move {
            events.send(Frame::LlmResponseStart).await.unwrap();
            tx.send(()).unwrap();
            events.send(Frame::LlmResponseEnd).await.unwrap();
            Ok(())
        });
        rx.await.unwrap();
        session.cancel();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), session.join())
                .await
                .unwrap()
                .is_err()
        );
    }
}
