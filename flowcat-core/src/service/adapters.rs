// SPDX-License-Identifier: Apache-2.0
//
//! Service-processor adapters — the public [`FrameProcessor`] wrappers that lift a
//! frozen [`SttService`]/[`LlmService`]/[`TtsService`] (in [`crate::service`]) into
//! a pipeline node.
//!
//! Legacy services run one bounded request inline. Streaming services own their
//! I/O inside a session. An adapter task pumps events concurrently with commands
//! so both directions can make progress under bounded backpressure. Graceful
//! shutdown joins the pump before the runtime forwards End.

use std::sync::Arc;

use super::{
    text_aggregation::TextBuffer, Aggregation, Endpointing, Session, SttCommand, TtsCommand,
};
use crate::processor::{
    frame::{Direction, FrameMeta},
    StopReason,
};
use async_trait::async_trait;
use futures::StreamExt;
use serde_json::json;
use tokio::sync::{mpsc, watch, Mutex};
use tokio::time::{sleep_until, Instant};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

use crate::error::Result;
use crate::processor::frame::{Frame, LlmContext, ServiceKind, StartParams};
use crate::processor::metrics::MetricsData;
use crate::processor::{Envelope, FrameProcessor, Link, ProcessorSetup};
use crate::service::{LlmService, SttService, TtsService};

// ===========================================================================
// SttProcessor — wraps an SttService.
// ===========================================================================

struct Recognition {
    commands: mpsc::Sender<SttCommand>,
    pump: AbortOnDropHandle<()>,
}

impl Recognition {
    fn spawn(
        mut session: Session<SttCommand>,
        link: Link,
        cancel: CancellationToken,
        generation: Option<watch::Sender<u64>>,
    ) -> Self {
        let commands = session.commands.clone();
        let pump = AbortOnDropHandle::new(tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => (),
                _ = async {
                    while let Some(event) = session.events.recv().await {
                        if matches!(event,Frame::UserStartedSpeaking) {
                            if let Some(clock)=&generation {clock.send_modify(|id|*id+=1);}
                        }
                        let direction=if matches!(event,Frame::Error{..}) {Direction::Upstream} else {Direction::Downstream};
                        let origin=generation.as_ref().map(|clock| *clock.borrow());
                        link.push(FrameMeta::tagged(&event,origin),event,direction).await;
                    }
                    if let Err(e) = session.join().await {
                        link.push_error(format!("stt: {e}"), false).await;
                    }
                } => (),
            }
        }));
        Self { commands, pump }
    }
}

/// Wraps an [`SttService`]: on `InputAudio`, run STT and forward its frames
/// downstream; on [`Frame::SttMute`] toggles the service's mute; everything else
/// passes through unchanged.
pub struct SttProcessor<S: SttService> {
    /// The wrapped STT service (shared so a provider impl can also drive its own
    /// internal streaming reader from the same handle).
    svc: Arc<Mutex<S>>,
    mode: Option<Endpointing>,
    generation: Option<watch::Sender<u64>>,
    reports_usage: bool,
    cancel: CancellationToken,
    recognition: Option<Recognition>,
    /// Audio seconds forwarded to STT since the last `SttUsage` flush. Flushed
    /// each ~1s as a `Frame::Metrics(SttUsage)` so the recorder can fold it into
    /// `usage_metrics` for per-minute billing.
    pending_audio_seconds: f64,
}

impl<S: SttService> SttProcessor<S> {
    pub(crate) fn with_turn_interrupt(mut self, generation: Option<watch::Sender<u64>>) -> Self {
        self.generation = generation;
        self
    }
    /// Wrap `svc` as a pipeline processor.
    pub fn new(svc: S) -> Self {
        Self {
            mode: svc.streaming_mode(),
            generation: None,
            reports_usage: svc.reports_usage(),
            svc: Arc::new(Mutex::new(svc)),
            pending_audio_seconds: 0.0,
            recognition: None,
            cancel: CancellationToken::new(),
        }
    }
}

#[async_trait]
impl<S: SttService + 'static> FrameProcessor for SttProcessor<S> {
    fn name(&self) -> &str {
        // `name()` is `&str`; the provider name lives behind the async mutex, so we
        // return a stable static name for tracing/observers.
        "Stt"
    }

    async fn start(&mut self, _s: &ProcessorSetup, p: &StartParams) -> Result<()> {
        self.cancel = _s.cancel.clone();
        self.svc.lock().await.start(p).await
    }

    async fn stop(&mut self, reason: StopReason) -> Result<()> {
        if let Some(recognition) = self.recognition.take() {
            if reason == StopReason::EndOfTask {
                let _ = recognition.commands.send(SttCommand::Finish).await;
                recognition
                    .pump
                    .await
                    .map_err(|_| crate::FlowcatError::Session("recognition pump failed".into()))?;
            }
        }
        Ok(())
    }

    fn can_generate_metrics(&self) -> bool {
        true
    }

    async fn process_frame(&mut self, env: Envelope, link: &Link) -> Result<()> {
        if let Frame::InputAudio(audio) = &env.frame {
            if !self.reports_usage {
                // Accrue the audio duration fed to STT (the billable basis for
                // per-minute streaming STT); flush as an `SttUsage` metric each ~1s.
                let channels = audio.num_channels.max(1) as f64;
                self.pending_audio_seconds +=
                    audio.pcm.len() as f64 / channels / audio.sample_rate.max(1) as f64;
                if self.pending_audio_seconds >= 1.0 {
                    link.push_down(Frame::Metrics(vec![MetricsData::SttUsage {
                        processor: "stt".to_string(),
                        audio_seconds: self.pending_audio_seconds,
                    }]))
                    .await;
                    self.pending_audio_seconds = 0.0;
                }
            }
        }
        if let Some(mode) = self.mode {
            let command = match &env.frame {
                Frame::InputAudio(audio) => Some(SttCommand::Audio(audio.clone())),
                Frame::SttMute(muted) => Some(SttCommand::Mute(*muted)),
                Frame::UserStoppedSpeaking if mode == Endpointing::Manual => {
                    Some(SttCommand::Finalize)
                }
                Frame::BotStartedSpeaking => Some(SttCommand::AgentSpeaking(true)),
                Frame::BotStoppedSpeaking => Some(SttCommand::AgentSpeaking(false)),
                _ => None,
            };
            if let Some(command) = command {
                // Link is first available here. Keep one reader across all turns.
                if self.recognition.is_none() {
                    let session = self.svc.lock().await.open_stream()?;
                    self.recognition = Some(Recognition::spawn(
                        session,
                        link.clone(),
                        self.cancel.clone(),
                        self.generation.clone(),
                    ));
                }
                if let Some(recognition) = &self.recognition {
                    // The reader reports worker failure exactly once. Never replay
                    // audio into a new session after a disconnect.
                    let _ = recognition.commands.send(command).await;
                }
            }
            if !matches!(env.frame, Frame::InputAudio(_)) {
                link.push(env.meta, env.frame, env.direction).await;
            }
            return Ok(());
        }
        match &env.frame {
            Frame::InputAudio(audio) => {
                // Bounded round-trip: the (streaming) provider impl returns whatever
                // its internal reader has decoded. Await it so the produced frames
                // are enqueued downstream in order before the next frame is handled.
                let frames = self.svc.lock().await.run_stt(audio.clone()).await;
                match frames {
                    Ok(frames) => {
                        for f in frames {
                            link.push_down(f).await;
                        }
                    }
                    Err(e) => link.push_error(format!("stt: {e}"), false).await,
                }
            }
            // End of a VAD-delimited utterance: give a batch service the chance to
            // transcribe its buffered tail now instead of waiting for its next
            // fixed window (which would split the turn). No-op for a streaming
            // service — `SttService::flush` defaults to returning nothing.
            Frame::UserStoppedSpeaking => {
                match self.svc.lock().await.flush().await {
                    Ok(frames) => {
                        for f in frames {
                            link.push_down(f).await;
                        }
                    }
                    Err(e) => link.push_error(format!("stt flush: {e}"), false).await,
                }
                link.push(env.meta, env.frame, env.direction).await;
            }
            // STT mute control (pipecat `STTMuteFrame`). Forward so a downstream
            // observer/UI still sees it.
            Frame::SttMute(muted) => {
                self.svc.lock().await.set_muted(*muted).await;
                link.push(env.meta, env.frame, env.direction).await;
            }
            _ => link.push(env.meta, env.frame, env.direction).await,
        }
        Ok(())
    }
}

// ===========================================================================
// LlmProcessor — wraps an LlmService, driven by the context aggregator.
// ===========================================================================

/// Wraps an [`LlmService`]: on a [`Frame::LlmContext`] (built by the user context
/// aggregator) it runs the LLM and forwards the streamed response frames
/// downstream. As a fallback it also runs on a bare final `Transcription` (wrapping
/// it in a single-message context) so the adapter works **without** an aggregator
/// in front (the direct `STT → LLM → TTS` fixture path). In the cascaded builder
/// the user aggregator *consumes* the final transcription and emits `LlmContext`
/// instead, so the LLM is triggered exactly once per turn (no double-run).
///
/// The streamed frames are pushed as they arrive (true token streaming); the whole
/// stream is consumed before `process_frame` returns so a following terminal frame
/// can't drain the downstream TTS before the response lands. Tools pushed via
/// [`Frame::UpdateSettings`] (target `Llm`) update the service's tool set.
pub struct LlmProcessor<L: LlmService> {
    /// The wrapped LLM service.
    svc: Arc<Mutex<L>>,
    /// Optional barge-in generation counter (see
    /// [`VadProcessor::with_interrupt_flag`](crate::audio::VadProcessor)):
    /// checked between streamed chunks so an in-flight completion stops pushing
    /// promptly when the user barges in. The frame-path `Interruption` cannot do
    /// this — `process_frame` is already running when it arrives.
    generation: Option<watch::Receiver<u64>>,
    cancel: CancellationToken,
    interrupt_flag: Option<Arc<std::sync::atomic::AtomicU64>>,
}

impl<L: LlmService> LlmProcessor<L> {
    /// Wrap `svc` as a pipeline processor.
    pub fn new(svc: L) -> Self {
        Self {
            svc: Arc::new(Mutex::new(svc)),
            interrupt_flag: None,
            generation: None,
            cancel: CancellationToken::new(),
        }
    }

    /// Cancel an in-flight stream when `flag` is bumped (duplex barge-in).
    pub fn with_interrupt_flag(mut self, flag: Arc<std::sync::atomic::AtomicU64>) -> Self {
        self.interrupt_flag = Some(flag);
        self
    }

    pub(crate) fn with_generation(mut self, generation: Option<watch::Receiver<u64>>) -> Self {
        self.generation = generation;
        self
    }

    async fn run(&self, ctx: &LlmContext, link: &Link, origin: Option<u64>) {
        let mut generation = self.generation.clone();
        let tag = origin.or_else(|| generation.as_ref().map(|rx| *rx.borrow()));
        let obsolete = async {
            match generation.as_mut() {
                Some(rx) => {
                    let _ = rx.wait_for(|g| Some(*g) != tag).await;
                }
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            _=self.cancel.cancelled()=>(),
            _=obsolete=>(),
            _=self.drive(ctx,link,tag)=>(),
        }
    }

    /// Run the LLM over `ctx`, pushing each streamed frame downstream in order.
    async fn drive(&self, ctx: &LlmContext, link: &Link, tag: Option<u64>) {
        tracing::debug!(messages = ctx.messages.len(), "cascaded LLM run");
        let mut guard = self.svc.lock().await;
        // `run_llm` returns a `BoxStream<'a, Frame>` borrowing the guard, so the
        // guard outlives the stream. Push each frame as it arrives (true streaming);
        // `link.push_down` doesn't touch the guard, so the borrow is fine.
        let mut pushed = 0usize;
        let start_gen = self
            .interrupt_flag
            .as_ref()
            .map(|f| f.load(std::sync::atomic::Ordering::SeqCst));
        let mut cancelled = false;
        let err = match guard.run_llm(ctx).await {
            Ok(mut stream) => {
                let mut seen = std::collections::HashSet::new();
                while let Some(mut f) = stream.next().await {
                    // Some providers reuse synthetic tool ids on the next run.
                    if let Frame::FunctionCallsStarted(calls) = &mut f {
                        calls.retain(|c| {
                            c.tool_call_id.is_empty() || seen.insert(c.tool_call_id.clone())
                        });
                        if calls.is_empty() {
                            continue;
                        }
                    }
                    // Cooperative barge-in cancel: stop consuming (and pushing)
                    // as soon as the barge-in generation moves. Dropping the
                    // stream aborts the underlying request.
                    if let (Some(flag), Some(g0)) = (&self.interrupt_flag, start_gen) {
                        if flag.load(std::sync::atomic::Ordering::SeqCst) != g0 {
                            cancelled = true;
                            break;
                        }
                    }
                    pushed += 1;
                    link.push(FrameMeta::tagged(&f, tag), f, Direction::Downstream)
                        .await;
                }
                None
            }
            Err(e) => Some(format!("llm: {e}")),
        };
        if cancelled {
            tracing::debug!(pushed, "cascaded LLM stream cancelled by barge-in");
            // Close the response framing so downstream aggregators can't wedge
            // in an open in_response span.
            link.push_down(Frame::LlmResponseEnd).await;
        }
        drop(guard);
        match &err {
            Some(msg) => tracing::warn!(error = %msg, "cascaded LLM error"),
            None => tracing::debug!(frames = pushed, "cascaded LLM produced frames"),
        }
        if let Some(msg) = err {
            link.push_error(msg, false).await;
        }
    }
}

#[async_trait]
impl<L: LlmService + 'static> FrameProcessor for LlmProcessor<L> {
    fn name(&self) -> &str {
        "Llm"
    }

    async fn start(&mut self, _s: &ProcessorSetup, p: &StartParams) -> Result<()> {
        self.cancel = _s.cancel.clone();
        self.svc.lock().await.start(p).await
    }

    fn can_generate_metrics(&self) -> bool {
        true
    }

    async fn process_frame(&mut self, env: Envelope, link: &Link) -> Result<()> {
        match &env.frame {
            // The aggregated context to run (the cascaded path's single trigger).
            Frame::LlmContext(ctx) => {
                self.run(ctx, link, env.meta.generation()).await;
            }
            // Fallback (no-aggregator fixture path): a bare final transcription —
            // wrap it in a single-message context so the adapter still works. The
            // cascaded user aggregator consumes the transcription before it reaches
            // here, so this never double-fires alongside `LlmContext`.
            Frame::Transcription {
                text, final_: true, ..
            } => {
                let ctx = LlmContext {
                    messages: vec![json!({"role": "user", "content": text})],
                    tools: vec![],
                };
                self.run(&ctx, link, env.meta.generation()).await;
            }
            // Live tool-set update (pipecat `ServiceUpdateSettingsFrame` → Llm).
            Frame::UpdateSettings {
                target: ServiceKind::Llm,
                settings,
            } => {
                if let Some(tools) = settings.get("tools").and_then(|t| t.as_array()) {
                    let tools = tools
                        .iter()
                        .filter_map(|t| serde_json::from_value(t.clone()).ok())
                        .collect();
                    self.svc.lock().await.set_tools(tools);
                }
                link.push(env.meta, env.frame, env.direction).await;
            }
            _ => link.push(env.meta, env.frame, env.direction).await,
        }
        Ok(())
    }
}

// ===========================================================================
// TtsProcessor — wraps a TtsService.
// ===========================================================================

struct Synthesis {
    input: mpsc::Sender<String>,
    pump: AbortOnDropHandle<()>,
}

async fn feed_text(
    mut input: mpsc::Receiver<String>,
    commands: mpsc::Sender<TtsCommand>,
    config: Aggregation,
) -> std::result::Result<(), mpsc::error::SendError<TtsCommand>> {
    let delay = config.max_delay;
    let mut buffer = TextBuffer::new(config);
    let mut deadline = Instant::now();
    loop {
        let chunks = tokio::select! {
            biased;
            _ = sleep_until(deadline), if !buffer.is_empty() => vec![buffer.take()],
            token = input.recv() => {
                let Some(token) = token else { break };
                let empty = buffer.is_empty();
                let chunks = buffer.push(&token);
                if empty || !chunks.is_empty() {
                    deadline = Instant::now() + delay;
                }
                chunks
            }
        };
        for chunk in chunks {
            let flush = !chunk.trim().is_empty();
            commands.send(TtsCommand::Text(chunk)).await?;
            if flush {
                commands.send(TtsCommand::Flush).await?;
            }
        }
    }
    let tail = buffer.take();
    if !tail.is_empty() {
        commands.send(TtsCommand::Text(tail)).await?;
        commands.send(TtsCommand::Flush).await?;
    }
    commands.send(TtsCommand::Finish).await
}

async fn synthesis_events(mut session: Session<TtsCommand>, link: &Link, generation: Option<u64>) {
    let push = |frame: Frame| async move {
        let meta = FrameMeta::tagged(&frame, generation);
        link.push(meta, frame, Direction::Downstream).await;
    };
    let mut started = false;
    while let Some(frame) = session.events.recv().await {
        match frame {
            Frame::TtsAudio { audio, .. } => {
                if !started {
                    push(Frame::TtsStarted { context_id: None }).await;
                    started = true;
                }
                push(Frame::OutputAudio(audio)).await;
            }
            Frame::TtsStarted { .. } | Frame::TtsStopped { .. } => (),
            other => push(other).await,
        }
    }
    if let Err(e) = session.join().await {
        link.push_error(format!("tts: {e}"), false).await;
    }
    if started {
        push(Frame::TtsStopped { context_id: None }).await;
    }
}

impl Synthesis {
    fn spawn(
        session: Session<TtsCommand>,
        config: Aggregation,
        link: Link,
        generation: Option<u64>,
        mut clock: Option<watch::Receiver<u64>>,
        cancel: CancellationToken,
    ) -> Self {
        let (input, rx) = mpsc::channel(8);
        let pump = AbortOnDropHandle::new(tokio::spawn(async move {
            let obsolete = async {
                if let Some(ref mut clock) = clock {
                    let _ = clock.wait_for(|id| Some(*id) != generation).await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            let feed = feed_text(rx, session.commands.clone(), config);
            let events = synthesis_events(session, &link, generation);
            tokio::pin!(events);
            // A generation change drops all pending sends, including a full sink.
            tokio::select! {
                biased;
                _ = cancel.cancelled() => (),
                _ = obsolete => (),
                _ = async {
                    tokio::select! {
                        _ = &mut events => (),
                        _ = feed => events.await,
                    }
                } => (),
            }
        }));
        Self { input, pump }
    }

    async fn finish(self) -> Result<()> {
        drop(self.input);
        self.pump
            .await
            .map_err(|_| crate::FlowcatError::Session("synthesis pump failed".into()))
    }
}

/// Wraps a [`TtsService`]: on `TtsSpeak`/`LlmText`, synthesize and forward audio
/// frames (mapping `TtsAudio` → `OutputAudio` so a transport-out sink can play it).
///
/// `TtsSpeak` is the aggregator-driven trigger (one full sentence/utterance at a
/// time); a bare `LlmText` is also accepted so the adapter works token-by-token
/// without an aggregator in front.
pub struct TtsProcessor<T: TtsService> {
    /// The wrapped TTS service.
    svc: Arc<Mutex<T>>,
    aggregation: Option<Aggregation>,
    generation: Option<watch::Receiver<u64>>,
    cancel: CancellationToken,
    active: Option<Synthesis>,
}

impl<T: TtsService> TtsProcessor<T> {
    /// Wrap `svc` as a pipeline processor.
    pub fn new(svc: T) -> Self {
        Self {
            aggregation: svc.aggregation(),
            generation: None,
            cancel: CancellationToken::new(),
            active: None,
            svc: Arc::new(Mutex::new(svc)),
        }
    }

    /// Cancel a response as soon as its originating generation is obsolete.
    pub fn with_generation(mut self, generation: watch::Receiver<u64>) -> Self {
        self.generation = Some(generation);
        self
    }

    async fn finish(&mut self) -> Result<()> {
        if let Some(active) = self.active.take() {
            active.finish().await?;
        }
        Ok(())
    }

    async fn stream(&mut self, env: Envelope, link: &Link, config: Aggregation) -> Result<()> {
        let tag = env
            .meta
            .extra
            .as_ref()
            .and_then(|m| m.get("generation"))
            .and_then(|v| v.as_u64());
        let current = self.generation.as_ref().map(|rx| *rx.borrow());
        if matches!((tag,current), (Some(a),Some(b)) if a != b) {
            return Ok(());
        }
        let explicit = matches!(env.frame, Frame::TtsSpeak { .. });
        if explicit || matches!(env.frame, Frame::LlmResponseStart) {
            self.finish().await?;
            let session = self.svc.lock().await.open_stream()?;
            self.active = Some(Synthesis::spawn(
                session,
                config,
                link.clone(),
                tag.or(current),
                self.generation.clone(),
                self.cancel.clone(),
            ));
        }
        match env.frame {
            Frame::LlmResponseStart => (),
            Frame::TtsSpeak { text, .. } | Frame::LlmText(text) => {
                if let Some(active) = &self.active {
                    // Bound each queued string even when TtsSpeak carries a long response.
                    let mut remaining = text.as_str();
                    while !remaining.is_empty() {
                        let mut split = remaining.len().min(4096);
                        while !remaining.is_char_boundary(split) {
                            split -= 1;
                        }
                        if active
                            .input
                            .send(remaining[..split].to_owned())
                            .await
                            .is_err()
                        {
                            break;
                        }
                        remaining = &remaining[split..];
                    }
                }
                if explicit {
                    self.finish().await?;
                }
            }
            Frame::LlmResponseEnd => self.finish().await?,
            other => link.push(env.meta, other, env.direction).await,
        }
        Ok(())
    }

    /// Synthesize `text`, mapping each `TtsAudio` to `OutputAudio` for the sink.
    async fn run(&self, text: &str, link: &Link) {
        tracing::debug!(chars = text.len(), "cascaded TTS run");
        let frames = self.svc.lock().await.run_tts(text).await;
        match frames {
            Ok(frames) => {
                tracing::debug!(frames = frames.len(), "cascaded TTS produced frames");
                // Report characters synthesized for cost accounting. Count Unicode
                // chars (not byte len) so multilingual text (Hindi/Telugu) bills
                // correctly. Emitted only on success (a failed synth bills nothing);
                // folded by the recorder into usage_metrics, priced per-1k-chars.
                link.push_down(Frame::Metrics(vec![MetricsData::TtsUsage {
                    processor: "tts".to_string(),
                    characters: text.chars().count() as u64,
                }]))
                .await;
                for f in frames {
                    let f = match f {
                        // Map TtsAudio → OutputAudio so a transport-out sink plays it.
                        Frame::TtsAudio { audio, .. } => Frame::OutputAudio(audio),
                        other => other,
                    };
                    link.push_down(f).await;
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, "cascaded TTS error");
                link.push_error(format!("tts: {e}"), false).await;
            }
        }
    }
}

#[async_trait]
impl<T: TtsService + 'static> FrameProcessor for TtsProcessor<T> {
    fn name(&self) -> &str {
        "Tts"
    }

    async fn start(&mut self, _s: &ProcessorSetup, p: &StartParams) -> Result<()> {
        self.cancel = _s.cancel.clone();
        self.svc.lock().await.start(p).await
    }

    async fn stop(&mut self, reason: StopReason) -> Result<()> {
        if reason == StopReason::EndOfTask {
            self.finish().await?;
        } else {
            self.active = None;
        }
        Ok(())
    }

    async fn on_interruption(&mut self) -> Result<()> {
        // A delayed interruption can reach us after fresh work has begun.
        if self.generation.is_none() {
            self.active = None;
        }
        Ok(())
    }

    fn can_generate_metrics(&self) -> bool {
        true
    }

    async fn process_frame(&mut self, env: Envelope, link: &Link) -> Result<()> {
        if let Some(config) = self.aggregation.clone() {
            return self.stream(env, link, config).await;
        }
        match &env.frame {
            // The assistant aggregator emits one TtsSpeak per assembled utterance.
            Frame::TtsSpeak { text, .. } => {
                self.run(text, link).await;
            }
            // Fallback: a raw LLM text token with no aggregator in front.
            Frame::LlmText(text) => {
                self.run(text, link).await;
            }
            _ => link.push(env.meta, env.frame, env.direction).await,
        }
        Ok(())
    }
}

// ===========================================================================
// Tests — the barge-in seams the adapters own (offline, no provider).
// ===========================================================================
#[cfg(test)]
mod tests {
    use super::*;
    use crate::observer::{FrameEvent, FrameObserver};
    use crate::pipeline::{Pipeline, PipelineTask, PipelineTaskParams};
    use crate::processor::frame::AudioFrame;
    use crate::service::Tool;
    use futures::stream::BoxStream;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Mutex as StdMutex;
    use std::time::Duration;

    /// Records every frame name the pipeline processed, plus the `LlmText` payloads.
    #[derive(Default)]
    struct Tap {
        names: StdMutex<Vec<&'static str>>,
        llm_text: StdMutex<Vec<String>>,
        transcripts: StdMutex<Vec<String>>,
    }
    #[async_trait]
    impl FrameObserver for Tap {
        async fn on_process(&self, e: &FrameEvent<'_>) {
            self.names.lock().unwrap().push(e.frame.name());
            match &e.frame {
                // One entry per *distinct* emitted frame — `on_process` fires once
                // per processor that sees it, so dedupe on the internal Sink hop.
                Frame::LlmText(t) if e.processor == "Sink" => {
                    self.llm_text.lock().unwrap().push(t.clone())
                }
                Frame::Transcription { text, .. } if e.processor == "Sink" => {
                    self.transcripts.lock().unwrap().push(text.clone())
                }
                _ => {}
            }
        }
    }

    // ---- STT flush seam ---------------------------------------------------

    /// A batch-style STT: buffers audio and only transcribes on `flush()` — the
    /// shape `whisper_local` has, and the reason the seam exists.
    struct BufferingStt {
        buffered: usize,
    }
    #[async_trait]
    impl SttService for BufferingStt {
        fn name(&self) -> &str {
            "BufferingStt"
        }
        async fn start(&mut self, _p: &StartParams) -> Result<()> {
            Ok(())
        }
        async fn run_stt(&mut self, audio: Arc<AudioFrame>) -> Result<Vec<Frame>> {
            self.buffered += audio.pcm.len();
            Ok(vec![])
        }
        async fn flush(&mut self) -> Result<Vec<Frame>> {
            if self.buffered == 0 {
                return Ok(vec![]);
            }
            let n = std::mem::take(&mut self.buffered);
            Ok(vec![Frame::Transcription {
                text: format!("{n} samples"),
                user_id: Arc::from("user"),
                language: None,
                final_: true,
            }])
        }
        async fn set_muted(&mut self, _muted: bool) {}
    }

    /// `UserStoppedSpeaking` (a VAD falling edge) must reach the service as a
    /// `flush()` — otherwise a batch STT's last window sits in its buffer until the
    /// *next* turn's audio arrives, and two utterances merge into one late
    /// transcript. (The edge is a System frame and the transcription a Control one,
    /// so their *arrival* order downstream is set by the channel split, not here;
    /// what this pins is that the flush happens and its text is emitted.)
    #[tokio::test]
    async fn user_stopped_speaking_flushes_a_batch_stt_before_forwarding_the_edge() {
        let tap = Arc::new(Tap::default());
        let pipeline = Pipeline::new(vec![Box::new(SttProcessor::new(BufferingStt {
            buffered: 0,
        }))]);
        let task = PipelineTask::new(
            pipeline,
            PipelineTaskParams::default(),
            vec![tap.clone() as Arc<dyn FrameObserver>],
        );

        task.queue_frame(Frame::InputAudio(Arc::new(AudioFrame::mono(
            vec![1i16; 40],
            16_000,
        ))))
        .await;
        task.queue_frame(Frame::UserStoppedSpeaking).await;
        task.stop_when_done().await;
        tokio::time::timeout(Duration::from_secs(5), task.run())
            .await
            .expect("stt flush pipeline timed out")
            .expect("run ok");

        assert_eq!(
            tap.transcripts.lock().unwrap().clone(),
            vec!["40 samples".to_string()],
            "the buffered tail must be transcribed at the falling edge"
        );
        let names = tap.names.lock().unwrap().clone();
        assert!(
            names.contains(&"UserStoppedSpeaking"),
            "the edge must still be forwarded after the flush; saw {names:?}"
        );
    }

    /// The default `flush()` is a no-op, so a streaming service (which does its own
    /// endpointing) is unaffected by the new seam.
    #[tokio::test]
    async fn default_flush_is_a_no_op_for_a_streaming_service() {
        struct Streaming;
        #[async_trait]
        impl SttService for Streaming {
            fn name(&self) -> &str {
                "Streaming"
            }
            async fn start(&mut self, _p: &StartParams) -> Result<()> {
                Ok(())
            }
            async fn run_stt(&mut self, _a: Arc<AudioFrame>) -> Result<Vec<Frame>> {
                Ok(vec![])
            }
            async fn set_muted(&mut self, _muted: bool) {}
        }
        assert!(Streaming.flush().await.expect("flush ok").is_empty());
    }

    // ---- LLM cooperative barge-in cancel -----------------------------------

    /// An LLM whose stream raises the shared barge-in flag partway through, i.e.
    /// the user barges in while the completion is still streaming.
    struct BargeInMidStream {
        flag: Arc<AtomicU64>,
        chunks: usize,
        /// Zero-based index of the chunk at which the barge-in fires.
        at: usize,
    }
    #[async_trait]
    impl LlmService for BargeInMidStream {
        fn name(&self) -> &str {
            "BargeInMidStream"
        }
        async fn start(&mut self, _p: &StartParams) -> Result<()> {
            Ok(())
        }
        async fn run_llm<'a>(&'a mut self, _ctx: &'a LlmContext) -> Result<BoxStream<'a, Frame>> {
            let flag = self.flag.clone();
            let (chunks, at) = (self.chunks, self.at);
            Ok(Box::pin(futures::stream::unfold(0usize, move |i| {
                let flag = flag.clone();
                async move {
                    if i >= chunks {
                        return None;
                    }
                    if i == at {
                        flag.fetch_add(1, Ordering::SeqCst);
                    }
                    Some((Frame::LlmText(format!("t{i}")), i + 1))
                }
            })))
        }
        fn set_tools(&mut self, _tools: Vec<Tool>) {}
    }

    async fn run_llm_turn(llm: LlmProcessor<BargeInMidStream>) -> Arc<Tap> {
        let tap = Arc::new(Tap::default());
        let task = PipelineTask::new(
            Pipeline::new(vec![Box::new(llm)]),
            PipelineTaskParams::default(),
            vec![tap.clone() as Arc<dyn FrameObserver>],
        );
        task.queue_frame(Frame::LlmContext(Arc::new(LlmContext {
            messages: vec![json!({"role": "user", "content": "hi"})],
            tools: vec![],
        })))
        .await;
        task.stop_when_done().await;
        tokio::time::timeout(Duration::from_secs(5), task.run())
            .await
            .expect("llm pipeline timed out")
            .expect("run ok");
        tap
    }

    /// With the flag wired, a barge-in mid-stream stops the adapter pushing further
    /// tokens and closes the response framing. Without the cancel the whole reply
    /// would still be assembled and spoken *after* the user interrupted — the frame
    /// path can't preempt a `process_frame` that is already inside the stream.
    #[tokio::test]
    async fn barge_in_flag_cancels_an_in_flight_llm_stream() {
        let flag = Arc::new(AtomicU64::new(0));
        let tap = run_llm_turn(
            LlmProcessor::new(BargeInMidStream {
                flag: flag.clone(),
                chunks: 6,
                at: 2,
            })
            .with_interrupt_flag(flag),
        )
        .await;

        assert_eq!(
            tap.llm_text.lock().unwrap().clone(),
            vec!["t0".to_string(), "t1".to_string()],
            "tokens from the barge-in chunk onward must not be pushed"
        );
        assert!(
            tap.names.lock().unwrap().contains(&"LlmResponseEnd"),
            "a cancelled stream must still close its response framing"
        );
    }

    /// Same LLM, no flag wired (the default / half-duplex path): every token is
    /// pushed. Guards against the cancel changing stock behaviour.
    #[tokio::test]
    async fn without_the_flag_the_whole_stream_is_pushed() {
        // Same barge-in mid-stream, but no `with_interrupt_flag` — the adapter has
        // nothing to poll, so it streams to completion exactly as it does today.
        let tap = run_llm_turn(LlmProcessor::new(BargeInMidStream {
            flag: Arc::new(AtomicU64::new(0)),
            chunks: 4,
            at: 1,
        }))
        .await;
        assert_eq!(tap.llm_text.lock().unwrap().len(), 4);
    }
}

#[cfg(test)]
mod streaming_tests {
    use super::*;
    use crate::processor::frame::AudioFrame;
    use crate::processor::{frame::Direction, StopReason};
    use crate::processor::{runtime::channel, Clock, ProcessorRx};
    use crate::service::{Aggregation, Endpointing, Session, SttCommand, TtsCommand};
    use std::time::Duration;
    use tokio::time::timeout;

    fn test_link() -> (Link, ProcessorRx) {
        let (tx, rx) = channel("sink".into(), 1);
        (
            Link {
                next: Some(tx),
                prev: None,
                name: "test".into(),
                clock: Clock::new(),
                observer: None,
                enable_metrics: false,
                enable_usage_metrics: false,
                ttfb_start: Arc::default(),
                processing_start: Arc::default(),
            },
            rx,
        )
    }

    fn down(frame: Frame) -> Envelope {
        Envelope::new(frame, Direction::Downstream)
    }

    struct Synth;
    #[tokio::test]
    async fn streaming_transcription_carries_original_turn() {
        let (link, mut rx) = test_link();
        let (tx, clock) = watch::channel(4);
        let s = Session::spawn(3, |_, events| async move {
            events
                .send(Frame::Transcription {
                    text: "first".into(),
                    user_id: "u".into(),
                    language: None,
                    final_: true,
                })
                .await
                .unwrap();
            events.send(Frame::UserStartedSpeaking).await.unwrap();
            Ok(())
        });
        let worker = Recognition::spawn(s, link, CancellationToken::new(), Some(tx));
        worker.pump.await.unwrap();
        assert_eq!(*clock.borrow(), 5);
        assert_eq!(rx.normal.recv().await.unwrap().meta.generation(), Some(4));
    }
    #[tokio::test]
    async fn streaming_failed_audio_closes_started_span() {
        let (link, mut rx) = test_link();
        let s = Session::spawn(1, |_, events| async move {
            events
                .send(Frame::TtsAudio {
                    audio: Arc::new(AudioFrame::mono(vec![1], 8000)),
                    context_id: None,
                })
                .await
                .unwrap();
            Err(crate::FlowcatError::Network("disconnect".into()))
        });
        let capture = async {
            for name in ["TtsStarted", "OutputAudio", "TtsStopped"] {
                assert_eq!(
                    timeout(Duration::from_secs(1), rx.normal.recv())
                        .await
                        .unwrap()
                        .unwrap()
                        .frame
                        .name(),
                    name
                );
            }
        };
        tokio::join!(synthesis_events(s, &link, None), capture);
    }
    #[tokio::test]
    async fn streaming_cancel_stalled_model_and_keep_new_turn() {
        struct Stalled(bool);
        #[async_trait]
        impl LlmService for Stalled {
            fn name(&self) -> &str {
                "stalled"
            }
            async fn start(&mut self, _: &StartParams) -> Result<()> {
                Ok(())
            }
            fn set_tools(&mut self, _: Vec<crate::service::Tool>) {}
            async fn run_llm<'a>(
                &'a mut self,
                _: &'a LlmContext,
            ) -> Result<futures::stream::BoxStream<'a, Frame>> {
                if !self.0 {
                    self.0 = true;
                    std::future::pending::<()>().await;
                }
                Ok(futures::stream::iter([Frame::LlmResponseStart]).boxed())
            }
        }
        let (tx, generation) = watch::channel(0);
        let mut llm = LlmProcessor::new(Stalled(false)).with_generation(Some(generation));
        let (link, mut sink) = test_link();
        let turn = || {
            down(Frame::LlmContext(Arc::new(LlmContext {
                messages: vec![],
                tools: vec![],
            })))
        };
        timeout(Duration::from_secs(1), async {
            tokio::join!(
                async {
                    llm.process_frame(turn(), &link).await.unwrap();
                },
                async {
                    tokio::task::yield_now().await;
                    tx.send_replace(1);
                }
            );
            llm.process_frame(turn(), &link).await.unwrap();
            assert_eq!(sink.normal.recv().await.unwrap().meta.generation(), Some(1));
        })
        .await
        .unwrap();
    }
    #[async_trait]
    impl TtsService for Synth {
        fn name(&self) -> &str {
            "test"
        }
        fn sample_rate(&self) -> u32 {
            16000
        }
        async fn start(&mut self, _: &StartParams) -> Result<()> {
            Ok(())
        }
        async fn run_tts(&mut self, _: &str) -> Result<Vec<Frame>> {
            panic!("legacy TTS")
        }
        fn aggregation(&self) -> Option<Aggregation> {
            Some(Aggregation {
                max_delay: Duration::from_millis(10),
                ..Aggregation::default()
            })
        }
        fn open_stream(&mut self) -> Result<Session<TtsCommand>> {
            Ok(Session::spawn(1, |mut commands, events| async move {
                let mut text = String::new();
                while let Some(command) = commands.recv().await {
                    match command {
                        TtsCommand::Text(chunk) => text.push_str(&chunk),
                        TtsCommand::Flush => {
                            let pcm = text.drain(..).map(|c| c as i16).collect();
                            if events
                                .send(Frame::TtsAudio {
                                    audio: Arc::new(AudioFrame::mono(pcm, 16000)),
                                    context_id: None,
                                })
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        TtsCommand::Finish => break,
                    }
                }
                Ok(())
            }))
        }
    }

    #[tokio::test]
    async fn timer_emits_before_response_end_and_stale_audio_is_cancelled_under_backpressure() {
        let (link, mut rx) = test_link();
        let (tx, generation) = tokio::sync::watch::channel(7);
        let mut tts = TtsProcessor::new(Synth).with_generation(generation);
        let mut start = down(Frame::LlmResponseStart);
        start.meta.extra = Some(Arc::new(
            serde_json::from_value(json!({"generation":7})).unwrap(),
        ));
        tts.process_frame(down(Frame::LlmText("ignored".into())), &link)
            .await
            .unwrap();
        tts.process_frame(start.clone(), &link).await.unwrap();
        tts.process_frame(down(Frame::LlmText("ok".into())), &link)
            .await
            .unwrap();
        let started = timeout(Duration::from_secs(2), rx.normal.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(started.frame, Frame::TtsStarted { .. }));
        assert_eq!(started.meta.extra.unwrap()["generation"], 7);
        let out = timeout(Duration::from_secs(2), rx.normal.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(out.meta.extra.unwrap()["generation"], 7);
        assert!(matches!(out.frame, Frame::OutputAudio(a) if a.pcm.as_slice() == [111,107]));
        link.push_down(Frame::Text("full".into())).await;
        tts.process_frame(down(Frame::LlmText("a,b,c,d,e,f.".into())), &link)
            .await
            .unwrap();
        let mut end = Box::pin(tts.process_frame(down(Frame::LlmResponseEnd), &link));
        assert!(timeout(Duration::from_millis(30), &mut end).await.is_err());
        tx.send(8).unwrap();
        timeout(Duration::from_secs(2), end).await.unwrap().unwrap();
        rx.normal.recv().await.unwrap();
        tts.process_frame(start, &link).await.unwrap();
        tts.process_frame(down(Frame::LlmText("stale".into())), &link)
            .await
            .unwrap();
        tts.process_frame(down(Frame::LlmResponseEnd), &link)
            .await
            .unwrap();
        assert!(rx.normal.try_recv().is_err());
    }

    #[tokio::test]
    async fn explicit_speech_drains_before_stop() {
        let (link, mut rx) = test_link();
        let mut tts = TtsProcessor::new(Synth);
        let run = tts.process_frame(
            down(Frame::TtsSpeak {
                text: "hi".into(),
                append_to_context: None,
            }),
            &link,
        );
        let observe = async {
            assert!(matches!(
                rx.normal.recv().await.unwrap().frame,
                Frame::TtsStarted { .. }
            ));
            assert!(
                matches!(rx.normal.recv().await.unwrap().frame,Frame::OutputAudio(a) if a.pcm.as_slice()==[104,105])
            );
            assert!(matches!(
                rx.normal.recv().await.unwrap().frame,
                Frame::TtsStopped { .. }
            ));
        };
        timeout(Duration::from_secs(2), async {
            tokio::join!(run, observe).0.unwrap()
        })
        .await
        .unwrap();
    }

    struct Recognizer(Endpointing);
    #[async_trait]
    impl SttService for Recognizer {
        fn name(&self) -> &str {
            "test"
        }
        async fn start(&mut self, _: &StartParams) -> Result<()> {
            Ok(())
        }
        async fn run_stt(&mut self, _: Arc<AudioFrame>) -> Result<Vec<Frame>> {
            panic!("legacy STT")
        }
        async fn set_muted(&mut self, _: bool) {}
        fn streaming_mode(&self) -> Option<Endpointing> {
            Some(self.0)
        }
        fn open_stream(&mut self) -> Result<Session<SttCommand>> {
            Ok(Session::spawn(1, |mut commands, events| async move {
                let mut trace = String::new();
                while let Some(command) = commands.recv().await {
                    match command {
                        SttCommand::Audio(_) => trace.push('a'),
                        SttCommand::Finalize => trace.push('f'),
                        SttCommand::Finish => {
                            events
                                .send(Frame::Transcription {
                                    text: trace,
                                    user_id: "user".into(),
                                    language: None,
                                    final_: true,
                                })
                                .await
                                .unwrap();
                            break;
                        }
                        _ => (),
                    }
                }
                Ok(())
            }))
        }
    }

    #[tokio::test]
    async fn only_manual_endpoint_finalizes_and_terminal_drains_late_events() {
        for (mode, expected) in [(Endpointing::Manual, "af"), (Endpointing::Provider, "a")] {
            let (link, mut rx) = test_link();
            let mut stt = SttProcessor::new(Recognizer(mode));
            stt.process_frame(
                down(Frame::InputAudio(Arc::new(AudioFrame::mono(
                    vec![1],
                    16000,
                )))),
                &link,
            )
            .await
            .unwrap();
            stt.process_frame(down(Frame::UserStoppedSpeaking), &link)
                .await
                .unwrap();
            timeout(Duration::from_secs(2), stt.stop(StopReason::EndOfTask))
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(rx.normal.try_recv().unwrap().frame, Frame::Transcription{text,..} if text==expected)
            );
        }
    }
}
