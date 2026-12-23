<!-- SPDX-License-Identifier: Apache-2.0 -->
# Streaming speech services

A call owns one recognizer and creates a synthesizer session per response. No global credential, audio cache or shared socket. Use optional default capability methods on existing service traits, forwarded through Box, to keep existing builders and providers source compatible. Replacing Vec return types would break implementers. A second pipeline would duplicate tools and lifecycle handling.

## Session contract
flowcat_core::service reexports streaming types. SttService::streaming_mode(&self) -> Option<Endpointing> and TtsService::aggregation(&self) -> Option<Aggregation> advertise support. Both offer synchronous open_stream(&mut self) -> Result<Session<SttCommand>> or Result<Session<TtsCommand>>. Network setup belongs inside the spawned worker. Session::spawn(capacity, |commands, events| async move { ... }) takes a bounded mpsc receiver and a bounded mpsc sender of Frame, returning Result<()>. Session exposes commands, events, cancel and join. Dropping or cancelling aborts all I/O including blocked writes. Graceful Finish closes only after downstream events drain. Worker failures surface through join. Bound both message bytes and counts. No detached child tasks.

SttCommand variants Audio(Arc<AudioFrame>), Finalize, AgentSpeaking(bool), Finish, Mute(bool). Endpointing variants Manual and Provider. Keep manual VAD pre-roll and finalize only on local endpoint. Provider mode consumes continuous silence and owns boundaries. InterimTranscription replaces drafts, including clearing resumed speculation. Only nonempty committed user turns become final Transcription, once per session and turn index. Never replay uncertain speech after disconnect.
TtsCommand variants Text(String), Flush, Finish. Emit TtsAudio as PCM arrives. Preserve odd bytes within a session only. Aggregation defaults to phrase boundaries with time and size limits. Feed only LlmText within responses and explicit TtsSpeak. Preserve context once. Send stop only on normal completion.

## Cancellation
Tag response work at origin. An out-of-band per-call generation change cancels model setup, stream reads, bounded pushes and synthesis before waiting for queued control frames. Reject stale output before resampling and sending. Preserve tool effects and suppress obsolete continuations. Never let delayed interruption drain fresh work. Transport owners must provide generation-aware clear and check at final send. SIP files and already transmitted audio are outside scope.

## Evidence
Reviewed FlowCat 9eb2999 and Pipecat 79d4974f20d433e450063cc600987af67b2082d0 (fish/tts.py and tts_service.py), 2026-12-23. Fish v1 [ASR](https://docs.fish.audio/api-reference/endpoint/websocket/asr-realtime), [TTS](https://docs.fish.audio/api-reference/endpoint/websocket/tts-live), [limits](https://docs.fish.audio/developer-guide/models-pricing/pricing-and-rate-limits). Binary named MessagePack maps, explicit model and bearer headers. Use rmp-serde with serde_bytes to avoid maintaining a custom codec. Offline validation cannot establish actual provider latency or billing.
