<!-- SPDX-License-Identifier: Apache-2.0 -->
# Stream a spoken turn with Fish Audio

The [cascade example](../flowcat-services/examples/fish_cascade.rs) sends a synthetic
utterance to Fish realtime ASR, passes the committed transcript to OpenAI streaming
Chat Completions, then feeds text into Fish Live TTS as the reply arrives. A sink
observer writes each PCM frame to stdout. Running the example sends data to both
providers and may incur charges. Offline fixtures exercise the protocols. They
cannot establish provider availability, speech quality or latency.

## Run one turn

Enable `stt-fish`, `llm-openai` and `tts-fish-live` on `flowcat-services`.
Check the example without credentials or network access after caching dependencies.

```sh
cargo check --offline -p flowcat-services --example fish_cascade \
  --features stt-fish,llm-openai,tts-fish-live
```

For a live run, supply `FISH_API_KEY`, `FISH_VOICE_ID` (an authorized reference),
`OPENAI_API_KEY` and `OPENAI_MODEL` (a Chat Completions model) in the example
process environment. Keep secrets out of shell history. The library takes keys
as arguments, so applications can resolve separate credentials for each call.

Generate a short test question locally using eSpeak NG and FFmpeg. With
`pipefail` enabled in Bash, a failed provider request also fails the pipeline.

```bash
set -o pipefail
espeak-ng -w question.wav 'What colour is the sky on a clear day?'
ffmpeg -v error -i question.wav -f s16le -ac 1 -ar 16000 - > question.pcm
cargo run --quiet -p flowcat-services --example fish_cascade \
  --features stt-fish,llm-openai,tts-fish-live < question.pcm |
  ffplay -loglevel error -nodisp -autoexit -f s16le -ar 24000 -ch_layout mono -i -
```

To save the reply, replace the pipe and player with `> reply.pcm`. Both streams
are headerless mono signed 16-bit little-endian PCM. The example reads up to 30
seconds of 16 kHz speech before connecting, feeds 20 ms chunks and sends one
`UserStoppedSpeaking` after STT receives the final chunk. It waits for
`TtsStopped` before ending the task. The 24 kHz output may be partial on failure.
The 90-second timeout also covers silence that produces no spoken response.
This file demo has no microphone, local VAD or interruptible playback.

## Configure services

Use concrete builders when the application selects the providers. Pass these
services to `build_cascaded_pipeline` or `build_cascaded_task_with_observers`.

```rust
use flowcat_core::service::Endpointing;
use flowcat_services::{stt::FishStt, llm::OpenAiLlmBuilder, tts::FishLiveTts};

let stt = FishStt::new(&fish_key).endpointing(Endpointing::Manual);
let llm = OpenAiLlmBuilder::new(&openai_key).model(&chat_model).build();
let tts = FishLiveTts::new(&fish_key, &voice_id).with_sample_rate(24_000);
```

For configuration-driven selection, the factory returns boxed services with the
same streaming capabilities. The TTS spec uses its top-level model field for the
**voice reference**. Set the synthesis model through the `model` option.

```rust
use flowcat_services::{factory, ProviderSpec};

let input = ProviderSpec::new("fish").with_key(&fish_key)
    .with_model("transcribe-stream-2").with_option("turn_detection", "manual");
let chat = ProviderSpec::new("openai").with_key(&openai_key).with_model(&chat_model);
let output = ProviderSpec::new("fish-live").with_key(&fish_key)
    .with_model(&voice_id).with_option("model", "s3-pro")
    .with_option("aggregation", "phrase");
let (stt, llm, tts) = factory::cascaded(&input, &chat, &output)?;
```

* **Recognition** uses `transcribe-stream-2` by default and also accepts
  `transcribe-stream-1`. For `turn_detection=auto` (default) or `vad`, supply
  continuous audio including silence and let Fish determine boundaries. For
  `manual`, preserve local pre-roll and issue one stop per utterance. Options
  include `language`, `drafts`, `eager` (auto only) and `silence_timeout_ms`.
  Drafts and eager predictions can change. Only committed user turns trigger chat.
* **Input rate** comes from `StartParams.audio_in_sample_rate` in a pipeline.
  The recognizer's `sample_rate` setting applies when opening directly without
  startup. Send matching mono frames of at most one second each. Supported Hz
  are 8000, 12000, 16000 (default), 22050, 24000, 32000, 44100 and 48000.
* **Live synthesis** defaults to `s3-pro`. Choose `sample_rate` in Hz from
  8000, 16000, 24000 (default), 32000 or 44100. Options include `latency`
  (low, balanced or normal), `chunk_length` (100–300 characters), `speed`
  (0.5–2) and `volume` (−20 to 20 dB). The existing TTS name `fish` selects
  the separate HTTP client under `tts-fish`.
* **Text aggregation** selects `token`, `phrase` (default) or `sentence`.
  `max_chars` (160) and `max_delay_ms` (200) bound buffering even without
  punctuation. These limits apply before sending text to Fish. Provider
  chunking and network delay still affect time to first audio.

## Implement another streaming provider

Keep provider-specific codecs and network dependencies in a feature-gated
service. Use the [session API](../flowcat-core/src/service/streaming.rs) from
`flowcat_core::service`. Existing batch implementations can keep the default
capability methods. The Fish streaming clients require `open_stream` and return
errors from the batch methods.

1. Advertise `SttService::streaming_mode` or `TtsService::aggregation`. Validate
   configuration in `open_stream` and return `Session::spawn(capacity, worker)`.
   The worker owns connection setup, reads and writes. Bound queue lengths,
   message bytes and I/O waits. Keep all child futures owned by the worker.
2. For one recognizer per call, consume ordered `SttCommand` values including
   mute and agent-speaking state. Honor `Finalize` in manual mode. Emit
   replaceable `InterimTranscription` frames and one final `Transcription`
   per committed user turn. Avoid replaying uncertain audio after a disconnect.
3. For one synthesizer per reply, accept `TtsCommand::Text`, `Flush` and
   `Finish`. Forward decoded `TtsAudio` immediately. Carry a split PCM sample
   only within its session. The adapter handles output framing and the
   assistant aggregator records the completed answer once.
4. Drain `events` concurrently with sending `commands`. For graceful shutdown,
   send `Finish`, drain remaining events, then call `join` to observe errors.
   On interruption cancel the obsolete synthesis session and discard queued
   stale output at the playback boundary. Already transmitted samples cannot
   be recalled.
5. Test wire bytes, split packets, provider errors, cancellation under queue
   pressure and turn ordering with offline fixtures. Keep live tests ignored
   and explicitly credentialed.

Protocol references are [Fish realtime ASR](https://docs.fish.audio/api-reference/endpoint/websocket/asr-realtime)
and [Fish Live TTS](https://docs.fish.audio/api-reference/endpoint/websocket/tts-live).

## Interruption and transport integration

Use the duplex builder for calls. With streaming synthesis and automatic
recognition the recognizer emits turn edges. In manual mode the supplied VAD
provides the edges. Use the actual carrier rate when constructing the analyzer.
The call owns the recognition socket. Every assistant reply owns a new synthesis
socket. A normal finish sends `stop`, which drains buffered text. Cancellation
drops the old session, including its partial PCM sample, without waiting on a
WebSocket write. Provider processing or billing after disconnect is unknown.

For delayed events capture the generation **at detection time** on the call's
own handle. A stale or duplicate event cannot advance the generation twice.

```rust
let interrupt = call.task.speech_interrupt().expect("streaming TTS");
let interrupted = interrupt.generation();
// Later, even if a different callback already cancelled this response.
let accepted = interrupt.interrupt(interrupted);
```

An untagged `Frame::Interruption` queued at the head means interrupt the
current generation when processed. Use the handle for asynchronous callbacks.
In duplex streaming the generation change wakes readers and writers directly.
The legacy runtime's whole-queue drain would also discard newer data, so this
path filters tagged frames by generation. Generated text in history does not
establish what a caller heard. Tool effects can outlive cancelled speech.
Applications remain responsible for durable idempotency and authorization.

Streaming transports must allow a pending `recv` to be cancelled when the writer
needs the transport. A remote disconnect cancels streaming work. An explicit
application `End` instead requests a graceful drain. To provide a physical
playback guarantee, a queued transport must carry the response generation to
the writer, atomically discard queued and partially encoded old samples, and
check the generation again immediately before packet emission. A delayed clear
must apply only through its captured generation. The generic sink waits for
`send_clear` before admitting the next generation. Native SIP currently leaves
its RTP queue intact. Already transmitted packets cannot be withdrawn.

## Operational limits

ASR sends the explicit model header, validates the session acknowledgment,
sends keepalives while idle and bounds final drain time. The documented limits
include a 30-second idle timeout, 60-second turns and a three-hour session.
A reconnect would begin a new recognition session. On terminal failure the
application should end or restart the call explicitly. No uncertain speech is
replayed. An open ASR connection and active TTS can occupy two concurrent
requests. HTTP 429 errors surface the numeric Retry-After interval when present.
Usage metrics count submitted audio seconds and completed synthesis characters.
They cannot determine the provider invoice.

To run the optional billable smoke tests, explicitly set the Fish credentials
described above and run each command separately. The first submits silence,
the second a short synthetic sentence.

```sh
cargo test -p flowcat-services --features stt-fish --lib live_zero_pcm -- --ignored
cargo test -p flowcat-services --features tts-fish-live --lib fish_live_smoke -- --ignored
```
