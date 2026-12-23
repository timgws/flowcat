<!-- SPDX-License-Identifier: Apache-2.0 -->
# Barge-in discovery

Source inspection on 2026-12-23 against FlowCat 0.1.1 at
`9eb2999c3325859d0b9afd233b97f22774e577df`. Paths below are relative to
`flowcat-core/src` unless qualified. This describes existing behavior.
A possible race from source inspection is not a measured failure rate.

## Current duplex path

```mermaid
flowchart TD
  rx["SIP RX • jitter + 50 decoded chunks"] --> read["SharedTransport.recv • mutex"]
  read --> head["SourcePump → unbounded task head → processor queues"]
  head --> vad["VadProcessor • window PCM"]
  vad --> gate["SpeechGate • 300 ms ring → STT • provider buffers"]
  gate --> user["User context / greeting → LlmContext"]
  user --> llm["LlmProcessor • service lock + token stream"]
  llm --> brain["Tool bridge + brain • pending IDs and relay"]
  brain --> agg["Assistant aggregator • reply string"]
  agg --> hist["Transcript + rolling history"]
  agg --> tts["TtsSpeak → TtsProcessor • whole frame vector"]
  tts --> sink["Output • latch + persistent resampler"]
  sink --> rec["Recorder • pre-send bot PCM"]
  sink --> send["SharedTransport.send_audio • same mutex"]
  send --> tx["SIP • 64 chunks → pending Vec → paced G.711"]
  tx --> udp["UDP send_to → kernel → carrier / endpoint jitter"]
  send --> note["BotSpeakingNotifier • estimated duration"]
  note --> head
  vad -. "increment flag after start edges" .-> llm
  vad -. "Notify" .-> reactor["Reactor • arm latch"]
  reactor -.-> clear["SharedTransport.send_clear • mutex → SIP no-op"]
  vad -. "system Interruption both ways" .-> hooks["Per-hop drain + on_interruption"]
  hooks -. "sink hook" .-> clear
```

## Buffer ownership and cancellation gaps

| Boundary | Current behavior and consequence |
| --- | --- |
| Reception | `sip/transport.rs` RX uses the two-packet jitter buffer and awaits channel capacity. Release 0.1.1 decodes payloads without checking the speech PT. Telephone events must be demultiplexed before decoding on every release path. |
| Input and recognition | `pipeline/s2s.rs:351–425` pumps decoded audio without rate conversion. Duplex inherits the task rate (default 16 kHz) while SIP supplies 8 kHz. `audio/vad.rs:398–458` labels windows using task settings. A mismatch changes effective debounce and preroll. `pipeline/cascaded.rs:420–523` suppresses closed-gate audio, replays preroll, flushes via stop edge and clears the ring on interruption. Continuous recognition may require silence or explicit finalization. Half-duplex turn muting is separate. |
| Detection | Defaults are 0.7 confidence, 0.6 normalized loudness and 200 ms start/stop rounded to windows. The rising edge awaits two pushes before updating the counter and notifying. A blocked observer can delay it. The bot gate misses reasoning and synthesis before first playback. `audio/strategy.rs` provides always and minimum-word decisions outside the duplex wiring. Repeated interim hypotheses can inflate accumulated counts. Energy alone cannot distinguish echo or semantic acknowledgements. |
| Scheduling | `pipeline/task.rs:311–365`, `processor/runtime.rs:114–233` and `processor/frame.rs:448–517` prioritize unbounded System traffic between awaits. Input audio shares this queue. A blocked normal send, observer or processor can delay control. Interruption bypasses process_frame. Its drain can discard fresh transcription, PCM, output keypad commands or context. Kept results/settings can skip their intended consumer by being forwarded directly. End/Stop get special treatment. Call cancellation and the five-second grace join do not provide a response cancellation signal. |
| Reasoning | `service/adapters.rs:199–242` samples the counter after acquiring the lock, checks only after a token and can push a normal response end on cancellation. Waiting for creation, another token or downstream capacity can stall. A delayed old request can sample the new value. |
| Tools | `pipeline/cascaded.rs:1054–1148` maps pending IDs to calls and can restart the LLM on result or reprompt. `pipeline/s2s.rs:101–170,912–932` uses custom system frames and awaits work inline. Preserving the result and authorizing further speech are separate decisions. |
| Text and synthesis | `pipeline/cascaded.rs:797–850` commits the generated reply before synthesis and even commits partial text on interruption. `service/adapters.rs:310–352` awaits a whole vector, then pushes individual frames. Dropping a stream only releases resources it owns. Detached workers, remote processing, partial byte buffers and provider queues require a provider lifecycle contract. |
| Output and state | `pipeline/cascaded.rs:288–416,1243–1302,1689–1755` estimates speech via an enqueue-time watchdog. Both reactor and sink clear. A delayed unqualified clear can cut new speech. A latch check before an await cannot protect submission. `codec.rs:101–116,197–255` retains sub-256-sample input and filter history across chunks. Flushing on cancellation would emit the old tail. |
| Transport | `transport/media.rs:48–68` has no tagged send or acknowledgement. `pipeline/s2s.rs:374–382` holds the same mutex across recv, send and clear, including a silent receive. Carrier WS delegates to optional serializer clear. Raw WS and local clear do nothing. WebRTC clears a partial buffer. These expose different guarantees. |
| RTP | `sip/transport.rs:169–186,330–400` accepts variable-sized chunks into a bounded channel, then drains into an uncapped vector. Full frames, partial samples and a pending UDP write survive pipeline cancellation. Startup sends ten paced silence packets. Clear returns success without affecting the pump. Drop cancels the dialog and aborts both tasks. |
| Recording | Both output sinks capture before resampling and submission. Despite the gate comment, the standard STT adapter consumes InputAudio (service/adapters.rs:99–128), so the downstream duplex recorder can miss the entire caller leg. `audio/mod.rs` stores timestamped chunks for later mixing and supports explicit offsets. `pipeline/s2s.rs:1208–1255` taps provider transcriptions and finalizes artifacts. Neither text nor an enqueued sample proves transmission. |
| Realtime models | `pipeline/s2s.rs:561–605,1062–1118` reads audio and interruption from one provider stream. Blocked audio delivery can delay reading control. A provider boundary or response ID is needed to classify late events. An estimated drain cannot attest to endpoint playback. |

Existing tests exercise the latch, notifier, gate, aggregator, terminal handling,
jitter and paced loopback separately. None of those isolated checks proves the
absence of stale submissions across the full path.

## Protocol evidence

FlowCat advertises 20 ms in `sip/sdp.rs` and uses a fixed 160-sample 8 kHz
cadence for PCMA and PCMU. It does not implement arbitrary negotiated packet
durations. `sip/rtp.rs:127–147` increments sequence and timestamp at packet
construction, uses payload length for time and clears the marker. Suppressed
intervals therefore disappear from the media clock.

- [RFC 3550 §5.1](https://www.rfc-editor.org/rfc/rfc3550.html#section-5.1)
  defines sequence progression and the running sampling clock. UDP submission
  and remote presentation are separate events.
- [RFC 3551 §§4.1, 4.5.14](https://www.rfc-editor.org/rfc/rfc3551.html#section-4.1)
  describes marking the first talkspurt packet following discontinuous
  transmission and the G.711 audio profile.
- [RFC 4733 §§2.2, 2.5](https://www.rfc-editor.org/rfc/rfc4733.html#section-2.5)
  shares the sequence space and timestamp base with audio. Event reports use
  event start time and increasing duration, with separate terminal repetitions.
  Payload length cannot drive the event clock.

A successful local UDP send cannot be recalled. Kernel queues, network delay,
carrier processing, jitter buffering and endpoint playout all lie outside the
local cancellation boundary.

## Pipecat comparison

Inspected upstream main at [79d4974](https://github.com/pipecat-ai/pipecat/tree/79d4974f20d433e450063cc600987af67b2082d0/src/pipecat)
on 2026-12-23, after the 1.19.0 release. Paths below are under
`src/pipecat`.

- `transports/base_input.py:286–398` keeps an input queue independent of
  output when enabled and unpaused. `audio/vad/vad_analyzer.py` applies
  confidence, volume and window-count debounce. `turns/user_start/` offers
  VAD, transcription, minimum words and external signals.
  `processors/aggregators/llm_response_universal.py:1689–1750` can interrupt
  thinking as well as speaking, and distinguishes resumed speculation.
- `frames/frames.py:118,1613` and `processors/frame_processor.py:1048–1053,1161–1184`
  use a bidirectional system signal and selective process-task cancellation.
  Protected current work continues and protected queued work survives.
  In Rust, dropping a future requires cancellation-safe state and ownership
  of any children. Arbitrarily dropping an in-flight side effect is unsafe.
- `services/tts_service.py:1628–1691` resets aggregation and filters,
  preserves protected contexts and invokes provider cleanup. Word timing is
  reset when the playing context is interruptible. Providers
  lacking context IDs need serialization or a separate session per response.
- `transports/base_output.py:793–826,1024–1045` selectively drains queued
  frames and partial audio runs, retains the current writer, and avoids a
  stopped edge while protected audio remains queued or partial. Stopping resets the base
  resampler. `transports/sip/transport.py:260–270,749–760,862–907` flushes the
  call buffer, but an in-flight writer can sleep for high water or retry a
  remainder. The SIP comment assumes sender cancellation, whereas the base
  handler explicitly keeps the audio writer alive. SIP's separate call
  resampler (lines 725, 790 and 883) is not reset by flush_tx. A flush alone cannot
  establish that the last obsolete send has finished.
- `processors/aggregators/llm_response_universal.py:2513–2557` queues the
  interrupted turn boundary behind pending text and cancels obsolete context
  pushes. `services/llm_service.py:1333–1336` distinguishes functions marked
  for cancellation on interruption. Ordering improves context fidelity. Local packet progress still
  requires independent evidence, and neither proves what a caller heard.

## Baseline evidence

Rust and Cargo 1.100.1, with the following command run before product changes

```sh
CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test --locked --offline -p flowcat-core -j 2
```

The restricted run had 305 passes, 13 failures and two ignored unit tests.
Eleven failures involved sockets or unavailable bind ranges. The other two
were `bot_transcript_coalesces_into_one_final_and_signals_stopped` (empty
lines) and `context_relay_folds_llm_summary_into_a_later_rebase` (one rebase).
Each passed three isolated reruns. The same full command with loopback
permission passed 318 unit tests, with two unit tests and one doctest ignored.
The two intermittent failures remain unexplained. No acceptance benchmark or
live carrier verification is implied by these baseline results.
