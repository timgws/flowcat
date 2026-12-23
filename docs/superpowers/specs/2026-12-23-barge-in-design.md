<!-- SPDX-License-Identifier: Apache-2.0 -->
# Natural barge-in and playback cancellation

Option A approved 2026-12-23. [Baseline discovery and references](../../barge-in-discovery.md) · [Execution plan](../plans/2026-12-23-barge-in.md)

A caller can redirect an assistant during reasoning, synthesis or deep playback without losing the opening words or hearing discarded speech resume. Keep the call, recognition, keypad operations and authorised actions alive independently. No application dependencies or provider-specific policy in core.

## Decisions

1. **Extend the existing processor chain.** Carry immutable response identity across waits and queues using envelope metadata. One call owns the speech generation watch. A generation is a cancellation domain. Within it, distinct ordered utterance IDs distinguish normal completions, tools and progress. Call shutdown dominates speech protection. A separate response worker would duplicate lifecycle and tool routing. A transport-only fix would still admit late synthesis.
2. **One cancellation decision per captured generation.** Gate local VAD, provider events, transcript confirmation and application triggers through the same policy. On acceptance, advance the watch conditionally. Both directions of the interruption signal refer to the old generation. Cancel speculative work independently of delayed processor hooks. Never infer the origin of late output from the current generation.
3. **Optional independent playback capability.** A cloneable handle bypasses the transport I/O mutex. Bound the native audio queue including in-flight samples to 200 ms by default. Split larger inputs and wake blocked producers on cancellation. Pure legacy sends retain best-effort origin attribution. Other transports keep their existing clear behavior unless they opt into stronger semantics.
4. **One RTP sender per dialog.** Keep PCMA and PCMU at the advertised 8 kHz, 160 samples per 20 ms packet. Preserve startup silence, wrapping sequence and media time, SSRC, idle clock advancement and appropriate talkspurt markers. Speech cancellation leaves active and queued telephone events intact. Recheck validity before every nonblocking send attempt. The sender can process speech cancellation during keypad pacing and readiness waits.
5. **Evidence-based history and recording.** Record received caller audio once before gating, and transmitted speech at local submission when capture is enabled. Keep timing gaps and exclude telephone events. Preserve completed tool IDs and results independently. Commit aligned completed text segments or completed whole utterances with transmission evidence. Otherwise mark interruption conservatively, without guessing words. Use low-cardinality metrics and bounded, redacted progress events.
6. **Detection and protection.** Keep existing defaults compatible. Offer a telephony preset targeting 100 ms onset, 200 ms stop, 0.7 confidence, 0.6 normalized volume and 300 ms preroll. Support immediate, sustained, confirmed, protected and application decisions per call with per-utterance overrides. Allow optional echo filtering and multilingual classifiers. Energy alone cannot distinguish backchannels or echo. Protected speech has bounded deferral and a finite deadline, with immediate hangup. Preserve continuous recognizer input. Batch recognition gets preroll and one endpoint flush.

## Cancellation boundary

A request captures the target generation. Confirmation authorizes invalidation. The generation change rejects new stale work and wakes providers and senders. The transport drops queued speech, partial PCM and any pending retry through the target. The last successful obsolete UDP submission may precede the request or race invalidation. Acknowledgement follows settlement of any such attempt and establishes that no more obsolete audio can be submitted. A failed or closed sender reports failure. Successful completion requires a normal end marker and submission of all valid samples, excluding padding. Cancelled speech never completes normally.

Neither local submission nor completion establishes remote playout. Kernel, network, PBX, carrier and endpoint jitter buffers cannot be recalled. Realtime providers without response IDs or unambiguous turn boundaries need a documented weaker guarantee or session reset. Hiding an uncertain boundary by retagging late frames is unsafe.

## Evidence required

Use reproducible simulated providers, delayed socket readiness, decoded loopback packets, native SIP peers and independent review. Target p95 invalidation within 10 ms, acknowledgement within 50 ms and onset to last obsolete local packet below 250 ms. Zero obsolete submissions after acknowledgement is a correctness invariant at every load. Report live interop and audible latency separately.

## Proposed implementation defaults after builder review

- Do not combine protected and interruptible speech under one cancellation boundary. Serialize protected utterances in their own generation. Apply protection only when admitted, through finish or a finite configured deadline. A queued protected prompt has no immunity before admission. On timeout report incomplete playback to the application and end protection. Never report a required disclosure as complete without evidence.
- Keep one bounded pending caller turn during protection, with interim replacements and a committed final, no speculative tools or second playback. Report overflow explicitly to the embedding application and suppress ambiguous execution. Re-evaluate sustained speech when protection ends. A declined backchannel does not trigger a new model run. A deferred substantive final becomes eligible once, after protection.
- Time request at the first interruption proposal, confirmation at policy acceptance. For the immediate profile these coincide at confirmed VAD onset. Report full request and confirmation intervals separately for delayed policies. Evaluate 10 ms and 50 ms p95 targets from the immediate request, and the 250 ms target from actual speech onset including detection. Report delayed-policy measurements separately. The zero-post-ack invariant applies to every mode.
