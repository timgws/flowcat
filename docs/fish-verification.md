<!-- SPDX-License-Identifier: Apache-2.0 -->
# Fish streaming verification, 2026-12-23

Tested code at `84bc470d992176b7962052c00ffaede913a156aa` against the
`9eb2999` baseline. The final workspace run including doctests had **483
passed, 0 failed and 9 ignored**. It included the HTTP Fish, Deepgram,
Cartesia and OpenAI regression suites. Earlier runs saw intermittent failures
in the existing speech-to-speech relay and transcript tests, including on the
unmodified baseline. The final run used serial tests and two Tokio workers.
No paid tests ran. The local socket tests require loopback access.

## Reproduce

Run from the workspace root with dependencies cached. The commands cover
the selected features and default workspace members, without enabling every
optional hardware or platform integration.

```bash
set -eu
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
features=flowcat-services/stt-fish,flowcat-services/tts-fish-live,flowcat-services/tts-fish,flowcat-services/llm-openai
cargo fmt --all --check
cargo check --offline --locked --workspace --no-default-features
cargo test --offline --locked -p flowcat-services --no-default-features --lib
for feature in stt-fish tts-fish-live tts-fish; do
  cargo test --locked --offline -p flowcat-services --no-default-features --features "$feature" --lib
done
cargo clippy --offline --locked --workspace --all-targets --features "$features" -- -D warnings
TOKIO_WORKER_THREADS=2 RUST_TEST_THREADS=1 cargo test --locked --offline \
  --workspace --no-fail-fast --features "$features,flowcat-services/tts-cartesia,flowcat-services/stt-deepgram"
```

Formatting, workspace check and Clippy passed. Service library tests passed
with no features (4) and with each feature alone (15 STT, 12 Live TTS,
21 HTTP TTS). The normal dependency tree for flowcat-services with default
features disabled excluded both rmp-serde and serde_bytes.

## Independent review and regression evidence

* Provider review found recoverable recognition errors could close the call
  and keepalives could prolong completion. Tests now check continued recognition
  and a fixed synthesis deadline, plus stalled writes and split samples.
* Pipeline review found an idle transport read could block playback. The duplex
  fixture exercises interruption of stalled speech, fresh playback and hangup.
  The transport must support cancellation of a pending receive.
* Review of overlapping turns exposed stale tool continuations and recognition
  attributed to the wrong generation. Regression tests reproduced both races
  before the fixes. Both call builders now share playback filtering.
* The [two-call fixture](../flowcat-services/tests/fish_streaming.rs) holds
  back model completion until PCM arrives and checks call isolation.

The [benchmarks](fish-benchmarks.md) measure in-memory worker overhead.
Live compatibility, provider latency, billing and native SIP queue cancellation
remain unverified. See [integration guidance](fish-audio.md) for opt-in smoke
tests, application responsibilities and the RTP transport contract.
