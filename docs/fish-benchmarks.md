<!-- SPDX-License-Identifier: Apache-2.0 -->
# Fish streaming worker benchmark

This offline benchmark measures the Flowcat Fish recognition and synthesis workers
against scripted peers. It exercises bounded session queues, WebSocket framing,
MessagePack and PCM conversion. Both peers run in memory on the same Tokio
thread. No credentials, external sockets or models are involved.

## Reproduce

From the workspace root with dependencies cached, run the default smoke workload
(8 sessions × 250 turns), then time the built example with GNU time. The two
positional arguments select concurrent sessions and measured turns per session.

```sh
CARGO_PROFILE_DEV_DEBUG=0 cargo run --offline -p flowcat-services \
  --example fish_bench --features stt-fish,tts-fish-live
for n in 1 8 32; do
  /usr/bin/time -f 'user_s=%U system_s=%S peak_RSS_KiB=%M' \
    target/debug/examples/fish_bench "$n" 500
done
```

Each session keeps one manual ASR socket open. On each turn a barrier releases
all sessions together. Each sends 20 ms of 16 kHz mono PCM, receives a draft,
requests finalization and receives a committed transcript. It then opens two
synthesis sockets in sequence. Both receive one text chunk and a flush and
return 20 ms of 24 kHz mono PCM before stop. One response finishes normally,
the other is interrupted while waiting for more text. The peer responds
immediately without audio pacing. Each session discards one warmup turn from
latency statistics. The example checks wire events, transcripts, PCM size and
sample rate, completed worker status and cancellation.

## Example results

Single run on a shared Linux host with one available CPU, Rust 1.100.1, dev
profile without debug symbols. Each cell gives nearest-rank **p50 / p95 / p99 in
microseconds** across all measured turns, rounded to whole microseconds.

| Interval | 1 session | 8 sessions | 32 sessions |
|---|---:|---:|---:|
| Audio enqueue to interim transcript | 81 / 175 / 5168 | 541 / 2583 / 5928 | 3857 / 12067 / 19472 |
| Finalize enqueue to final transcript | 46 / 116 / 4236 | 479 / 1026 / 2881 | 2064 / 9276 / 13638 |
| TTS worker first text to first audio bytes | 49 / 104 / 3949 | 600 / 1229 / 4637 | 2105 / 8748 / 12237 |
| First token to received PCM frame | 111 / 348 / 5188 | 1273 / 3949 / 5704 | 5990 / 14755 / 18308 |
| Cancel to joined synthesis worker | 11 / 19 / 46 | 60 / 101 / 252 | 251 / 1679 / 4430 |

The first audio measurement uses the completed worker's TTFB metric. The token
timer starts just before opening the worker on an existing WebSocket and ends
when the caller receives its first decoded frame. It assumes one immediately
available token and bypasses pipeline text aggregation. Cancellation measures
local worker shutdown after one frame, excluding playback buffers.

| Sessions | Turns measured | Workload wall s | User CPU s | System CPU s | Peak RSS KiB |
|---:|---:|---:|---:|---:|---:|
| 1 | 500 | 0.524 | 0.23 | 0.01 | 5148 |
| 8 | 4000 | 2.357 | 1.53 | 0.34 | 9624 |
| 32 | 16000 | 13.917 | 6.77 | 0.13 | 23896 |

Wall time includes setup, warmup and teardown through the last worker join.
Process CPU and peak RSS also include the scripted peers, saved samples and
percentile calculation. Host contention can dominate the tails. Repeat on an
idle machine with identical settings for regression comparisons. These numbers
cannot predict Fish service latency, connection setup, network jitter, model
accuracy, end-to-end voice latency or production call capacity.
