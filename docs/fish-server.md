<!-- SPDX-License-Identifier: Apache-2.0 -->
# Talk to a Fish Audio agent in the browser

Save this as `fish.yaml` in the repository root. Replace `YOUR_VOICE_ID` with
a Fish voice reference you have permission to use. Choose an OpenAI Chat
Completions model available to your account.

```yaml
agent:
  graph_inline:
    nodes:
      - id: start
        type: startCall
        data: { prompt: "Greet the caller and answer questions briefly." }
      - id: done
        type: endCall
        data: { prompt: "Thanks for calling. Goodbye!" }
    edges:
      - id: e1
        source: start
        target: done
        label: "Wrap up"
        data: { condition: "The caller is finished" }
topology:
  mode: cascaded
  stt:
    provider: fish
    model: transcribe-stream-2
    options: { duplex: true, turn_detection: manual }
  llm: { provider: openai, model: gpt-4o }
  tts:
    provider: fish-live
    model: "YOUR_VOICE_ID"
    options: { model: s3-pro, aggregation: phrase }
transport: { kind: webrtc }
server: { bind: "127.0.0.1:6210" }
```

Set `FISH_API_KEY` and `OPENAI_API_KEY` in the server environment. For separate
synthesis credentials, Fish Live checks `FISH_LIVE_API_KEY` and
`FLOWCAT_FISH_LIVE_API_KEY` before falling back to `FISH_API_KEY`.

```sh
cargo run -p flowcat-server --features webrtc -- --config fish.yaml
```

Open [the local playground](http://127.0.0.1:6210/), allow microphone access
and start a call. Calls send audio and response text to Fish and conversation
text to OpenAI. Provider charges may apply.

## Choose turn detection

* Omitting `stt.options.duplex` keeps the half-duplex pipeline. Use
  `options: { turn_detection: auto }` for Fish-managed turns.
* Boolean `duplex: true` keeps recognition open during playback so the caller
  can interrupt. Local detection uses the volume of 20 ms PCM windows with
  Flowcat's default 200 ms start and stop debounce. Loud background noise or
  speaker echo can interrupt playback, and quiet speech can be missed.
  Use headphones or acoustic echo cancellation.
* With `turn_detection: manual`, local speech stops tell Fish when to finish
  each utterance. The server rejects this mode without duplex at call setup.
  With `auto` or `vad` and streaming synthesis, Fish owns both turn boundaries
  and interruption detection. In auto mode background sounds and short
  acknowledgements alone do not trigger an interruption.

See [Fish Audio streaming](fish-audio.md) for the remaining provider options.
The TTS provider `fish` selects the separate HTTP connector.
