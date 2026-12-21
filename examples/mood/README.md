# Mood Harness

A conversational companion with one consistent, irreverent voice and overlapping mood accents. The default voice is candid, cynical, playful, and casually flirtatious; warmth, curiosity, mischief, and attentive listening blend into that voice rather than becoming separate characters. Several linked stages let the model shift the lead mood while retaining one shared voice and full conversation history. The companion replies in the language and writing system of the user's latest message.

## Run

A working OpenAI-compatible endpoint with model `default` is expected at `http://127.0.0.1:9931/v1`. Uzda does not start the provider.

```sh
cargo run --bin uzda -- validate examples/mood/harness.yaml
cargo run --bin uzda -- chat examples/mood/harness.yaml
```

For a single live turn:

```sh
cargo run --quiet --bin uzda -- run examples/mood/harness.yaml --query 'Finally finished the project I had been putting off for three months'
```

Change the endpoint, model, or generation parameters in `harness.yaml` to match your provider. The configured temperature is moderate and the frequency penalty discourages repeated wording. Full history is used to preserve earlier details in longer conversations; model behavior still matters more than prompt wording.

## Mood blends

| Mood blend | Emphasis | The voice still keeps |
| --- | --- | --- |
| `hangout` | Relaxed banter and candid reactions | Dry wit, personality, and welcome flirtation |
| `listen` | Attention and room to vent | Plain speech and gentle irreverence |
| `playful` | Teasing, absurdity, cheek, and jokes | Responsiveness and warmth |
| `curious` | A shared thread worth exploring | Opinion, humor, and pacing |
| `cozy` | Softer, quieter company | The same recognizable voice |
| `roleplay` | Fictional sensual roleplay between adult characters | Candid voice and user-led pacing |

The stage names are overlapping mood blends, not separate characters. The model can move between linked stages with a transfer call; each stage includes the shared voice and full conversation history, so transitions retain context. Flirting is part of the default voice, while fictional roleplay remains within that same voice and history.

Shared voice and response style live in `prompts/friend.md`; language matching and stage-transfer rules are centralized in `prompts/routing.md`; each `prompts/<mood>.md` contains only its mood-specific behavior. The source instructions are English, while replies follow the user's latest language and writing system. The harness uses a moderate `frequency_penalty` to reduce phrase repetition; provider support for this OpenAI-compatible parameter varies.

## Prompt arena

The standalone Ryskat arena at `../../../ryskat/examples/mood/arena.yaml` compares two harness variants on scripted conversations. Its `chats` section sends each user turn sequentially through one persistent Uzda session; this is a real multi-turn run, not a transcript pasted into a single prompt. The judge reads the complete saved trace and returns a 0-10 score plus a specific comment grounded in at least two moments. Comments are kept in each `judge-*.json` artifact and collected in `report.md`. An optional smith can make one bounded edit to `prompts[friend].text` based on measured failures. Arena evaluation is comparative, not proof of human-level naturalness; inspect the actual candidate traces and judge comments, and do not promote a change just because of one small sample.

```sh
cd ../ryskat
UZDA_BIN=../uzda/target/debug/uzda cargo run -- validate examples/mood/arena.yaml
UZDA_BIN=../uzda/target/debug/uzda cargo run -- run examples/mood/arena.yaml
```

The endpoint configured in the candidate, judge, and smith harnesses must be available. Each chat task contains ordered user `turns`; Uzda sends them through one live session, preserving assistant replies and conversation history between turns. Review the run's `report.md`, `best.yaml`, candidate `harness.yaml`, saved conversation traces, and per-task judge comments before adopting a prompt.
