# Uzda

**Run agent harnesses, compare their behavior, and build benchmarks from their traces.**

This Rust workspace uses YAML for harnesses, task sets, and traces. Each tool has its own command-line entry point.

| Tool | Role |
| --- | --- |
| `uzda` | Runs a harness against a streaming OpenAI-compatible endpoint and records a YAML trace. |
| `ryskati` | Evaluates harness variants on task sets and ranks candidates through configured tournament rounds. |
| `zhereb` | Builds artifacts from traces and other inputs with a content-addressed cache. |
| `manezh` | Provides a browser interface for observing Uzda sessions. |

## Quick start

Build with Rust supporting edition 2024. The live examples use a provider at `http://localhost:9931/v1` with model `default`.

```sh
cargo build --workspace --locked

target/debug/uzda run examples/chat/harness.yaml --query 'What is the capital of Latvia?'
target/debug/ryskati validate examples/intelligent-search/arena.yaml
target/debug/ryskati run examples/intelligent-search/arena.yaml
```

The [chat example](examples/chat/harness.yaml) makes a single request. The [Intelligent Search example](examples/intelligent-search/README.md) compares two harnesses across 12 candidates. Each tournament round evaluates its entire pool before applying `gates` and ranking the survivors. The next round evaluates only those survivors. Redirect `ryskati run` to capture the numbered `candidates` legend and the round tables under `stages` as YAML. The example also builds a YAML benchmark from the resulting traces.

### Terminal pipelines

```sh
printf 'Hello\n' | target/debug/uzda run examples/chat/harness.yaml | cat
target/debug/uzda run examples/chat/harness.yaml --quiet < query.txt > answer.txt
target/debug/uzda validate examples/chat/harness.yaml
```

`run` connects directly to the configured model endpoint; it does not start a
server. By default it appends reply text to stdout as each model fragment
arrives, even when piped. Text from a turn that later calls a tool or fails is
already in the pipe; check the exit status if you require a complete reply.
Planning, reasoning, and live tool output are not part of this text stream.
`--quiet` hides tool output and `--verbose` adds session details to stderr.
Use `--json` for one run summary written at completion instead of streamed text.

### Interactive chat

```sh
cargo run --quiet --bin uzda -- chat examples/chat/harness.yaml
```

`chat` requires an ANSI-compatible Unix terminal and `stty`. Alt+Enter
inserts a newline. Enter sends the draft when idle or queues it while a turn
is active. With an empty draft, a second Enter moves that message to the
front of the queue and requests cancellation of the active turn. Editing the
draft ends the sequence.
Queued messages appear below the reply and above the input prompt in delivery
order; prioritized messages are bold with styling enabled. Long or multiline
messages are previewed on one line and sent in full.
On a terminal, the `- model:` label appears
immediately and the reply streams as white text with Markdown styling,
without YAML scalar markers. Saved traces and redirected YAML preserve the
exact text. The terminal wraps both draft and reply. The `- user:` prompt
stays below the reply, and you can edit the next draft while the model writes.
Left/Right moves the caret; Ctrl+Left/Right moves
by word. Hold Shift to select, including with Home/End. Up/Down recalls
previous input and restores your draft when you return to the newest entry.
Ctrl+A selects all, Alt+C copies the selection, Ctrl+X cuts it, and Ctrl+Y
pastes from the chat's internal clipboard. Copy and cut also send the selection
to the system clipboard via OSC 52 when the terminal and any multiplexer allow
it. Ctrl+U clears the draft. Terminal paste inserts text without submitting it.
Ctrl+G cancels the active turn without clearing the draft. Ctrl+C also cancels
an active turn, or exits when idle.

Use `chat --no-color` to disable color and Markdown styling, or
`chat --text` to start the reply on its own line at the left margin. If stdout is redirected
while stdin and stderr remain on a terminal, chat writes only committed,
uncolored trace records to stdout. Chat, the saved trace, and the YAML trace
view use the same record for each completed tool call, keyed by tool name:

```yaml
- tool:
    read:
      args: {"path":"notes.txt"}
      ok: true
      output: |
        First line
        Second line
```

Short output stays on one line. Multiline output uses a YAML literal block
when possible. Older trace formats remain readable. The bold `- model:` label
indicates a pending reply without a separate waiting line. Tool wait and model
connection failure notices are terminal-only: they do not enter the saved trace,
model context, or redirected YAML. Routine session events are hidden.
Pass `-v` to also see reasoning and stage records. Turns share one trace and
use the manifest's history policy. `/new` starts over without deleting the old
trace, `/trace` shows its ID, and `/help` lists commands. Submit
`!include "notes with spaces.md"` to send a local UTF-8 file as one user
message. The path is relative to the manifest directory, and the trace
stores the text, not the directive. Chat treats even `.yaml` files as text.

Use `!dump PATH` to save the exact JSON bytes of the most recently prepared
model request, including during generation. The path is relative to the
working directory and must not exist. At the idle prompt, `!dump` without a
path prints the request to stderr. Neither form sends a message or changes the
trace. Use the saved YAML or `GET /trace/{id}` to inspect trace records.
Markdown styling in chat preserves the literal source markers.
`--no-color` or `NO_COLOR=1` disables colors.

Use `run` for a single request, including piped input. Use `run -` to read
stdin explicitly. `run` does not start a chat.

### CLI benchmarks

```sh
cargo build --release
cargo test --release benchmark_ -- --ignored --nocapture --test-threads=1
```

The pipeline benchmark uses a loopback SSE fixture, a temporary `HOME`, and the
release binary. It checks stdout and stderr while timing a short answer, 2048
SSE events, and a fixed tool call in default, quiet, and verbose modes. It reports p50 and
p95 for 30 samples after five warm-ups. It measures the full subprocess run,
including trace writes, not the latency of a real model or rendering to a TTY.
Set `UZDA_BENCH_BIN` to override the binary path and `UZDA_BENCH_BEFORE` to
compare against a saved release binary in the same run.

### Real-provider E2E

The ignored real-provider test runs the release binary as a subprocess against
the provider configured by `examples/chat/harness.yaml`. It uses a temporary `HOME`
and verifies the final answer plus the persisted `user`, `call`, successful
`result`, and `model` trace records. It is intentionally opt-in because it
requires a reachable provider and may consume model resources:

```sh
cargo build --release
UZDA_E2E=1 UZDA_E2E_BIN="$PWD/target/release/uzda" \
  cargo test --release real_provider_tool_trace -- --ignored --nocapture
```

This is distinct from the loopback benchmark: it does not use a mock SSE
server. A successful process exit alone is not sufficient; the test inspects
the trace to prove that the configured command was actually called.

## A harness in YAML

```yaml
url: http://localhost:9931/v1

models:
  - name: default
    id: default
    params: {reasoning: false}

prompts:
  base: !file prompts/base.md

messages:
  demo:
    - user: What is this project?
    - model: It is a small terminal harness.

cmds:
  - name: read
    run: cat
    desc: Read a file.

stages:
  investigate:
    desc: Gather information.
    prompt: [base]
    calls: [read]
    history: {use: demo, mode: overlay}
    next: [review]
  review:
    desc: Review and answer.
    prompt: [base]

budget:
  turns: 30
  time: 120
```

Use lists of named records for `prompts`, `messages`, `cmds`, `skills`,
`models`, and `stages`; the first declared stage is the entry point. The
provider URL is top-level, while `models.<profile>.id` is the provider model
identifier. Each model profile can carry generation `params`, and a stage can
select a profile and override those parameters.

Use `!file` for manifest data stored in another file. Paths are relative to
the manifest directory, including when a reference comes from an included
fragment. Quote paths containing spaces. Absolute paths, `..`, directories,
and symlinks leading outside the manifest directory are rejected.

| Field | Example | Loaded as |
| --- | --- | --- |
| `prompts.<name>` | `base: !file "prompts/base prompt.md"` | UTF-8 text, even with a `.yaml` extension |
| `messages.<name>` | `demo: !file history/demo.yaml` | YAML trace records |
| `stages.<name>.history.use` | `use: !file history/demo.yaml` | YAML trace records |
| `models[].params` | `params: !file settings/generation.yaml` | YAML generation parameters |
| `cmds[].schema` | `schema: !file schemas/read.yaml` | Standard JSON Schema YAML |
| `skills.<name>.instr` | `instr: !file skills/review.md` | UTF-8 text read when the skill is called |

References are resolved at runtime; Uzda never substitutes file contents back
into the manifest on disk. Reload the harness to pick up changes to prompts,
history, parameters, or schemas. `run: cat` is a command, not a file reference.

Unlike `!file`, `!include` inserts a YAML node from `.yaml`/`.yml` files and
raw UTF-8 text from other files while parsing trusted configuration. Its paths
are relative to the containing file and stay under the root document's
directory. Cycles and oversized imports are rejected. Reading a saved session
trace never resolves tags.

A `messages` entry can also be an inline trace sequence. Merely declaring a
source does not send it to the model. Select it with a stage's `history.use`.
`overlay` (default) puts the source before live history; `replace` sends only the source, excluding the current
user message. `turns` budget the selected records and `percent` the character
budget. The history shortcuts are `full`, `brief` (last 10 records), and
`none` (from the last user record onward).

If `stages` is omitted, Uzda creates a default stage containing the configured prompts, tools, and skills. Transitions listed in `next` are offered as `transfer_to_<stage>` tool calls; a model can still choose not to call them.

| Section | Purpose |
| --- | --- |
| `url` / `models` | Provider base URL plus named model profiles. Profiles contain provider `id` and optional generation `params`, including `reasoning`. Requests default to `temperature: 0.0`; `top_p`, `seed`, and `max_tokens` are only sent if set. `reasoning` maps to the provider-specific `enable_thinking` field. |
| `prompts` | Named instruction files; `pin` is the supported policy. |
| `cmds` | `run` with `{parameter}` placeholders, optional `desc`, `timeout` (30 seconds by default), standard JSON `schema`, `shell` (default false), and Unix `uid`/`gid` overrides. |
| `skills` | Required `instr` path and optional `desc`; exposed as tool calls in selected stages. |
| `stages` | Required `desc`; optional `prompt`, `calls`, `skills`, `model`, `params`, `next`, `history`, and `finish` (default true). |
| `messages` / `history` | Named history files and stage history selection. |
| `budget` | Maximum model turns (default 30) and optional session time in seconds (unset by default). |

Command schemas are separate standard JSON Schema YAML files. Execution templates belong to `cmds[].run`; `{parameter}` placeholders are replaced after model arguments are validated. Without a schema, a command accepts one terminal-like argument string. `shell: true` enables shell interpretation and cannot be combined with a schema.

A successful skill call records the activation, not the instruction text.
When the runtime or HTTP dump builds a planning request, it reads the current
instruction from the manifest's file reference and disables tool calls for that
request. A trace ending after activation can resume planning; nonblank model
text (including an interrupted response) or a recorded refusal ends the pending
activation. Reproducing an earlier request requires the same instruction file
contents as when the request was sent.

## HTTP API

`POST /run` and `POST /run/{id}` return server-sent events. `session_start` contains the trace ID. `delta` appends model text; `call` and `result` track tools; `user` reports messages accepted into the trace from `/say`; `error` reports failures; and `done` carries the final reason. The SSE event ID is the replay cursor, not a duplicate payload field. Idle connections send an SSE comment every five seconds; this signals that the connection is open, not that a tool has produced output. Use `curl -N` to observe the stream without client-side output buffering.

| Endpoint | Description |
| --- | --- |
| `POST /run` | Start a session with JSON `query`; optional `harness` and `hitch`. |
| `POST /run/{id}` | Resume a trace with a new `query`. |
| `POST /say` | Queue input for an active session: `trace_id`, `text`, optional `from`. |
| `POST /stop/{id}` | Request a session stop. |
| `GET /events/{id}?since=<seq>` | Follow events for an active session. |
| `GET /trace/{id}?tail=<n>` | Read a trace, optionally limited to its last entries. |
| `GET /dump/{id}?at=<n>` | Reconstruct a request and history metadata from the first `n` decoded entries (default: all). Supply `harness` if the run used a different manifest. This is a projection, not a capture of the last request. `meta.planning_skill` names the active skill, if any. |
| `GET /traces` | List recent traces. |
| `GET /sessions` | List active sessions. |
| `GET /health` | Check server availability. |
The runtime API intentionally does not serve a bundled dashboard.

Event replay is bounded and available only while the session is active. A message accepted by `/say` may not be processed before the session ends. Alternative harness paths must be inside the default manifest directory.

## Configuration

Set `params.reasoning: false` in a model profile or stage override to request that the model skip its thinking phase.
Uzda sends `enable_thinking` to the Chat Completions endpoint only when this
setting is present. `true` requests thinking; omitting the setting leaves the
provider default unchanged. This control is verified for mistral.rs 0.9.4 with
the local model template; other providers or templates may ignore or reject it.

| Environment variable | Purpose |
| --- | --- |
| `UZDA_ADDR` | Listen address; default `127.0.0.1:8080`. |
| `UZDA_API_KEY` | Bearer token sent to the model endpoint. |
| `UZDA_TOKEN` | Require a bearer token for API requests. |
| `UZDA_CORS_ORIGIN` | Additional allowed web origin or `*`. |
| `UZDA_STATE_DIR` | Explicit state root for Uzda, Ryskati, and Zhereb. |
| `HOME` | Supplies the existing `~/.uzda` fallback. |

The HTTP host guard accepts localhost names and loopback addresses. Local origins are allowed by default. The separate observer does not provide a field for `UZDA_TOKEN`; use an authenticated client or an appropriate proxy when a token is configured.

## Traces and observability

The state root is `UZDA_STATE_DIR` when set, an existing `~/.uzda` otherwise, or `.uzda` in the current directory. Uzda appends ordinary YAML records in `traces/<id>.yaml` under that root. Committed text records use inline or literal YAML scalars. A live model response grows in one `|2+` scalar, without a format-marker comment. Uzda's reader decodes escaped control characters and removes the separator before the next record. A generic YAML reader can parse the records but sees those escapes literally. Opening a trace never invents results for unmatched calls. Successful transfer tool results determine the stage without adding lifecycle noise to the trace. Runtime lifecycle events are logged to the server terminal; SSE provides only useful live events. Traces are not encrypted or automatically redacted: they and the model endpoint may receive sensitive inputs and tool output.

## Limitations and security

- **Tools are not sandboxed.** Commands run with the runtime process's permissions; `shell: true` permits arbitrary shell commands. Use least privilege and external isolation where appropriate.
- Model output, tool results, and documents can be wrong or contain adversarial instructions. Prompts are not an authorization boundary.
- Stop requests and session deadlines do not guarantee immediate termination of subprocesses or their descendants.
- Tool output and trace sizes are bounded; output may be truncated. Resume and event replay have limitations, including no coordination across server processes.
- The document examples handle text files. Office extraction, OCR, and writing office formats require additional tools and are not built in.
- The runtime does not bundle dashboard assets. Keep observation concerns in `manezh`.
- Model providers differ. Uzda expects streaming Chat Completions responses with a `[DONE]` marker; compatibility is not universal.

## Development

```sh
cargo fmt --all -- --check
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo build --workspace --locked
python3 -B crates/ryskati/tests/pipeline_e2e.py
```

## License

[MIT](LICENSE)
