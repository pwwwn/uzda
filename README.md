# uzda

Uzda is a pre-alpha agent runtime and harness router. It loads YAML harnesses, calls OpenAI-compatible model APIs, runs declared command and HTTP tools, and creates a trace for each new run. It does not train models or read model weight files. Trace recovery may truncate an interrupted attempt before retrying; traces are not strictly append-only.

The related projects are standalone repositories: [Ryskat](https://github.com/pwwwn/ryskat) runs evaluation arenas, [Zhereb](https://github.com/pwwwn/zhereb) builds artifacts from declared data sources, and [Manezh](https://github.com/pwwwn/manezh) is for observability. Sedlo is the chat interface prototype in the Manezh repository; it is not currently served by either binary. Build and run each program from its own repository; Uzda does not link their code.

## Build and quick start

Requires Rust with edition 2024 support. The example provider must already be running; Uzda does not launch a model server.

```sh
cargo build --locked
cargo run -- run examples/chat/harness.yaml --query 'What is the capital of Latvia?'
cargo run -- validate examples/chat/harness.yaml
```

The example uses `http://127.0.0.1:9931/v1` and model profile `default`. Change its profile URL and model ID to match your provider. `cargo run -- chat examples/chat/harness.yaml` opens an interactive terminal session.

## CLI

```text
uzda run [MANIFEST] [--query TEXT]
uzda chat [MANIFEST] [--query TEXT] [--resume TRACE_ID] [--text] [--no-color]
uzda validate [MANIFEST]
uzda serve [--mcp|--passthrough] MANIFEST|HARNESS_DIR
```

`run` reads stdin when `--query` is omitted with piped input; pass `-` to read stdin explicitly. It streams reply text to stdout. Text emitted before a later tool call or error is not rolled back, so check the process exit status if you need a complete answer. `--quiet` hides tool output, `--verbose` adds stage/call/result events, and `--json` writes a completion summary instead of streamed answer text. `--script` reads a JSON array of user turns and keeps one session alive. Bounded loop recovery is enabled by default for `run` and `chat`; use `--no-loop-recovery` to disable it.

`chat` requires a Unix terminal and `stty`. Enter sends a draft or queues it while a turn is active; Alt+Enter inserts a newline. Ctrl+G cancels the active turn, Ctrl+C cancels or exits, and `/new`, `/trace`, and `/help` are available at the prompt. `--text` disables Markdown rendering, while `--no-color` (or `NO_COLOR=1`) disables color and styling. `--resume TRACE_ID` continues an existing trace. `!include PATH` sends a local UTF-8 file as a user message; the path is relative to the harness. `!dump [PATH]` prints or saves the prepared model request without sending a message.

On a terminal, chat renders records as readable YAML-like entries while the answer streams. The saved trace remains the canonical record. A tool result is represented with a structured status; legacy `ok` results remain readable:

```yaml
- tool: search_docs
  args: {query: "retry"}
  status: "404"
  output: Not found
```

`status` is system metadata; the model receives the result's `output`. HTTP error responses and nonzero command exit codes are still completed tool results, not transport failures. Transport, timeout, and response-projection failures use named statuses such as `dns_error`, `timeout`, `not_json`, `redirect_blocked`, or `rows_not_array`. Other completed results may use a numeric HTTP status or command exit code as a string.

## Harness manifest

A minimal harness looks like this:

```yaml
models:
  - name: default
    url: http://127.0.0.1:9931/v1
    id: default
    params: {temperature: 0, reasoning: false}

prompts:
  - name: brief
    text: |
      Answer directly. State assumptions when they materially affect the answer.

cmds:
  - name: read
    run: cat {path}
    desc: Read a file.

stages:
  - name: investigate
    desc: Gather information before answering.
    prompt: [brief]
    calls: [read]
    next: [answer]
  - name: answer
    desc: Respond to the user.
    prompt: [brief]

budget: {turns: 30, time: 120}
```

Declarations are named records. The first declared stage is the entry point. Stage references such as `prompt`, `calls`, `skills`, `model`, and `next` refer to those names. A stage can select a different model profile and override generation parameters. The default generation temperature is 0 when omitted.

The legacy top-level `url` is accepted with a warning and acts as the provider URL for profiles that omit their own URL. New manifests should put `url` in each `models[]` profile. Each run/chat harness needs at least one usable provider URL. Profiles can point to different providers so stages can route to different engines.

### Commands and skills

`cmds` run external programs. Their `run` field is an argument template; shell interpretation is disabled by default. A JSON Schema-compatible `schema` validates arguments, and `{parameter}` placeholders are substituted only after validation. `shell: true` enables shell interpretation and cannot be combined with a schema. Optional fields include `desc`, `timeout` (30 seconds by default), `uid`, and `gid` (Unix only). Command exit failures are data returned to the model and are recorded with a string exit status.

A skill declares instruction text with `instr` and an optional description. It is exposed only to stages that reference it. A successful activation records the activation, not the instruction text. Planning reads the current instruction file and disables tool calls for that request.

### Native HTTP requests (`reqs`)

`reqs` performs one native HTTP request; it never invokes a shell. Declare exactly one verb field, whose value is the URL. Query parameters belong in the URL. `body` is a structured JSON map and `text` is a raw string body; use at most one. Their default content types are `application/json` and `text/plain`, respectively, and explicit headers can override them.

```yaml
reqs:
  - name: search_docs
    get: https://docs.example.test/search?q={query}
    headers:
      Authorization: 'Bearer {env:UZDA_REQ_TOKEN}'
    rows: results
    pick:
      title: title
      url: url
    limit: 5
    timeout: 10
    desc: Search the documentation index.
```

URL scheme and host must be literal. Placeholders are supported in path/query/fragment positions; path and query values are encoded. If no schema is given, placeholders infer required string arguments. A whole-value placeholder in a JSON body can retain the declared schema type; placeholders inside strings are interpolated. Raw `text` substitution is literal. Environment references are allowed only in header values, must use the `UZDA_REQ_` prefix, and fail if the variable is absent. Header values are not written to traces or request dumps.

Raw response bodies are capped at 1 MiB before parsing, and rendered tool output is capped at 32 KiB by default. Same-host redirects are followed up to three times; cross-host redirects are blocked. Non-2xx HTTP responses are completed requests and preserve their numeric status as a string. Transport failures have named statuses. `pick` requires JSON; invalid JSON yields `not_json`. With `rows`, the selected value must be an array and each pick path is resolved relative to an item, yielding an array of records. Without `rows`, picks resolve from the root and yield one map. Paths support dotted keys, numeric indexes (`items[0]`), and array traversal (`items[]`); absent keys become `null`. There is no automatic zip, filter, wildcard, or expression language. Projection is applied before `limit`, rendering, and final `truncate`.

### Prompts, messages, and includes

Use `!file` (or the supported explicit `path:` form) for UTF-8 file contents used as prompt or skill text. Use `!include` for YAML/JSON data such as schemas, parameter maps, history records, or tool schemas:

```yaml
prompts:
  - name: base
    text: !file prompts/base.md
cmds:
  - name: read
    run: cat {path}
    schema: !include schemas/read.yaml
```

Includes are resolved relative to the file that contains the reference. Absolute paths, directory references, traversal outside the manifest directory, and symlink escapes are rejected. Includes are size-bounded and cycles are rejected. Saved traces do not resolve manifest tags.

A `messages` entry can be an inline trace sequence or a file. It is used only when selected by `history.use`. `overlay` adds it before live history; `replace` uses the source instead of prior live history, while retaining the current user message. History policies can bound the number of turns or context share; shortcuts include `full`, `brief` (last 10 records), and `none` (from the latest user record).

If `stages` is omitted, Uzda creates a default stage from the configured prompts, tools, and skills. `next` transitions are exposed as `transfer_to_<stage>` calls; the model is not forced to use them. `budget.turns` defaults to 30 and `budget.time` is an optional session limit in seconds.

## HTTP server

`uzda serve HARNESS_DIR` is the default router mode: it registers top-level `*.yaml` and `*.yml` files in the directory, using each filename without extension as the harness name. `GET /harnesses` returns the registered names; there is no implicit default harness in router mode. Create a trace with `POST /run` and JSON `{ "harness": "chat", "query": "Hello" }`; each successful creation returns an SSE stream and records the selected manifest path in that trace. The trace ID is the stable execution resource and the key for subsequent operations. `POST /run/{trace_id}` resumes the trace using its recorded harness; an optional `harness` must match. `GET /trace/{trace_id}` reads saved records and includes the recorded harness. `GET /dump/{trace_id}?at=N` uses that same harness automatically.

`uzda serve MANIFEST` starts the HTTP/SSE API with that one harness as its default. The server binds to `127.0.0.1:8080` by default and refuses non-loopback bind addresses. Select a separate protocol mode with `uzda serve --mcp HARNESS_DIR` or `uzda serve --passthrough HARNESS_DIR`; the modes are mutually exclusive and do not expose the ordinary run/session API. `GET /events/{trace_id}?since=N` follows active-trace events; `GET /traces` lists persisted traces; `GET /sessions` is a compatibility view of currently active traces, not a durable resource listing. `GET /health` checks availability. `POST /say` queues input for an active trace and `POST /stop/{trace_id}` requests a stop. Event replay is bounded and available only while a trace is active. The API does not include the separate Manezh observer UI.

| Environment variable | Purpose |
| --- | --- |
| `UZDA_ADDR` | Server listen address (default `127.0.0.1:8080`). |
| `UZDA_API_KEY` | Bearer key sent to the model provider. |
| `UZDA_TOKEN` | Optional bearer token required by server API requests. |
| `UZDA_CORS_ORIGIN` | Additional allowed origin or `*`. |
| `UZDA_TRACE_DIR` | Explicit trace directory override. |
| `UZDA_STATE_DIR` | State root; traces are stored in its `traces/` directory. |
| `HOME` | Fallback state root: existing `~/.uzda`, otherwise `.uzda` under the current directory. |

### MCP tool server

`uzda serve --mcp HARNESS_DIR` serves JSON-RPC 2.0 over HTTP at `POST /mcp`. It implements `initialize`, `notifications/initialized`, `ping`, `tools/list`, and `tools/call`. Tool schemas are collected from harness stages; call parameters may include `harness`, `stage`, `name`, and `arguments`. Each tool call creates a new trace (trace ID is returned in `result._meta.trace_id`) with harness metadata, the tool call, and its status/output. MCP manifests do not require provider URLs; tool-capable harnesses are sufficient. This is a basic HTTP JSON-RPC transport; it does not implement MCP stdio or Streamable HTTP session lifecycle.

### OpenAI passthrough

`uzda serve --passthrough HARNESS_DIR` exposes `POST /v1/chat/completions` and `GET /v1/models`. Select a harness with `X-Uzda-Harness: NAME` or a top-level `harness` field in the JSON request; the latter is removed before forwarding. `/v1/models` lists configured model IDs, optionally scoped by the harness header. The chat body is proxied to the selected harness's configured provider endpoint, with the harness provider bearer key applied. Provider status, content type, compatible response headers, and streaming bytes are passed through. Every request creates a trace; its ID is returned in `X-Uzda-Trace-Id`. Request JSON and response chunks/status are recorded, with credential-like request keys omitted and response capture bounded. Provider auth headers and cookies are not forwarded from the client. The initial implementation supports Chat Completions only.

The server's host guard accepts localhost names and loopback addresses. Local HTTP(S) origins are allowed by default; opaque `Origin: null` is rejected. `UZDA_TOKEN`, when set, requires a bearer token, but is not a substitute for network isolation. The server only binds to loopback; expose it through a separately secured reverse proxy if remote access is required. `GET /` serves `ui.html` from the router directory (or the single harness directory) if that file exists; Uzda does not bundle an observer dashboard. In router mode each registered manifest and its includes remain confined by the normal manifest/include validation rules; nested directories are not auto-discovered.

## Security and limitations

- Command tools run with the Uzda process's operating-system permissions. They are not sandboxed; `shell: true` allows shell interpretation. Treat harnesses and model-generated tool arguments as untrusted, and apply OS/container isolation and least privilege where needed.
- HTTP request environment substitutions are restricted to `UZDA_REQ_*` header values; keep credentials out of manifests and traces.
- Model output, tool output, and input documents can contain errors or adversarial instructions. Prompts are not an authorization boundary.
- Tool output, provider responses, traces, and live event replay have explicit size or count bounds; output may be truncated and event replay is only for active in-process sessions.
- Provider compatibility varies. Uzda expects streaming Chat Completions behavior, including the provider's stream terminator; not every nominally OpenAI-compatible server implements it identically.

## Traces and request inspection

Traces are YAML files at `<state-root>/traces/<id>.yaml` (or under `UZDA_TRACE_DIR`). New records are normally appended, but recovery can truncate a failed attempt and rewrite the trace to remove discarded output. A new API trace begins with manifest metadata containing its canonical `harness_file` and schema version; this pins the trace to the harness used to create it. A new chat trace begins with a YAML comment identifying its harness, followed by manifest metadata including the schema version. Trace entries record user/model messages, reasoning, tool calls/results, stages, and loop-detection events. Passthrough traces additionally contain `proxy_request` and ordered `proxy_response` chunk/status records. Each captured response chunk includes exact `bytes_hex`; non-SSE chunks also include readable text. This preserves arbitrary chunk boundaries and binary-safe evidence without corrupting trace YAML. New completed tool records use the flat `tool`, `args`, `status`, and `output` fields; older nested and `ok`-based tool records remain readable. Tool-result status and output are distinct: status is for system consumers, while output is the model-visible content. Older traces that omit a schema version are read as version 0.

Use `/trace/{id}` to inspect saved entries. `GET /dump/{id}?at=N` and chat's `!dump` reconstruct a model request; this is a projection based on the selected harness and trace prefix, not a byte-for-byte capture of an earlier provider request. Keep prompt/include file contents unchanged if you need to reproduce prior context.

Traces are evidence of execution, not automatically clean training data. Review tool results, model output, and evaluation context before reusing them.

## Development and tests

```sh
cargo test --locked
cargo fmt --all -- --check
cargo clippy --all-targets --locked -- -D warnings
```

Some tests are ignored because they require an external provider or measure performance. Inspect the ignored test names in the source before running them; provider-backed tests can incur model costs. The standalone Ryskat repository contains its own pipeline E2E test (`tests/pipeline_e2e.py`); this file is no longer part of the Uzda repository.

## Related projects and examples

- [`examples/chat/`](examples/chat/harness.yaml) — minimal runtime harness.
- [`examples/mood/`](examples/mood/README.md) — multi-stage conversational harness.
- [`examples/file-sorter/`](examples/file-sorter/README.md) — command-tool workflow; review its filesystem permissions and scripts before use.
- [Ryskat](https://github.com/pwwwn/ryskat) — evaluation arena and candidate selection.
- [Zhereb](https://github.com/pwwwn/zhereb) — reproducible artifact builds from declared sources.
- [Manezh](https://github.com/pwwwn/manezh) — observability project scaffold; its [Sedlo](https://github.com/pwwwn/manezh/blob/main/assets/sedlo.html) chat interface is a prototype and is not yet served by the binary.

## License

MIT
