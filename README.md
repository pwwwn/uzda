# Uzda

Uzda is an agent runtime and harness router. It reads YAML harness manifests, calls OpenAI-compatible model APIs, executes declared command and native HTTP tools, and records traces. It does not train models, change model weights, or read weight files. A new run creates a trace; interactive chat can also resume an existing trace. Loop recovery may remove a failed attempt from a trace before retrying, so traces are not strictly append-only.

Uzda is developed alongside three independent projects: [Ryskat](https://github.com/pwwwn/ryskat) evaluates harness candidates, [Zhereb](https://github.com/pwwwn/zhereb) builds artifacts from declared sources, and [Manezh](https://github.com/pwwwn/manezh) is for observability. Sedlo is the chat interface prototype in the Manezh repository. These projects are separate executables and repositories; Uzda does not link their code.

The project is pre-release. The documented interfaces describe the current source tree, not a compatibility promise.

## Install

Published binaries and packages are distributed through the [GitHub Releases page](https://github.com/pwwwn/uzda/releases). The release workflow is configured to build the following targets:

- Debian and Ubuntu: `.deb` package for x86_64 or aarch64.
- Fedora, RHEL, and compatible systems: `.rpm` package for x86_64 or aarch64.
- Other Linux distributions: architecture-specific `.tar.gz` archive.
- Windows: `.zip` archive for x86_64; run `uzda.exe` from PowerShell or Command Prompt.
- macOS: architecture-specific `.tar.gz` archive for Apple Silicon or Intel.

Archives contain the executable, license, README, docs, and example harnesses. SHA-256 checksum files accompany each artifact. Verify the checksum before installation. Package managers install the `uzda` executable and documentation; they do not install or start a model provider. Windows currently supports `run`, `validate`, and server/MCP modes; interactive `chat` requires a Unix terminal and is not available there.

## Build and quick start

Requires the pinned Rust toolchain in `rust-toolchain.toml` (Rust 1.99.0) and rustup. Uzda does not launch a model provider. `cargo build --release --locked` uses the size-optimized release profile (size optimization, fat LTO, one codegen unit, abort-on-panic, and symbol stripping). Release artifacts built by the release workflow enable static CRT linking for Linux GNU/musl and Windows MSVC where Rust supports it; macOS uses its system runtime libraries. Static CRT does not make every target's operating-system dependencies static.

```sh
cargo build --locked
cargo run -- validate examples/chat/harness.yaml
cargo run -- run examples/chat/harness.yaml --query 'What is the capital of Latvia?'
cargo run -- chat examples/chat/harness.yaml
```

The example points to `http://127.0.0.1:9931/v1` and uses the `default` model ID. Change the model profile to match a running provider.

## CLI

```text
uzda --version
uzda run [MANIFEST] [--query TEXT]
uzda chat [MANIFEST] [--query TEXT] [--resume TRACE_ID] [--text] [--no-color]
uzda validate [MANIFEST]
uzda serve [--passthrough] MANIFEST|HARNESS_DIR
uzda mcp (--stdio|--streamable-http|--http-sse|--http-json-rpc) [--addr ADDR] MANIFEST|HARNESS_DIR
```

`run` reads stdin when `--query` is omitted and stdin is piped; `--query -` also reads stdin. It streams answer text to stdout. Text already emitted is not retracted if a later tool call or error prevents completion; check the exit status. `--quiet` hides tool output, `--verbose` prints stage and tool events, `--json` emits a completion summary, and `--script` reads a JSON array of user turns while keeping one session alive. Bounded loop recovery is enabled by default; `--no-loop-recovery` disables it.

`chat` is an interactive Unix-terminal interface requiring `stty`. Enter submits, Alt+Enter inserts a newline, Ctrl+G cancels the active turn, and Ctrl+C cancels or exits. `/new` creates a new trace, `/trace` shows its ID, `/help` shows keys, and `--resume TRACE_ID` continues an existing trace. `--text` disables Markdown rendering; `--no-color` or `NO_COLOR=1` disables styling. `!include PATH` sends a local UTF-8 file as a user message. `!dump [PATH]` prints or saves the prepared model request.

Tool results are written in a flat trace form. The legacy `ok` representation remains readable:

```yaml
- tool: search_docs
  args: {query: retry}
  status: "404"
  output: Not found
```

`ok` and `status` are system metadata; the model receives `output`. HTTP error responses and nonzero command exit codes are completed tool results, not transport failures. HTTP status codes and transport/projection errors use string statuses such as `"404"`, `timeout`, `dns_error`, `not_json`, `redirect_blocked`, or `rows_not_array`. A successful command with exit code zero is written as `ok: true`.

## Harness manifest

A minimal model-backed harness:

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

Manifest declarations are named records. The first stage is the entry stage. References in `prompt`, `calls`, `skills`, `model`, and `next` use declared names. A stage may select a model profile and override its generation parameters. A model-backed `run` or `chat` harness needs a model profile with a provider `url`. MCP tool serving can load a harness without a model provider URL. Model profiles own their URLs; the manifest does not have a top-level provider URL. The parser rejects unknown fields, and no automatic legacy-manifest migration is provided.

When `stages` is omitted, Uzda constructs a default stage from configured prompts, tools, and skills. Stage transitions are exposed as `transfer_to_<stage>` model calls; the model is not forced to use them. `budget.turns` defaults to 30; `budget.time` is an optional session limit in seconds.

### Commands and skills

`cmds` invoke external programs. `run` is an argument template and shell interpretation is disabled by default. A JSON Schema-compatible `schema` validates arguments before `{parameter}` substitution. `shell: true` enables shell interpretation and cannot be combined with a schema. Optional fields include `desc`, `timeout` (30 seconds by default), `uid`, and `gid` on Unix. A command's nonzero exit is returned as tool output with a string exit status.

A skill contains instruction text in `instr` and an optional description. It is available only to stages that reference it. Successful activation records the activation, not the instruction text. A planning request reads the current instruction file and disables tool calls for that request.

### Native HTTP requests (`reqs`)

`reqs` performs one native HTTP request and never invokes a shell. Declare exactly one verb field (`get`, `post`, `put`, `patch`, or `delete`); its value is the URL, including any query string. `body` is a structured JSON map and `text` is a raw string body; at most one may be supplied. Defaults are `application/json` and `text/plain`; explicit headers can override them.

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

The URL scheme and host must be literal. Placeholders are supported in path, query, and fragment positions; path and query values are encoded. Without a schema, placeholders define required string arguments. A whole-value placeholder in a JSON body can retain its schema type; placeholders inside strings are interpolated. `text` substitution is literal. Environment references are allowed only in header values, must use the `UZDA_REQ_` prefix, and fail if the variable is absent. Header values are not written to traces or request dumps.

Raw response bodies are capped at 1 MiB before parsing; rendered tool output is capped at 32 KiB by default. Same-origin redirects are followed up to three times; cross-origin redirects are blocked. Non-2xx HTTP responses remain completed requests and use their numeric status as a string. `pick` requires JSON; invalid JSON yields `not_json`. With `rows`, the selected value must be an array and each pick path is resolved relative to an item, producing an array of records. Without `rows`, picks resolve from the root and produce one map. Paths support dotted keys, numeric indexes (`items[0]`), and array traversal (`items[]`); absent keys become `null`. There is no automatic zip, filtering, wildcard, or expression language. Projection is applied before `limit`, rendering, and final `truncate`.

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

Includes resolve relative to the file containing the reference. Absolute paths, directory references, traversal outside the manifest directory, and symlink escapes are rejected. Includes are size-bounded and cycles are rejected. Saved traces do not resolve manifest tags.

A `messages` entry can be an inline trace sequence or a file and is used when selected by `history.use`. `overlay` adds it before live history; `replace` uses it instead of prior live history while retaining the current user message. History policies can bound turn count or context share; shortcuts include `full`, `brief` (last 10 records), and `none` (from the latest user record).

## HTTP server

`uzda serve HARNESS_DIR` is the default harness-router mode. It registers top-level `*.yaml` and `*.yml` files by filename without extension; nested directories are not discovered. `GET /harnesses` lists registered names. There is no implicit default harness in router mode. `POST /run` with `{"harness":"chat","query":"Hello"}` creates a trace and returns an SSE event stream. The trace ID identifies the execution and subsequent trace operations. `POST /run/{trace_id}` resumes using the harness recorded in that trace; an optional harness name must match. `GET /trace/{trace_id}` reads the trace and `GET /dump/{trace_id}?at=N` prepares a model request from that trace prefix.

Passing a single manifest to `uzda serve MANIFEST` selects it as the default harness. The API includes `GET /health`, `GET /traces`, `GET /events/{trace_id}?since=N`, `POST /say`, and `POST /stop/{trace_id}`. Live event replay is bounded and available only while a trace is active. This API does not bundle the Manezh observer UI.

Both server modes bind to loopback by default and refuse non-loopback addresses. The passthrough mode is separate: `uzda serve --passthrough HARNESS_DIR` exposes `POST /v1/chat/completions` and `GET /v1/models`, not the ordinary run/session API. Select a harness with `X-Uzda-Harness: NAME` or a top-level `harness` field in the request JSON; that field is removed before forwarding. Requests are proxied to the selected provider, with the configured provider bearer key applied. Provider status, content type, compatible response headers, and streaming bytes are passed through. Client auth headers and cookies are not forwarded. Each request creates a trace; the response includes `X-Uzda-Trace-Id`. Request JSON and response status/chunks are recorded with credential-like request keys omitted and response capture bounded. The implemented proxy surface is Chat Completions only.

| Environment variable | Purpose |
| --- | --- |
| `UZDA_ADDR` | Listen address; default `127.0.0.1:8080`. |
| `UZDA_API_KEY` | Bearer key sent to the model provider. |
| `UZDA_TOKEN` | Optional bearer token required by HTTP server requests. |
| `UZDA_CORS_ORIGIN` | Additional allowed origin or `*`. |
| `UZDA_TRACE_DIR` | Explicit trace directory. |
| `UZDA_STATE_DIR` | State root; traces are stored in its `traces/` subdirectory. |
| `HOME` | Fallback state root: existing `~/.uzda`, otherwise `.uzda` under the current directory. |

### MCP tool server

MCP runs as a separate command. Choose exactly one transport:

```sh
# Local clients using newline-delimited JSON-RPC
uzda mcp --stdio ./harnesses

# MCP Streamable HTTP at POST /mcp
uzda mcp --streamable-http --addr 127.0.0.1:8080 ./harnesses

# Older HTTP+SSE transport: GET /sse and POST /message
uzda mcp --http-sse ./harnesses

# Stateless JSON-RPC HTTP at POST /mcp; not Streamable HTTP
uzda mcp --http-json-rpc ./harnesses
```

HTTP MCP modes bind to loopback by default and refuse non-loopback addresses. `UZDA_ADDR` sets the default HTTP bind address; `--addr` overrides it. MCP harnesses can omit provider URLs. Tool catalogs expose uniquely stage-bound executable `cmds` and `reqs`, plus `transfer_to_<stage>` calls. Skills and ambiguous executable tools are not exported. Each tool call creates its own trace; the trace ID is returned in the MCP result metadata. See [`docs/mcp-design.md`](docs/mcp-design.md) for transport behavior, implementation boundaries, and compatibility limitations. MCP protocol conformance and real Zed integration have not been established.

## Security and limitations

- Command tools run with the Uzda process's operating-system permissions. They are not sandboxed; `shell: true` enables shell interpretation. Treat harnesses and model-generated arguments as untrusted, and use OS/container isolation and least privilege where appropriate.
- HTTP request environment substitutions are restricted to `UZDA_REQ_*` header values. Keep secrets out of manifests and traces.
- Prompts are not an authorization boundary. Model output, tool output, and input documents can contain errors or adversarial instructions.
- Tool output, provider responses, traces, and live event replay have explicit size or count bounds; output may be truncated.
- Provider compatibility varies. Uzda expects streaming Chat Completions behavior, including the provider's stream terminator; nominally compatible servers may differ.
- Optional bearer authentication does not replace network isolation. The server is loopback-only; remote access requires a separately secured proxy and an explicit review of the resulting exposure.

## Traces and request inspection

Traces are YAML files at `<state-root>/traces/<id>.yaml` or in `UZDA_TRACE_DIR`. New records are normally appended, but recovery can truncate a failed attempt and rewrite the trace to remove discarded output. A new API trace begins with manifest metadata containing its `harness_file` and schema version. A new chat trace begins with a human-readable YAML comment and manifest metadata. Entries can record user/model messages, reasoning, tool calls/results, stages, and loop detection; detection entries include a structured reason and `detector_lag`. Passthrough traces also record `proxy_request` and ordered `proxy_response` status/chunk records. Captured chunks include exact `bytes_hex`; non-SSE chunks also include readable text.

Completed tool records use a flat `tool` name with adjacent `args`, result metadata, and `output`. Ordinary command success and failure use `ok: true` or `ok: false`; HTTP response codes and transport/projection failures use a string `status` such as `"404"` or `timeout`. Older nested and boolean-`ok` records remain readable. Result metadata is for system consumers; `output` is model-visible. Traces without a schema version are read as version 0; this trace tolerance does not imply manifest compatibility.

`/dump` and `!dump` reconstruct a model request from the selected harness and trace prefix. They are projections, not byte-for-byte captures of an earlier provider request. Keep prompt and include files unchanged if reproducing prior context matters. Traces are execution evidence, not automatically clean training data.

## Development and release

```sh
cargo test --workspace --locked
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo package --locked --list
```

The release workflow tests Linux, Windows, and macOS and is configured to package Linux x86_64/aarch64 GNU and x86_64 musl, Windows x86_64, and macOS Intel/Apple Silicon. Linux builds include `.deb` and `.rpm` packages for GNU targets plus `.tar.gz` archives; Windows and macOS builds are distributed as archives. A manual `workflow_dispatch` builds and checksum-verifies platform artifacts without publishing a release. A matching version tag triggers draft creation only after the workflow succeeds; a maintainer reviews and publishes it. See [`CHANGELOG.md`](CHANGELOG.md) for the initial 0.0.1 scope and [`docs/release-audit.md`](docs/release-audit.md) for remaining release gates. Some ignored tests require an external provider or measure performance; inspect ignored test names before running them because provider-backed tests can incur model costs.

## Examples and related projects

- [`examples/chat/`](examples/chat/harness.yaml) — minimal model-backed harness.
- [`examples/mood/`](examples/mood/README.md) — multi-stage conversational harness.
- [`examples/file-sorter/`](examples/file-sorter/README.md) — command-tool workflow; review filesystem permissions and scripts before use.
- [Ryskat](https://github.com/pwwwn/ryskat) — evaluation arena and candidate selection.
- [Zhereb](https://github.com/pwwwn/zhereb) — reproducible artifact builds from declared sources.
- [Manezh](https://github.com/pwwwn/manezh) — observability project; its [Sedlo](https://github.com/pwwwn/manezh/blob/main/assets/sedlo.html) interface is a chat prototype.

## License

MIT
