# Uzda

[![Docs](https://github.com/pwwwn/uzda/actions/workflows/docs.yml/badge.svg)](https://github.com/pwwwn/uzda/actions/workflows/docs.yml) [![CI](https://github.com/pwwwn/uzda/actions/workflows/release.yml/badge.svg)](https://github.com/pwwwn/uzda/actions/workflows/release.yml) [![Latest release](https://img.shields.io/github/v/release/pwwwn/uzda?display_name=tag&sort=semver)](https://github.com/pwwwn/uzda/releases/latest) [![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

**A declarative LLM harness constructor and runtime for AI agents.**

**[Read the documentation →](https://pwwwn.github.io/uzda/)**

The mechanics of an AI agent are familiar: assemble context, ask a model, dispatch a tool, add the result, continue. What determines whether that agent is any good is the engineering around the exchange: what enters context, which tools are available at each stage, what history is kept, how work is divided, and where execution stops. In most stacks, those decisions are tangled in application code. To change the agent, you change the application; to compare candidates, you end up comparing implementations.

Uzda makes the harness itself the thing you build. Describe the model, context, tools, stages, and limits in YAML and ordinary files. Uzda validates and runs that definition; you can inspect it, revise one decision, diff it, and evaluate another candidate—without first building the application that holds the agent together.

## One useful harness, no unnecessary scaffolding

A repository lookup takes one HTTP tool; using it as an AI agent additionally takes a model endpoint. No custom prompt, stage graph, or budget is required: Uzda supplies a default stage, and the tool description tells the model what it does. Uzda does not start the provider. For a direct tool call without any model, serve the same manifest over MCP instead.

```yaml
models:
  - name: default
    url: http://127.0.0.1:9931/v1
    params: {temperature: 0, reasoning: false}

reqs:
  - name: github_repo
    get: https://api.github.com/repos/{owner}/{repo}
    headers:
      Accept: application/vnd.github+json
      User-Agent: Uzda/0.0.1
    pick:
      full_name: full_name
      description: description
    desc: Look up a public GitHub repository by owner/name.
```

That is the entire [`examples/repo-brief.yaml`](examples/repo-brief.yaml). To run it as an agent, set `models[0].url` and, if needed, `models[0].id` to match an available OpenAI-compatible Chat Completions endpoint (the example defaults to `http://127.0.0.1:9931/v1` and model ID `default`), then run it with the release binary:

```sh
uzda run examples/repo-brief.yaml --query 'What do pwwwn/uzda do?'
```

The URL placeholders become the tool's required `owner` and `repo` arguments. `pick` keeps the returned context focused on the repository name and description. This direct MCP use does not need a running model provider; the provider is needed only for `run` or another model-backed harness execution. Serve the manifest as an MCP tool:

```sh
uzda mcp --stdio examples/repo-brief.yaml
```

Start with the smallest useful definition; add prompts, stages, history policies, schemas, and budgets only when the task benefits from them. The harness is yours to shape, not a framework scaffold you have to accept.

## Control is how you get more from the model you have

This matters most when inference is constrained. A smaller model does not become a larger one by changing its prompt, and no harness can grant it abilities it lacks. But you can be exact about the work you ask it to do: shape its context and history, give each stage only the tools it needs, divide a workflow into explicit stages, and bound turns, time, and tool execution. These are the practical levers for making limited inference useful—and for finding out which choices actually help.

Because a harness is data, not a Python program, external evaluation tooling can vary its model profile, prompts, stages, tool assignments, history policy, and budgets. Grid search, evolutionary search, and other candidate-generation strategies can operate on inspectable files rather than repeatedly rewriting whole agent implementations. Uzda validates and runs those candidates; it does not bundle an optimizer or promise improvements a model cannot deliver.

## A small runtime for wherever inference is available

Uzda is a compact Rust executable—not a Python environment, container platform, or agent-service stack. The published Linux x86_64 GNU archive, including examples, is about 2.7 MB. Release builds use static C runtime linkage for Linux GNU/musl and Windows MSVC targets; the verified Linux x86_64 GNU executable is a static PIE. You can deploy the harness runtime without bringing along a Python application environment or heavyweight agent platform.

Uzda orchestrates requests; it does not perform inference or start a model provider. Point it at a compatible OpenAI Chat Completions endpoint—hosted or running beside it on a suitable CPU, iGPU, or accelerator. The goal is to take the same controllable harness approach wherever a compatible runtime and model endpoint can run, not to claim that every model or endpoint works on every device. macOS uses its system runtime; static C runtime linkage is not a claim of zero operating-system dependencies everywhere.

## One harness, open-ended compositions

A harness is not a fixed agent template. Combine model profiles, prompts, prepared context, history policies, stages, tools, and execution limits for the task. The current executable already demonstrates part of that range:

| Composition | What it enables |
| --- | --- |
| **Run an AI agent** | Execute a harness from the CLI or HTTP session API, for one request, a script, or an interactive Unix-terminal session. |
| **Construct an MCP server** | Expose eligible declared local commands, HTTP tools, and stage transfers through a supported inbound MCP transport. Compose focused tool servers from harness files instead of hand-writing a server for each combination. Direct tool calls can run without a model; stage transfers can invoke the harness. |
| **Proxy Chat Completions** | Route OpenAI-compatible Chat Completions through a harness-selected provider, pass the response through, and record bounded request/response details with a trace ID. |

These are working compositions, not the limits of the declarative foundation. The MCP catalog and transports have documented boundaries; the proxy implements `POST /v1/chat/completions` and `GET /v1/models`, not the entire OpenAI API. See the [MCP guide](docs/src/mcp.md) and [HTTP API and proxy guide](docs/src/http-api.md).

## Glass box, from harness to trace

The harness is made of files you can inspect. Tool capabilities and stage assignments are declared. Execution leaves a human-readable YAML trace recording messages, tool calls and results, stage changes, and runtime events. From a trace prefix and the current harness files, Uzda can reconstruct the message context and provider request at a selected point—without a separate opaque session database.

That connects the design to the run: inspect what you configured, inspect what happened, and compare candidates using something more concrete than the final answer. Reconstruction depends on the manifest and referenced files remaining available and unchanged; a trace is not a byte-for-byte snapshot of every provider request, and loop recovery may revise a failed attempt. Traces can include user content and tool data, so review them before sharing. See [Traces and debugging](docs/src/traces-and-debugging.md) and [Security](docs/src/security.md).

## Try a release

Download the archive for your platform from [GitHub Releases](https://github.com/pwwwn/uzda/releases), verify its accompanying SHA-256 checksum, and extract it. Release archives include the `uzda` executable and example harnesses; Linux `.deb` and `.rpm` packages are also available for the published targets.

For example, on Linux x86_64 with the GNU toolchain:

```sh
curl -LO https://github.com/pwwwn/uzda/releases/download/v0.0.1/uzda-0.0.1-x86_64-unknown-linux-gnu.tar.gz
curl -LO https://github.com/pwwwn/uzda/releases/download/v0.0.1/uzda-0.0.1-x86_64-unknown-linux-gnu.tar.gz.sha256
sha256sum -c uzda-0.0.1-x86_64-unknown-linux-gnu.tar.gz.sha256
tar -xzf uzda-0.0.1-x86_64-unknown-linux-gnu.tar.gz
cd uzda-0.0.1-x86_64-unknown-linux-gnu
./uzda validate examples/mood/harness.yaml
```

Set the model profile in `examples/mood/harness.yaml` to an available OpenAI-compatible Chat Completions endpoint and its model ID. The example defaults to `http://127.0.0.1:9931/v1` and model ID `default`; Uzda does not start that provider. Then run:

```sh
./uzda run examples/mood/harness.yaml --query 'What is the capital of Latvia?'
```

For an interactive session on a Unix terminal:

```sh
./uzda chat examples/mood/harness.yaml
```

Provider compatibility varies, particularly for streaming. The [Quickstart](docs/src/quickstart.md) covers setup and platform details.

## Go further

- [`examples/repo-brief.yaml`](examples/repo-brief.yaml) — a compact native HTTP tool example with selected response fields and MCP reuse.
- [`examples/mood/`](examples/mood/README.md) — shared prompts, persistent history, multiple stages, and model-directed transitions.
- [`examples/file-sorter/`](examples/file-sorter/README.md) — a document workflow with command tools. Requires Python 3, Poppler, `office-oxide`, and a model provider. Commands are not sandboxed; use only a disposable copy. Its validate/apply flow does not guarantee that apply uses exactly the plan previously validated.

The release archive includes the `examples/mood` harness and its prompt files. These examples are starting points, not a definition of the product; the [harness manifest reference](docs/src/harness-manifest.md) describes the full declarative surface.

## Interfaces and boundaries

```text
uzda run [MANIFEST] [--query TEXT]        Run a harness
uzda chat [MANIFEST] [--resume TRACE_ID]   Interactive Unix-terminal session
uzda validate [MANIFEST]                  Validate a manifest
uzda serve MANIFEST|HARNESS_DIR            HTTP run/session API
uzda serve --passthrough HARNESS_DIR       Chat Completions proxy
uzda mcp TRANSPORT MANIFEST|HARNESS_DIR    Inbound MCP server
```

MCP transport must be selected explicitly; transports have different behavior. MCP tests do not establish official conformance or compatibility with a named client release. Commands run with Uzda's operating-system permissions and are not sandboxed. HTTP servers bind to loopback by default, but loopback and optional bearer tokens do not replace OS isolation or a deployment threat review. Proxy trace redaction is heuristic, not a guarantee that arbitrary secrets cannot be recorded.

Uzda is an early, pre-alpha project: interfaces describe the current source tree and are not a compatibility promise. It is MIT-licensed. Start with the [documentation](docs/src/SUMMARY.md), [release audit](docs/release-audit.md), and [project audit](docs/project-audit.md).

---

### Build from source

The normal installation path is a release binary or package. For contributors or users who prefer to build locally, install the Rust toolchain pinned in `rust-toolchain.toml` and run:

```sh
cargo build --locked
cargo run -- validate examples/mood/harness.yaml
```
