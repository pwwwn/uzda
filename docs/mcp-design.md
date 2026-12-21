# MCP in Uzda: implementation and compatibility audit

**Status:** source-tree audit, 2026-12-21. Uzda has no released version. This document distinguishes implemented behavior from checks that remain outstanding; it is not a claim of MCP conformance or client compatibility.

## Scope

Uzda currently implements an **inbound MCP server**: an MCP client invokes tools declared by a local harness. It does not implement an outbound MCP client, remote MCP profiles in manifests, or stage-granted remote tools. The CLI is `uzda mcp ...`; it is independent of `uzda serve` and is not an ACP mode.

An MCP tool call executes one local `cmd`, `req`, or stage transfer and creates a separate Uzda trace. It does not create a model-backed subagent conversation for ordinary command/request tools. Calling a `transfer_to_<stage>` tool runs the selected stage through the harness and records that execution in its own trace. A tool catalog request does not call the model.

## Implemented transports

The CLI requires exactly one transport:

| CLI option | Endpoint/framing | Behavior in source |
|---|---|---|
| `--stdio` | Newline-delimited JSON-RPC on stdin/stdout | Accepts both a legacy `initialize` flow and the current discovery/metadata flow. Protocol output uses stdout; diagnostics use stderr. |
| `--streamable-http` | `POST /mcp` | Stateless Streamable HTTP implementation advertising only `2026-07-28`; no MCP session state is kept. |
| `--http-json-rpc` | `POST /mcp` | Separate stateless JSON-RPC-over-HTTP adapter with legacy dispatcher behavior; it is not Streamable HTTP. |
| `--http-sse` | `GET /sse`, `POST /message` | Separate session-based HTTP+SSE adapter. An in-memory session is tied to the SSE connection. |

For HTTP transports, `--addr` overrides `UZDA_ADDR`; default is `127.0.0.1:8080`. The server refuses non-loopback binds. Stdio does not accept `--addr`.

### Streamable HTTP behavior

The Streamable HTTP handler advertises protocol version `2026-07-28`, uses a stateless POST endpoint, validates request metadata and required HTTP headers, and supports `server/discover`, `tools/list`, and `tools/call`. `tools/list` uses cursor pagination with pages of up to 100 tools. Discovery/list return JSON; a `tools/call` response is sent as request-scoped SSE containing the JSON-RPC response. Dropping the response body drops the in-flight Rust future. This cannot undo an external side effect already performed by a command or HTTP request.

The implementation has no persistent MCP sessions, GET event stream, subscriptions, or resumable event IDs. It does not emit progress notifications. The notification path does not produce a JSON-RPC response. The handler applies request-size bounds and an Origin guard. These source-level behaviors and local tests do not establish protocol conformance.

### Stdio behavior

Stdio uses newline-delimited JSON-RPC and handles both the legacy `initialize` flow and current `_meta`/`server/discover` requests. Notifications do not receive JSON-RPC responses. The legacy flow accepts protocol versions implemented by the legacy dispatcher; current discovery advertises `2026-07-28`. This dual behavior is specific to stdio and must not be inferred for either HTTP adapter.

### Legacy HTTP adapters

`--http-json-rpc` is a standalone HTTP JSON-RPC adapter at `POST /mcp`; it does not implement the Streamable HTTP header/metadata lifecycle. `--http-sse` is a distinct older transport with `/sse` and `/message` endpoints and in-memory connection sessions. Neither option is an alias for `--streamable-http`. The repository does not mark either CLI mode as deprecated.

## Harness selection and exported tools

`uzda mcp MANIFEST` serves a single harness. `uzda mcp HARNESS_DIR` registers top-level `*.yaml` and `*.yml` files by filename without extension; nested directories are not scanned. Manifest symlinks escaping the router root are rejected. MCP compilation permits a missing model provider URL so a tools-only harness can be served.

The catalog is for the selected harness, not a namespaced merge of every harness in a directory. For the modern catalog:

- executable `cmds` and `reqs` are exposed only when their name maps to exactly one executable stage;
- ambiguous executable names are omitted;
- stage transition tools named `transfer_to_<stage>` are exposed;
- skills are not exposed;
- pagination is implemented.

A direct command/request MCP call dispatches that local tool without invoking a model. A stage transfer invokes the selected harness stage. Every call creates a trace, and the response metadata includes its trace ID. On cancellation, an incomplete trace file is removed; external side effects that happened before cancellation are not rolled back.

The legacy JSON-RPC dispatcher has its own harness-selection behavior, including `X-Uzda-Harness` and a request parameter. Do not assume the modern Streamable HTTP metadata/header rules or catalog semantics apply identically to the legacy adapters.

## Configuration examples

Local stdio client configuration:

```json
{
  "context_servers": {
    "uzda": {
      "command": "/absolute/path/to/uzda",
      "args": ["mcp", "--stdio", "/absolute/path/to/harnesses"]
    }
  }
}
```

For a local Streamable HTTP server:

```sh
uzda mcp --streamable-http --addr 127.0.0.1:8080 ./harnesses
```

The example configuration is not proof of compatibility with any particular Zed build. Restart the configured context server after changing the binary or arguments so the client launches the intended process.

## Security boundary

- HTTP MCP binds to loopback unless explicitly given another address; non-loopback addresses are refused by the current server.
- The server applies request body limits and HTTP Origin checks. Origin is not authentication.
- Optional `UZDA_TOKEN` protects HTTP APIs that use the shared guard. It does not replace network isolation; verify the exact client/server mode and authentication path before relying on it.
- MCP-exposed commands run with Uzda's operating-system permissions. They are not sandboxed. A harness with `shell: true` can execute shell commands.
- HTTP tools can make network requests. Review their URLs, headers, schemas, and redirect behavior before exposing them.
- Tool arguments, model output, upstream tool output, and tool descriptions are untrusted. Description text is not an authorization mechanism.
- Tool results are bounded by the underlying runtime. A cancellation cannot reverse completed command or HTTP side effects.

## Not implemented

- Outbound MCP client connections from model stages.
- Manifest declarations for remote MCP servers, allow-lists, credentials, or stage grants.
- Remote tool discovery or remote tool dispatch through the ordinary model loop.
- MCP resources, prompts, sampling, elicitation, tasks, and dynamic catalog-change notifications.
- A combined MCP + OpenAI passthrough server mode.

These items are not implied by the inbound server and are not described here as planned commitments.

## Verification and release gates

Verified in the previous audit context, but **not rerun as part of this documentation pass**:

- 15 MCP unit tests passed.
- A loopback smoke test exercised discovery/initialize, `tools/list`, `echo`, and trace creation for Streamable HTTP, stateless JSON-RPC HTTP, and legacy HTTP+SSE.
- These checks do not prove real Zed integration, network-disconnect behavior, or conformance with the official MCP test suite.

Current working-tree validation must be rerun before release. The previous full workspace test run failed on six tests: `file_refs_reject_invalid_targets`, `file_refs_reload_without_rewriting_manifest`, `http_dump_reproduces_planning_request_at_trace_prefix`, `message_sources_reach_the_model_request`, `tool_groups_ignore_lifecycle_notes_and_degrade_at_history_boundary`, and `snapshot_matches_provider_request_bytes`. No clean baseline was captured before uncommitted changes, so this audit does not label those failures pre-existing.

Release gates for this area:

1. Re-run focused MCP tests and full workspace checks on the exact release tree.
2. Run an official MCP conformance suite against each mode to which a conformance claim would apply; report mode-specific results.
3. Test the intended Zed version end-to-end with the selected transport, covering startup, discovery, tool listing, and a real tool call.
4. Exercise actual network disconnect during an in-flight HTTP call and document the limit around completed side effects.
5. Audit authentication, Origin handling, request bounds, tool authorization, and trace secrecy per transport.
6. Decide which of the four transports are supported release interfaces and document their distinct protocol/version behavior.

The prior Rust test failures and the lack of a real client/conformance test are confirmed release blockers for a broad release claim. The status of Ryskat, Zhereb, Manezh/Sedlo, and cross-repository release readiness was not verified in this repository audit.
