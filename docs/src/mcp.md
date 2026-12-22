# MCP

Uzda implements an inbound MCP server: an MCP client invokes tools declared by a local harness. Uzda does not implement an outbound MCP client, remote MCP profiles, or stage-granted remote tools. MCP is a separate command from `uzda serve`.

Choose exactly one transport:

```sh
# Newline-delimited JSON-RPC on stdin/stdout
uzda mcp --stdio ./harnesses

# Stateless Streamable HTTP at POST /mcp
uzda mcp --streamable-http --addr 127.0.0.1:8080 ./harnesses

# Legacy HTTP+SSE at GET /sse and POST /message
uzda mcp --http-sse ./harnesses

# Stateless JSON-RPC HTTP at POST /mcp (not Streamable HTTP)
uzda mcp --http-json-rpc ./harnesses
```

HTTP transports use `--addr`, then `UZDA_ADDR`, then `127.0.0.1:8080`; non-loopback binds are refused. Stdio does not accept `--addr`.

## Transport behavior

- **Stdio:** newline-delimited JSON-RPC. Handles a legacy `initialize` flow and the current discovery/metadata flow. Protocol output goes to stdout; diagnostics go to stderr.
- **Streamable HTTP:** stateless `POST /mcp`, advertises protocol version `2026-07-28`, supports `server/discover`, `tools/list`, and `tools/call`. Tool calls return request-scoped SSE. No persistent sessions, GET event stream, subscriptions, resumable event IDs, or progress notifications are implemented.
- **JSON-RPC HTTP:** a separate stateless `POST /mcp` adapter with legacy dispatcher behavior. It is not Streamable HTTP.
- **HTTP+SSE:** a distinct session-based adapter with `/sse` and `/message`; an in-memory session is tied to the SSE connection.

These are distinct implementations. Do not infer one transport's behavior from another.

## Harness tools and traces

`uzda mcp MANIFEST` serves one harness. `uzda mcp HARNESS_DIR` registers top-level YAML manifests by filename without extension; nested directories are not scanned. MCP compilation permits a missing model provider URL for tools-only harnesses.

The modern catalog exports executable `cmds` and `reqs` only when each tool name maps to exactly one executable stage; ambiguous executable names are omitted. It also exports `transfer_to_<stage>` tools. Skills are not exported. Tool listing supports pagination.

A direct command/request call dispatches the local tool without invoking a model. A stage-transfer call runs that stage through the harness. Every call creates its own trace, and the trace ID is included in MCP result metadata. Cancellation cannot reverse external side effects that already completed.

## Compatibility status

Protocol-mode tests and local smoke tests are not proof of official MCP conformance or compatibility with a particular client release. No official conformance result or verified end-to-end Zed integration is claimed. See `docs/mcp-design.md` in the source repository for implementation boundaries and release gates.

## Security

MCP-exposed commands run with Uzda's OS permissions and are not sandboxed. HTTP tools may make network requests. Origin checks are not authentication. Review harness capabilities and use OS/container isolation and least privilege. See [Security](security.md).
