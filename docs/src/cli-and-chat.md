# CLI and Chat

## Commands

```text
uzda --version
uzda run [MANIFEST] [--query TEXT]
uzda chat [MANIFEST] [--query TEXT] [--resume TRACE_ID] [--text] [--no-color]
uzda validate [MANIFEST]
uzda serve [--passthrough] MANIFEST|HARNESS_DIR
uzda mcp (--stdio|--streamable-http|--http-sse|--http-json-rpc) [--addr ADDR] MANIFEST|HARNESS_DIR
```

A manifest argument may be omitted for `run`, `chat`, and `validate` where the implementation supports the default harness behavior. Consult `uzda --help` for the exact options of the installed build.

## `run`

`run` executes a request and streams answer text to stdout. If `--query` is omitted while stdin is piped, stdin supplies the query; `--query -` also reads stdin. Options include:

- `--quiet` hides tool output.
- `--verbose` prints stage and tool events.
- `--json` emits a completion summary.
- `--script` reads a JSON array of user turns while keeping one session alive.
- `--no-loop-recovery` disables bounded loop recovery, which is enabled by default.

Output already streamed is not retracted if a later tool call or error prevents completion. Use the exit status to determine success.

## `chat`

`chat` is an interactive Unix-terminal interface and requires `stty`. It is not available on Windows. Enter submits; Alt+Enter inserts a newline; Ctrl+G cancels the active turn; Ctrl+C cancels or exits. Built-in commands:

- `/new` creates a new trace.
- `/trace` displays the current trace ID.
- `/help` displays key bindings.
- `!include PATH` sends a local UTF-8 file as a user message.
- `!dump [PATH]` prints or saves the prepared model request.

Use `--resume TRACE_ID` to continue an existing trace. `--text` disables Markdown rendering. `--no-color` or `NO_COLOR=1` disables styling.

See [Traces and debugging](traces-and-debugging.md) for trace storage and request dumps.
