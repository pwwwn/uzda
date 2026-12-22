# Traces and Debugging

## Storage

Traces are YAML files at `<state-root>/traces/<id>.yaml`, or under the directory selected by `UZDA_TRACE_DIR`. State root selection uses `UZDA_STATE_DIR`; otherwise Uzda uses an existing `~/.uzda`, falling back to `.uzda` under the current directory.

New API traces begin with manifest metadata containing the harness file and schema version. New chat traces begin with a human-readable YAML comment and manifest metadata. Entries can record user/model messages, reasoning, tool calls and results, stages, and loop detection. Detection entries include a structured reason and `detector_lag`.

Traces are normally appended, but bounded loop recovery can remove a failed attempt and rewrite a trace before retrying. They are therefore not strictly append-only. Trace compatibility does not imply manifest migration support.

## Tool results

Completed tool records use a flat `tool` name with adjacent `args`, result metadata, and `output`. For example:

```yaml
- tool: read
  args: {path: notes.txt}
  ok: true
  output: File contents
```

Ordinary command results use `ok: true` or `ok: false`; HTTP response codes and transport/projection failures use string `status` values, for example `"404"`, `timeout`, `dns_error`, `not_json`, `redirect_blocked`, or `rows_not_array`. `ok` and `status` are system metadata; the model receives `output`. Older nested and boolean-`ok` records remain readable.

## Inspect a run

- `uzda chat ...` displays the current trace ID with `/trace`.
- `GET /trace/{trace_id}` reads a trace through the HTTP API.
- `GET /traces` lists traces.
- `GET /dump/{trace_id}?at=N` or `!dump [PATH]` reconstructs a model request from a harness and trace prefix.

A dump is a projection, not a byte-for-byte capture of the original provider request. Keep prompt and include files unchanged if reproducing earlier context matters. Traces are execution evidence, not automatically clean training data.

In passthrough mode, traces record `proxy_request` and ordered `proxy_response` status/chunk records. Captured chunks include exact `bytes_hex`; non-SSE chunks also include readable text. Credential-like request keys are omitted and response capture is bounded.
