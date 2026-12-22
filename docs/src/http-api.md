# HTTP API

Run `uzda serve MANIFEST` for a single default harness or `uzda serve HARNESS_DIR` for a filename-based harness router. Router mode registers only top-level `*.yaml` and `*.yml` files, using each filename without its extension as the harness name; nested directories are not scanned. There is no implicit default harness in router mode.

## Run/session API

The server exposes:

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/health` | Health check |
| `GET` | `/harnesses` | Registered harness names and default |
| `POST` | `/run` | Start a session; response is an SSE event stream |
| `POST` | `/run/{trace_id}` | Resume a trace using its recorded harness |
| `GET` | `/trace/{trace_id}` | Read a trace |
| `GET` | `/dump/{trace_id}?at=N` | Prepare a model request from a trace prefix |
| `GET` | `/traces` | List traces |
| `GET` | `/events/{trace_id}?since=N` | Read live events while a trace is active |
| `POST` | `/say` | Add a message to a live session |
| `POST` | `/stop/{trace_id}` | Request cancellation |

Example request:

```json
{"harness":"chat","query":"Hello"}
```

For resume requests, an optional harness name must match the harness recorded in the trace. Event replay is bounded and available only while the trace is active. This API does not include the Manezh observer UI.

## Bind and authentication

Both server modes bind to loopback by default and refuse non-loopback addresses. Configuration:

| Variable | Purpose |
| --- | --- |
| `UZDA_ADDR` | Listen address; default `127.0.0.1:8080` |
| `UZDA_TOKEN` | Optional bearer token required by HTTP server requests |
| `UZDA_CORS_ORIGIN` | Additional allowed origin or `*` |
| `UZDA_API_KEY` | Bearer key sent to the model provider |
| `UZDA_TRACE_DIR` | Explicit trace directory |
| `UZDA_STATE_DIR` | State root; traces are stored in its `traces/` subdirectory |
| `HOME` | Fallback state root: existing `~/.uzda`, otherwise `.uzda` in the current directory |

A bearer token is not a substitute for network isolation. See [Security](security.md).

## OpenAI-compatible passthrough

`uzda serve --passthrough HARNESS_DIR` exposes a separate proxy surface:

- `POST /v1/chat/completions`
- `GET /v1/models`

Select a harness with `X-Uzda-Harness: NAME` or a top-level `harness` field in the JSON request; the field is removed before forwarding. Requests go to the selected provider, and the configured provider bearer key is applied. Client auth headers and cookies are not forwarded. Provider status, content type, compatible response headers, and streaming bytes are passed through. Each request creates a trace and returns `X-Uzda-Trace-Id`. Request JSON and bounded response status/chunks are recorded with credential-like request keys omitted. The implemented proxy surface is Chat Completions only.
