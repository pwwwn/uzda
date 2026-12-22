# Uzda

Uzda is an agent runtime. It reads a YAML harness manifest, calls OpenAI-compatible
model APIs, runs the command and HTTP tools the manifest declares, and writes YAML
traces of what happened.

## Start here

- [Overview](overview.html) — how a run flows: manifest, stages, tools, trace.
- [Quickstart](quickstart.html) — build, validate, and run the chat example.
- [Harness manifest](harness-manifest.html) — every manifest section, field by field.
- [CLI and chat](cli-and-chat.html) — commands, interactive keys, and script mode.
- [HTTP API](http-api.html) — run and session endpoints, passthrough proxy.
- [MCP](mcp.html) — expose local harness tools over MCP transports.
- [Traces and debugging](traces-and-debugging.html) — where traces live and how to read them.
- [Security](security.html) — trust boundaries and what is not sandboxed.
- [Examples](examples.html) — chat, mood, and file-sorter harnesses.
- [Development](development.html) — build, test, and repository layout.

## What Uzda is not

- It is not a model trainer, and it does not load or change model weights.
- It does not start a model provider; point a harness at a provider you run.
- It does not sandbox command tools; they run with the Uzda process's OS permissions.
- It does not guarantee that traces are clean training data.

## Related projects

Uzda is developed alongside separate executables, each in its own repository:
[Ryskat](https://github.com/pwwwn/ryskat) evaluates harness candidates,
[Zhereb](https://github.com/pwwwn/zhereb) builds artifacts from declared sources, and
[Manezh](https://github.com/pwwwn/manezh) is for observability. Uzda does not link their code.

## Status

The project is pre-release. This documentation describes the current source tree, not a
compatibility promise. Uzda is released under the MIT license.
