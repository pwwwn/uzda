# Overview

Uzda runs model-backed agent harnesses. A harness declares model profiles, prompts, optional messages and skills, executable command tools, native HTTP request tools, stages, and run budgets.

## Runtime flow

1. Uzda loads and validates a YAML manifest.
2. A run starts at the first declared stage. Stages select prompts, tools, history policy, and optional model profile.
3. Uzda sends requests to an OpenAI-compatible provider and dispatches only tools available to the active stage.
4. Stage transitions are exposed to the model as `transfer_to_<stage>` calls; the model is not forced to use them.
5. Uzda records execution data in a YAML trace.

A model-backed `run` or `chat` harness requires a model profile with a provider URL. MCP can load a tools-only harness without a provider URL.

## What Uzda is not

- It is not a model trainer and does not modify or load model weight files.
- It does not start a model provider.
- It does not sandbox command tools; commands run with the Uzda process's OS permissions.
- It does not guarantee that traces are clean training data.
- It does not link Ryskat, Zhereb, or Manezh as libraries.

## Main interfaces

- `uzda run` executes one request; `uzda chat` provides an interactive Unix-terminal session.
- `uzda validate` checks a manifest.
- `uzda serve` exposes the HTTP run/session API or, with `--passthrough`, a separate Chat Completions proxy.
- `uzda mcp` exposes local harness tools through one explicitly selected MCP transport.

See [Quickstart](quickstart.md), [Harness manifest](harness-manifest.md), [HTTP API](http-api.md), and [MCP](mcp.md).
