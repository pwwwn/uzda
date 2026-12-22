# Quickstart

## Requirements

Install rustup and use the toolchain pinned in `rust-toolchain.toml` (Rust 1.99.0). Uzda does not start a model provider. The example manifest points to an OpenAI-compatible endpoint at `http://127.0.0.1:9931/v1` and uses model ID `default`; configure a compatible provider before running it.

## Build and run

From the Uzda repository root:

```sh
cargo build --locked
cargo run -- validate examples/chat/harness.yaml
cargo run -- run examples/chat/harness.yaml --query 'What is the capital of Latvia?'
cargo run -- chat examples/chat/harness.yaml
```

`run` streams answer text to stdout. If `--query` is omitted and stdin is piped, Uzda reads the query from stdin. `--query -` also reads stdin. Check the process exit status: text already streamed is not retracted if a later operation fails.

## Configure the provider

Edit the example's model profile in `examples/chat/harness.yaml`:

```yaml
models:
  - name: default
    url: http://127.0.0.1:9931/v1
    id: default
    params: {temperature: 0, reasoning: false}
```

Set `url`, `id`, and supported generation parameters to match the provider. Provider compatibility varies; Uzda expects streaming Chat Completions behavior, including the provider's stream terminator.

## Next steps

- Read [Harness manifest](harness-manifest.md) to add stages and tools.
- Use [CLI and chat](cli-and-chat.md) for interactive controls and script mode.
- See [Traces and debugging](traces-and-debugging.md) to locate and inspect run traces.
