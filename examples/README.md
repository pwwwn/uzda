# Uzda examples

These five manifests cover the supported runtime patterns. Set the top-level
`url` and a named `models` profile for an OpenAI-compatible streaming Chat
Completions provider.
`UZDA_API_KEY` supplies the bearer token.

```sh
cargo run -- chat examples/chat.yaml
cargo run -- serve examples/research.yaml
cargo run -- run examples/incident-response.yaml --query "Investigate the service"
```

| File | Use |
| --- | --- |
| `chat.yaml` | Minimal interactive conversation with stage-level generation parameters. |
| `research.yaml` | Read-only document investigation with bounded search and file reads. |
| `incident-response.yaml` | Safe operational diagnosis using explicit read-only commands. |
| `review-pipeline.yaml` | Planning, evidence gathering, and final review stages. |
| `writing-room.yaml` | Drafting and validation of a new document without overwriting files. |

Commands run with the permissions of the Uzda process and are not sandboxed.
Use these examples only in an environment where the configured commands and
input files are trusted.

A stage can select a named model profile and override its parameters with `params`:

```yaml
stages:
  - name: deterministic
    desc: Produce a stable structured result.
    params: {temperature: 0, top_p: 1, seed: 7}
```
