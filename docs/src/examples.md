# Examples

Examples are in the source repository under `examples/`. Run commands from the repository root unless stated otherwise.

## Chat

`examples/chat/harness.yaml` is a minimal model-backed harness. Validate and run it with:

```sh
cargo run -- validate examples/chat/harness.yaml
cargo run -- run examples/chat/harness.yaml --query 'What is the capital of Latvia?'
```

Configure its model profile for an available OpenAI-compatible provider first.

## Mood

`examples/mood/` demonstrates a multi-stage conversational harness with shared prompt files and linked stages. Its README documents provider requirements and commands. The configured endpoint must be available before running.

## File sorter

`examples/file-sorter/` demonstrates a command-tool workflow for inspecting and organizing a document archive. It requires Python 3, Poppler tools (`pdfinfo` and `pdftotext`), `office-oxide`, and a compatible provider. Collection inspection is intentionally bounded; the example is not a full content audit. Its move tool refuses overwrites and writes an undo journal.

Review scripts, schemas, and filesystem permissions before using it. A path schema is not an OS-level sandbox, and command tools inherit Uzda's permissions. See [Security](security.md).

## Evaluation

Ryskat is a separate repository for evaluating harness candidates. It is not a dependency of Uzda. The mood example README describes an optional comparative evaluation workflow; see [Ryskat](https://github.com/pwwwn/ryskat) for its current instructions.
