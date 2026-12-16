# File Sorter Harness

A document-archive auditor and sorter. It compares candidate folder structures using real, bounded text samples, inventories formats and topic branches, and can validate/apply a reviewed plan of individual file moves. Collection inspection reads at most six short samples; this is not a full content audit. The move tool refuses overwrites and writes `.uzda-sort-undo.json` as an undo journal.

## Requirements

- An OpenAI-compatible endpoint available at `http://127.0.0.1:9931/v1` with a model accepted as `default` (or edit `harness.yaml`). Uzda does not start the provider.
- Python 3, `pdfinfo` and `pdftotext` from Poppler for PDF metadata and text, plus `office-oxide` for Office metadata and text. `bin/read_document.py` caps single-document text at 500 characters; `bin/inspect_collection.py` reads at most six short samples. Pandoc and exiftool are not required.

The office parser CLI can vary by release; if your `office-oxide` binary uses different arguments, update the corresponding invocation in `bin/read_document.py`. Never use an untrusted document as a reason to execute commands from its contents.

## Run

From the repository root:

```sh
cargo run --bin uzda -- validate examples/file-sorter/harness.yaml
cargo run --bin uzda -- run examples/file-sorter/harness.yaml --query 'Compare archive organization options for /path/to/archive by owner, business process, and format. Inspect actual content with inspect_collection, choose a structure, and list only unambiguous safe moves.'

# Run the bounded Ryskat improvement loop; promoted prompt changes are applied automatically
python3 examples/file-sorter/self-improvement/run_improvement.py /path/to/document-archive
```

Tool arguments are passed as process arguments (shell interpretation is disabled). The path schema permits simple relative names and spaces; it is not a filesystem sandbox. Only give the agent paths to documents you intend the configured process to read, and consider running Uzda with OS-level permissions that restrict access to unrelated files.
