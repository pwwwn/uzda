# Build the Intelligent Search benchmark from Ryskati results

Use this workflow for an **existing, completed** Intelligent Search arena run. It does not run Uzda, Ryskati, or a provider. The fixture-only DAG at [`zhereb/manifest.yaml`](zhereb/manifest.yaml) uses the same split names but is not a fallback for missing result traces.

## Build

From the repository root, with Python 3.9+ and Mike Farah `yq` v4 on `PATH`:

```sh
cargo build --offline --locked -p zhereb
python3 examples/intelligent-search/zhereb/scripts/build_from_results.py \
  --zhereb target/debug/zhereb \
  /path/to/state/ryskati/runs/RUN_ID /tmp/intelligent-search-benchmark
```

Pass the run directory itself, not its `results/` subdirectory or `best.yaml`. Ryskati resolves its state root from `UZDA_STATE_DIR`, otherwise an existing `$HOME/.uzda`, otherwise the working directory's `.uzda`. Use a new output directory outside `examples/`, for instance `benchmark/` inside the selected run directory. Inputs are read-only; the generated source batch, staged manifest, Zhereb cache and intermediate artifacts live in a disposable workspace. Only the exported package is copied to your chosen destination. `UZDA_STATE_DIR` alone would **not** redirect a manifest's `to:` path, which Zhereb resolves relative to the manifest.

## Input and output contracts

For each `results/<candidate>/<dataset>/<task>/trial-N/` directory, the adapter requires `usage.yaml` with `status: ok` and `metric.yaml` with `error: null`. The adapter also accepts the legacy trial-less directory shape for older completed runs. The `checks` map must contain exactly the boolean metric names declared in [`arena.yaml`](arena.yaml) (`exact`, `single_line`, and `concise`), all set to `true`. A completed response can still fail evaluation; those rows are excluded, as are failed and timed-out executions. The adapter considers all candidates, not just the winner. For an eligible result, the metric identifiers must match the directory, and `usage.answer` and `metric.actual` must agree. A missing or malformed eligible trace or inconsistent scored answer stops the build.

`trace.yaml` is an Uzda YAML event sequence, not a Zhereb benchmark batch. The adapter extracts the single user prompt and checks that there is a model response. It uses the scored answer, not arbitrary intermediate model text, as the assistant message. It does not export tool outputs or reasoning. Exported rows still contain the original prompt, answer and reference, so review them before sharing.

Zhereb receives a flat YAML sequence, deduplicates on `(task, prompt_hash)` and keeps the first passing row in sorted candidate/dataset/task order. `prompt_hash` is SHA-256 of the UTF-8 user prompt as decoded from the trace, not a hash of the candidate harness. The split uses the task name and fixed `search-v1` salt, so prompt variants from one task cannot leak across splits. The 67/33 ratios are hash thresholds, not guaranteed row quotas; if either bucket is empty, the build fails rather than moving tasks or publishing an empty split.

The package contains `reference.yaml` and `holdout.yaml` (flat lists with `dataset`, `task`, `prompt_hash`, `run`, `candidate`, `expected`, and `conversation`), plus `benchmark.json`, the package index. The assistant message is the observed passing answer; `expected` is the arena reference.

## Verify offline

```sh
cargo build --offline --locked -p ryskati -p zhereb
python3 -B examples/intelligent-search/zhereb/scripts/test_build_from_results.py target/debug
python3 -B examples/intelligent-search/zhereb/scripts/test_build_from_results.py target/debug
```

The test exercises the real arena runner with a disposable `UZDA_BIN` stand-in that emits the existing child JSON and trace formats without a network call. It checks execution and metric failures, deduplication, task isolation, repeatability, missing traces, and the original fixture build. Both workflows are tested in temporary directories, not against shared state.
