# Intelligent Search arena

An agent searches an enterprise document corpus with access restrictions, conflicting versions, and missing evidence. Ryskat compares the prompt variants, Uzda records their runs, and Zhereb builds a YAML benchmark from answers that passed.

## Arena

The fictional corpus contains three tasks: resolving an effective policy version, answering a restricted incident question, and abstaining when deletion evidence is absent. Two base harnesses (`strict` and `adversarial`), five temperatures, and three research prompts form a **2 × 5 × 3 = 30 candidate** grid. The `screen` stage evaluates inexpensive deterministic metrics over five trials, gates on mean exact-match ≥ 0.3, and keeps three candidates. At the `final` boundary, a bounded smith proposes one prompt variant per survivor; the three parents remain as controls. Final evaluation compares up to six evolved/control candidates plus two original harness baselines using a judge score, alongside exact match and a local citation probe. The arena configuration, rather than manually maintained run/call budgets, determines the evaluation workload. Its `policy.sample: 12` reproducibly screens twelve candidates with seed `42`; `policy.promote: better` also evaluates each original harness as a baseline in the final stage. If the selected candidate beats its corresponding baseline on the primary metric and passes the stage gates, Ryskat writes a promotion artifact under `promoted/<harness>/` without modifying source files. Omit `policy` to evaluate all thirty candidates without promotion.

```sh
cargo build --workspace --locked
target/debug/ryskat validate examples/intelligent-search/arena.yaml
target/debug/ryskat run examples/intelligent-search/arena.yaml
```

The candidate, judge, and smith harnesses use a local OpenAI-compatible endpoint and model `default`. In [`arena.yaml`](arena.yaml), sweep dimensions use harness paths as keys and lists of values as choices. The `screen` stage selects deterministic metrics and uses `gates` to require `exact >= 0.3`. The `final` stage invokes `prompt_mutator` between rounds, treats the parent prompts as controls, then ranks with `answer_quality` as the primary metric. A judge returns exactly one finite JSON number on a consistent, judge-defined scale; higher values rank better, with no fixed numeric range. Its metric uses the same name as the judge. Add another judge and same-named metric to collect another independent score. The `citations` probe emits a numeric citation-gap metric while retaining extracted IDs in its saved JSON artifact.

On a terminal, Ryskat redraws a single compact progress line with the candidate number and active dataset (for example, `№4 on search`); it uses color only for semantic emphasis and disables it for redirected output or `NO_COLOR`. Each stage emits an append-only `eval: |` scalar: the header is written when evaluation starts and one candidate row is appended immediately after that candidate finishes. The stage header comment gives the number of candidates in the round. Redirect stdout to capture the YAML tables. Read `best.yaml` and `report.md` for structured results. `Ctrl+C` skips the current round without eliminating candidates; the next round retains the same pool. Press `Ctrl+C` twice within a second to stop the run. The selected policy is saved as `policy.yaml` in the run directory.

Stages can choose a subset of globally declared metrics with `metrics`; if omitted, all declared metrics are evaluated. Dataset selection is uniform across metrics and uses every declared dataset. The screen uses `exact`, `single_line`, `concise`, and `wall`; final adds the LLM judge metric `answer_quality` and numeric probe metric `citation_gap`. Exact-match and judge scores are averaged across tasks and trials; other metrics use their configured aggregation behavior. Token counts are available but intentionally omitted. `datasets` and `metrics` are the only required top-level settings. With no `policy.sample`, every candidate is evaluated. An optional `policy.sample` chooses a reproducible subset using `policy.seed`; this saves work but does not establish that an untested candidate would rank worse. `policy.promote: better` adds an unmodified baseline run in the final stage and writes an artifact only when the selected candidate beats its matching baseline on the primary metric and passes gates; source harness files are never overwritten. Per-process timeouts still protect against stuck harness runs. When stages are omitted, Ryskat creates one stage retaining the best candidate. Agent execution uses `harnesses`; offline replay uses `traces` instead.

Runs are stored under `ryskat/runs/` in the shared state root (`UZDA_STATE_DIR`, an existing `~/.uzda`, or `./.uzda`, in that order). Open these files inside the run directory:

- `report.md` and `best.yaml` for the ranking and winner; `policy.yaml` records the sampling and promotion policy, and `promoted/<harness>/` contains any candidate that beat its measured baseline.
- `candidates/<candidate>/harness.yaml` for the evaluated prompt and parameters. Smith-created candidates include their parent and patch response in `origin.yaml` and `smith.json`; the latter also records the bounded previous-round comparison input and smith trace.
- `results/<candidate>/<dataset>/<task>/trial-1/trace.yaml` for first-round agent actions. `metric.yaml` records task-level checks and errors; `usage.yaml` records execution status. Repeated trials use `trial-2`, `trial-3`, and so on. Final-stage results are stored under `rounds/final/results/`; judge responses and probe stdout/stderr are persisted beside each task trial. Accepted and rejected smith outcomes are recorded under the child candidate directory.

## Replay saved traces without launching an agent

[`trace-replay/arena.yaml`](trace-replay/arena.yaml) evaluates the checked-in [`trace-replay/records.yaml`](trace-replay/records.yaml) without launching an agent. A replay arena declares `traces`, a dataset, and metrics; each trace candidate points to records with `task`, optional `dataset` (omitted for a single-dataset arena), and `conversation`. Ryskat takes the last assistant message as the answer and evaluates it without invoking Uzda or a model provider.

```sh
cargo run --bin ryskat -- validate examples/intelligent-search/trace-replay/arena.yaml
cargo run --bin ryskat -- run examples/intelligent-search/trace-replay/arena.yaml
```

## Build a benchmark from results

After a completed arena run, build a benchmark from its result directory without rerunning the provider:

```sh
python3 examples/intelligent-search/zhereb/scripts/build_from_results.py \
  --zhereb target/debug/zhereb \
  /path/to/state/ryskat/runs/RUN_ID /path/to/state/ryskat/runs/RUN_ID/benchmark
```

Pass the directory containing `report.md`. This step requires Python 3.9+ and Mike Farah `yq` v4. Open `reference.yaml` and `holdout.yaml` in the new output directory; each is a flat list of maps. If no task passed in one of the two stable splits, the build fails rather than moving tasks between splits. See [`ZHEREB_BENCHMARK.md`](ZHEREB_BENCHMARK.md) for the offline check and the row format.

## Train a small adapter through Zhereb

The separate [`zhereb/training-manifest.yaml`](zhereb/training-manifest.yaml) demonstrates the complete path from the checked-in trace batch to an adapter artifact. Its two `exec` stages invoke the transform and training commands declared in the manifest. [`zhereb/smith-manifest.yaml`](zhereb/smith-manifest.yaml) shows the alternative LLM-assisted route: its smith receives each trace record and an output schema, then emits one validated training example. Unlike the deterministic script transform, this route invokes the configured model once per accepted input record.

```sh
UZDA_STATE_DIR=/tmp/uzda-zhereb-state \
  target/debug/zhereb plan examples/intelligent-search/zhereb/training-manifest.yaml
UZDA_STATE_DIR=/tmp/uzda-zhereb-state \
  target/debug/zhereb build examples/intelligent-search/zhereb/training-manifest.yaml
python3 examples/intelligent-search/zhereb/scripts/test_training_pipeline.py target/debug/zhereb
```

The exported artifact is `.uzda/exports/intelligent-search-adapter` relative to the manifest's workspace. It contains `adapter.json`, `metrics.yaml`, and a marker proving that the training stage ran. The adapter is intentionally a small, deterministic byte-linear model implemented with the Python standard library: it is a real fitted artifact for offline examples, not a LoRA/Transformers model. Use a model-specific training script and dependencies in a separate manifest when producing a production adapter.
