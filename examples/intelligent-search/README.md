# Intelligent Search arena

An agent searches an enterprise document corpus with access restrictions, conflicting versions, and missing evidence. Ryskati compares the prompt variants, Uzda records their runs, and Zhereb builds a YAML benchmark from answers that passed.

## Arena

One fictional enterprise corpus, two base harnesses (`strict` and `adversarial`), two temperatures, and three research prompts produce **12 candidates**. Each candidate answers the three tasks in [`tasks.yaml`](tasks.yaml), for **36 task runs**. The arena sets a ceiling of 108 runs. The tasks involve conflicting document revisions, access restrictions, and questions with missing evidence.

```sh
cargo build --workspace --locked
target/debug/ryskati validate examples/intelligent-search/arena.yaml
target/debug/ryskati run examples/intelligent-search/arena.yaml
```

Both harnesses use `http://localhost:9931/v1` and model `default`. In [`arena.yaml`](arena.yaml), sweep dimensions use harness paths as keys and lists of values as choices. The `screen` round requires `exact >= 0.3` and keeps up to three candidates. The `final` round picks one from those survivors. Both rounds rank by `exact` first and use their own tie-break metrics.

The terminal starts with a numbered legend. Prompt choices use their one-based position in the sweep. Standings appear as candidates finish, with colors and a task progress bar on a terminal. Redirect stdout to capture plain text tables. Read `best.yaml` for structured results.

Runs are stored under `ryskati/runs/` in the shared state root (`UZDA_STATE_DIR`, an existing `~/.uzda`, or `./.uzda`, in that order). Open these files inside the run directory:

- `report.md` and `best.yaml` for the ranking and winner.
- `candidates/<candidate>/harness.yaml` for the evaluated prompt and parameters.
- `results/<candidate>/<dataset>/<task>/trace.yaml` for the agent's actions. The adjacent `metric.yaml` records task-level checks and `usage.yaml` records execution status.

## Build a benchmark from results

After a completed arena run, build a benchmark from its result directory without rerunning the provider:

```sh
python3 examples/intelligent-search/zhereb/scripts/build_from_results.py \
  --zhereb target/debug/zhereb \
  /path/to/state/ryskati/runs/RUN_ID /path/to/state/ryskati/runs/RUN_ID/benchmark
```

Pass the directory containing `report.md`. This step requires Python 3.9+ and Mike Farah `yq` v4. Open `reference.yaml` and `holdout.yaml` in the new output directory; each is a flat list of maps. If no task passed in one of the two stable splits, the build fails rather than moving tasks between splits. See [`ZHEREB_BENCHMARK.md`](ZHEREB_BENCHMARK.md) for the offline check and the row format.
