# Automatic Sorter Improvement with Ryskat

`run_improvement.py` runs Ryskat on read-only archive-audit and single-document analysis scenarios. Ryskat scores the current prompt, asks a smith to make one bounded change, then compares the candidate with the baseline on the same tasks and repeated trials.

```sh
python3 examples/file-sorter/self-improvement/run_improvement.py /path/to/document-archive
```

The script updates the source prompt in `../prompts/agent_system.md` and seed harness in `harnesses/agent.yaml` only after validating Ryskat reports: the winner must be the smith child, it must be `eligible`, all tasks and trials must succeed, the promotion artifact must match the selected candidate harness, and the gain must meet `--min-improvement` (0.25 points by default). A `promoted/sorter/harness.yaml` file alone is not proof of improvement. If results are incomplete, the model fails, improvement is absent, or the harness is invalid, the active version remains unchanged. A timestamped backup is created before replacement; paired prompt/harness replacement is rolled back on error. `runs/<run-id>.promotion.json` records hashes and the artifact path. Concurrent runs are locked out.

Ryskat stores full reports, traces, the candidate, judge feedback, and smith mutation under `$UZDA_STATE_DIR/ryskat/runs/` or `~/.uzda/ryskat/runs/`. Set `UZDA_STATE_DIR` to direct state elsewhere.

## Limits

- Automatic improvement applies to the **sorter prompt**, not Ryskat source code. The agent does not rewrite executable Ryskat code. The loop runs only when invoked above; no schedule is configured.
- The judge uses the same model, so comparison is automated but is not independent proof of improvement. Review Ryskat `report.md`, `best.yaml`, `smith.json`, and traces.
- The test archive is read through a bounded sample; files are not moved. The script creates and removes a temporary `tasks.runtime.yaml`.
- Requires Cargo/Ryskat, Uzda, a working OpenAI-compatible endpoint, and `yq` v4.
- On promotion, the active prompt changes automatically; the previous version is retained beside it as `.bak-<UTC timestamp>`.
