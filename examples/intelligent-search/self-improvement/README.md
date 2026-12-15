# Self-improvement experiment

This arena runs a bounded, three-generation prompt-improvement loop against the local search corpus. It uses no sweeps and no deterministic `calc` metrics: the only selection signals are LLM judges. Every round uses both `quality` and `evidence` judges; evidence breaks ties. The last round increases the trial count to three. Every generation retains one candidate, lets the smith produce one child, then evaluates both parent and child. The final review includes three trials and compares the survivors against the untouched source harness via `policy.promote: better`. This is not a holdout: it reuses the same three tasks.

Run from the workspace root after starting the OpenAI-compatible provider configured in the harnesses:

```sh
cargo run --bin ryskat -- validate examples/intelligent-search/self-improvement/arena.yaml
cargo run --bin ryskat -- run examples/intelligent-search/self-improvement/arena.yaml
```

Inspect the printed run path, then examine `report.md`, `best.yaml`, `rounds/*/results/`, candidate `smith.json`, and `promoted/strict/promotion.yaml`. Judges and smith traces are stored with the run artifacts. The source harness is never overwritten.

Interpret this as an exploratory single-model experiment, not evidence of general improvement. Repeated trials only sample model/judge variance; both judges use the same provider and may share biases. `quality` also sees the expected answer, so it is a weak proxy for real-world generalization. Check task-level paired scores and traces for regressions and judge exploitation. Promotion uses `quality` as the primary score and `evidence` as its tie-breaker. For a stronger claim, reserve unseen tasks and evaluate the final candidate against the original on that holdout with a separately configured judge/provider. Re-running this arena starts again from the checked-in parent; generations are not automatically carried across separate CLI invocations.

## Observed run

A preliminary live run against the configured local provider (`386877-1797339185788056946Z`) used `quality` alone in the first generations and both judges in the final review. Its smith child added an instruction to ignore error/404 pages. In the final three-trial review, the child scored `10.00` on both judges; the original candidate scored `8.75` on `quality` and `8.57` on `evidence`, while the separately re-evaluated baseline scored `10.00` on both. Promotion correctly did not occur because the child did not beat the paired baseline. Earlier parent evaluations also ranged from `10.00` to `8.75`, so the apparent child advantage is consistent with judge/agent variance rather than proven improvement. The parent remained selected on tied intermediate rounds, which means later mutations did not constitute a genuinely cumulative lineage. That run also exposed duplicate child IDs across stages; the candidate ID now includes the stage name.

A subsequent run using both judges at every stage (`388175-1797340060320541347Z`) failed at baseline: the provider returned `model_down`, and a judge trial hit `turn_limit`, leaving no eligible candidate. Thus live-provider reliability is itself a blocker. The current two-judge-per-stage configuration has been validated but has not completed an end-to-end live run. Neither run establishes self-improvement; this small corpus, noisy same-provider judges, and intermittent provider failures need to be addressed before drawing a quality conclusion.
