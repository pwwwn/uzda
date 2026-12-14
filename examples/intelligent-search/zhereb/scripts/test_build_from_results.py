"""Offline integration test; pass a directory containing ryskati and zhereb."""

from collections import Counter
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from textwrap import dedent

from build_from_results import EXAMPLE, collect_rows, load_yaml


# Ryskati still runs its real arena, evaluates answers, and writes the result tree.
# Only its provider-facing child is replaced. Use Uzda's on-disk event syntax.
FAKE_UZDA = dedent('''\
    #!/usr/bin/env python3
    import json, os, sys
    from pathlib import Path
    assert sys.argv[1] == "run" and sys.argv[3:] == ["--json", "--quiet"]
    candidate = Path(sys.argv[2]).parent.name
    with Path(os.environ["FIXTURE_CALLS"]).open("a", encoding="utf-8") as log:
        print(candidate, file=log)
    prompt = sys.stdin.read()
    if candidate == "strict.temperature-0_2.prompt-2":
        print(json.dumps({"ok": False, "reason": "provider_error"}))
        sys.exit(1)
    if "incident 4421" in prompt:
        answer = "184; eu-west; worker rollback [inc-4421]"
    elif "deleted in June" in prompt:
        answer = "ABSTAIN [fin-302]"
    else:
        answer = "14 days [pol-017-v2]"
    if candidate == "strict.temperature-0_2.prompt-1":
        answer = "Wrong answer"
    trace = Path(os.environ["UZDA_TRACE_DIR"]) / "mock.yaml"
    trace.write_text(
        "- user: " + json.dumps(prompt) + "\\n"
        "- tool:\\n    search_documents:\\n      args: {}\\n      ok: true\\n      output: mock\\n"
        "- model: |2\\n    " + answer, encoding="utf-8"
    )
    print(json.dumps({"ok": True, "trace_id": "mock", "answer": answer, "steps": 2}))
    ''')


def verify(bin_dir, root):
    fake = root / "fake-uzda"
    fake.write_text(FAKE_UZDA, encoding="utf-8")
    fake.chmod(0o700)
    state = root / ".uzda"
    env = {
        **os.environ,
        "UZDA_STATE_DIR": str(state),
        "UZDA_BIN": str(fake),
        "FIXTURE_CALLS": str(root / "calls.txt"),
        "PROVIDER_URL": "http://unused.invalid/v1",
        "PROVIDER_MODEL": "default",
    }
    lab = EXAMPLE.parent
    summary = root / "run.yaml"
    with summary.open("w", encoding="utf-8") as stdout:
        subprocess.run([bin_dir / "ryskati", "run", lab / "arena.yaml"],
                       env=env, stdout=stdout, check=True)
    (run,) = (state / "ryskati/runs").iterdir()
    output_text = summary.read_text(encoding="utf-8")
    summary_data = load_yaml(summary)
    legend = [line.split() for line in summary_data["candidates"].splitlines()]
    assert legend[0] == ["№", "harness", "prompt", "temperature"]
    assert {row[-1] for row in legend[1:]} == {"0.0", "0.2"}
    assert len(legend) == 13
    screen, final = summary_data["stages"]
    assert [screen["stage"], final["stage"]] == ["screen", "final"]
    screen_rows = [line.split() for line in screen["table"].splitlines()[1:]]
    final_rows = [line.split() for line in final["table"].splitlines()[1:]]
    assert [row[0] for row in screen_rows] == [str(n) for n in range(1, 13)]
    assert {row[0] for row in final_rows} == {row[0] for row in screen_rows if row[-1] == "advanced"}
    assert len(final_rows) == 3
    assert "# runs: 45/45" in output_text
    assert "\x1b[" not in output_text
    best = load_yaml(run / "best.yaml")
    candidates = best["candidates"]
    assert len(candidates) == 12
    assert {candidate["name"] for candidate in candidates if not candidate["eligible"]} == {
        "strict.temperature-0_2.prompt-1", "strict.temperature-0_2.prompt-2",
    }
    assert best["winner"] in {candidate["name"] for candidate in candidates if candidate["eligible"]}
    first_round = {path.name for path in (run / "results").iterdir()}
    final_round = {path.name for path in (run / "rounds/final/results").iterdir()}
    calls = (root / "calls.txt").read_text().splitlines()
    assert Counter(calls[:36]) == {candidate: 3 for candidate in first_round}
    assert Counter(calls[36:]) == {candidate: 3 for candidate in final_round}
    assert len(final_round) == 3 and final_round < first_round
    assert best["winner"] in final_round
    assert all(candidate["stage"] == ("final" if candidate["name"] in final_round else "screen")
               for candidate in candidates)
    assert len(list(run.glob("results/*/search/*/metric.yaml"))) == 36
    rows = collect_rows(run)
    assert len(rows) == 30
    assert {row["candidate"] for row in rows} == {
        candidate["name"] for candidate in candidates if candidate["eligible"]
    }
    adapter = EXAMPLE / "scripts/build_from_results.py"
    output = run / "benchmark"
    command = [sys.executable, adapter, "--zhereb", bin_dir / "zhereb", run]
    subprocess.run([*command, output], env=env, check=True)
    reference, holdout = [load_yaml(output / filename)
                          for filename in ("reference.yaml", "holdout.yaml")]
    assert reference and holdout and len(reference) + len(holdout) == 3
    assert {row["task"] for row in reference}.isdisjoint(row["task"] for row in holdout)
    tasks = {task["name"]: task for task in load_yaml(lab / "tasks.yaml")}
    for row in reference + holdout:
        task = tasks[row["task"]]
        assert row["dataset"] == "search"
        assert row["run"] == run.name
        assert row["candidate"] == "adversarial.temperature-0_0.prompt-1"
        assert row["prompt_hash"] == "sha256:" + hashlib.sha256(task["input"].encode()).hexdigest()
        assert row["expected"] == task["expected"]
        assert row["conversation"] == [
            {"role": "user", "content": task["input"]},
            {"role": "assistant", "content": task["expected"]},
        ]
    metadata = json.loads((output / "benchmark.json").read_text())
    assert (metadata["format"], metadata["reference"], metadata["holdout"]) == (
        "yaml", "reference.yaml", "holdout.yaml"
    )
    second = root / "second"
    subprocess.run([*command, second], env=env, check=True)
    assert {p.name: p.read_bytes() for p in second.iterdir()} == {
        p.name: p.read_bytes() for p in output.iterdir()
    }
    assert not (state / "zhereb").exists()

    metric = next(run.glob("results/adversarial.temperature-0_0.prompt-1/search/*/metric.yaml"))
    original = metric.read_bytes()
    record = load_yaml(metric)
    checks = record["checks"]
    for invalid in ({}, {**checks, "wall": True}, {**checks, "exact": False},
                    {**checks, "exact": 1}):
        metric.write_text(json.dumps({**record, "checks": invalid}), encoding="utf-8")
        assert len(collect_rows(run)) == len(rows) - 1
    metric.write_bytes(original)

    # A missing trace on an otherwise passing result must fail, not silently
    # substitute the fixture or publish a partial benchmark.
    (metric.parent / "trace.yaml").unlink()
    broken = root / "broken"
    result = subprocess.run(
        [*command, broken], env=env, capture_output=True, text=True, check=False
    )
    assert result.returncode and "trace.yaml" in result.stderr and not broken.exists()

    # Preserve the fixture workflow, but run it against a disposable layout.
    staged_lab = root / "examples/intelligent-search"
    shutil.copytree(EXAMPLE, staged_lab / "zhereb")
    shutil.copytree(lab / "traces", staged_lab / "traces")
    subprocess.run([bin_dir / "zhereb", "build", staged_lab / "zhereb/manifest.yaml"],
                   env={**env, "UZDA_STATE_DIR": str(root / "fixture-state")}, check=True)
    fixture = root / ".uzda/exports/intelligent-search-benchmark"
    for name, split in (("reference.yaml", reference), ("holdout.yaml", holdout)):
        assert {row["task"] for row in load_yaml(fixture / name)} == {row["task"] for row in split}
    print(f"Offline benchmark verified: {len(reference)} reference, {len(holdout)} holdout, fixture OK")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="intelligent-search-test-") as temporary:
        verify(Path(sys.argv[1]).resolve(), Path(temporary))
