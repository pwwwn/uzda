"""Assemble a Zhereb benchmark from one completed Ryskati run."""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

EXAMPLE = Path(__file__).resolve().parents[1]
BOOLEAN_CALCS = {"exact_normal", "single_line", "length_max"}


def load_yaml(path):
    result = subprocess.run(
        ["yq", "-M", "-o=json", ".", str(path)],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode:
        raise ValueError(f"{path}: {result.stderr.strip()}")
    # json.loads also rejects files containing multiple YAML documents.
    try:
        return json.loads(result.stdout)
    except ValueError as exc:
        raise ValueError(f"{path}: expected one YAML document") from exc


def load_mapping(path):
    value = load_yaml(path)
    if not isinstance(value, dict):
        raise TypeError(f"{path}: expected a YAML mapping")
    return value


def nonblank(value):
    return isinstance(value, str) and bool(value.strip())


def trace_prompt(path):
    events = load_yaml(path)
    if not isinstance(events, list) or not events or any(
        not isinstance(event, dict) or len(event) != 1 for event in events
    ):
        raise ValueError(f"{path}: expected a nonempty Uzda event sequence")
    users = [event["user"] for event in events if "user" in event]
    if len(users) != 1:
        raise ValueError(f"{path}: expected one user event for a Ryskati task")
    prompt = users[0]
    if isinstance(prompt, dict):
        prompt = prompt.get("text")
    if not isinstance(prompt, str):
        raise TypeError(f"{path}: user prompt must be text")
    if not nonblank(prompt) or not any(nonblank(event.get("model")) for event in events):
        raise ValueError(f"{path}: missing user prompt or model response")
    return prompt


def collect_rows(run_dir):
    results = run_dir / "results"
    if not results.is_dir():
        raise ValueError(f"{results}: expected a Ryskati results directory")
    required_checks = {
        metric["name"] for metric in load_mapping(EXAMPLE.parent / "arena.yaml")["metrics"]
        if metric["calc"] in BOOLEAN_CALCS
    }
    rows = []
    usage_files = sorted(results.glob("*/*/*/usage.yaml"))
    usage_files += sorted(results.glob("*/*/*/*/usage.yaml"))
    for usage_file in usage_files:
        directory = usage_file.parent
        usage = load_mapping(usage_file)
        if usage.get("status") in ("failed", "timeout"):
            continue
        if usage.get("status") != "ok":
            raise ValueError(f"{directory}: unknown usage status")
        metric = load_mapping(directory / "metric.yaml")
        checks = metric.get("checks")
        if (not isinstance(checks, dict) or checks.keys() != required_checks
                or any(value is not True for value in checks.values())
                or "error" not in metric or metric["error"] is not None):
            continue
        parts = directory.relative_to(results).parts
        if len(parts) == 3:
            candidate, dataset, task = parts
        elif len(parts) == 4 and parts[3].startswith("trial-"):
            candidate, dataset, task, _trial = parts
        else:
            raise ValueError(f"{directory}: unexpected result path")
        if any(metric.get(key) != value for key, value in
               (("candidate", candidate), ("dataset", dataset), ("task", task))):
            raise ValueError(f"{directory}: metric candidate, dataset or task does not match its path")
        answer, expected = metric.get("actual"), metric.get("expected")
        if not nonblank(answer) or not nonblank(expected) or answer != usage.get("answer"):
            raise ValueError(f"{directory}: missing or inconsistent scored answer/reference")
        prompt = trace_prompt(directory / "trace.yaml")
        rows.append({
            "dataset": dataset,
            "task": task,
            "prompt_hash": "sha256:" + hashlib.sha256(prompt.encode("utf-8")).hexdigest(),
            "run": run_dir.name,
            "candidate": candidate,
            "expected": expected,
            "conversation": [
                {"role": "user", "content": prompt},
                {"role": "assistant", "content": answer},
            ],
        })
    if not rows:
        raise ValueError(f"{results}: no successful, passing results with traces")
    return rows


def build(run_dir, output, zhereb):
    if output.exists():
        raise ValueError(f"{output}: output must not exist")
    repo = EXAMPLE.parents[2]
    if output.is_relative_to(repo / "examples"):
        raise ValueError("choose an output outside examples")
    rows = collect_rows(run_dir)
    with tempfile.TemporaryDirectory(prefix="intelligent-search-") as temporary:
        root = Path(temporary)
        shutil.copyfile(EXAMPLE / "results-manifest.yaml", root / "manifest.yaml")
        (root / "scripts").mkdir()
        shutil.copyfile(EXAMPLE / "scripts/package_benchmark.py", root / "scripts/package_benchmark.py")
        # JSON array syntax is valid YAML; Zhereb emits block YAML for the exported splits.
        (root / "runs.yaml").write_text(json.dumps(rows, ensure_ascii=False) + "\n", encoding="utf-8")
        subprocess.run(
            [zhereb, "build", str(root / "manifest.yaml")], cwd=root, check=True,
            env={**os.environ, "UZDA_STATE_DIR": str(root / "state")},
        )
        shutil.copytree(root / "benchmark", output)
    print(f"Assembled {output} from {len(rows)} passing result traces (before deduplication)")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_dir", type=Path, help="Ryskati runs/<run-id> directory")
    parser.add_argument("output", type=Path, help="new directory for the exported benchmark")
    parser.add_argument("--zhereb", default="zhereb", help="path to the Zhereb binary (default: PATH)")
    args = parser.parse_args()
    zhereb = shutil.which(args.zhereb)
    if not zhereb or not shutil.which("yq"):
        parser.error("requires a Zhereb binary and Mike Farah yq v4 on PATH")
    try:
        build(args.run_dir.resolve(), args.output.resolve(), str(Path(zhereb).resolve()))
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        print(f"benchmark: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
