#!/usr/bin/env python3
"""Run Ryskat prompt evolution and deploy only a strictly promoted candidate."""
import argparse
import fcntl
import hashlib
import json
import math
import os
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sample_documents(collection: Path) -> list[Path]:
    supported = {".doc", ".docx", ".docm", ".pdf", ".xls", ".xlsx", ".xlsm", ".ppt", ".pptx", ".pptm", ".rtf"}
    excluded = {".build", "build", "dist", "runtime", "node_modules", "vendor", ".git", "__pycache__"}
    groups: dict[str, list[Path]] = {}
    for current, dirs, files in os.walk(collection, followlinks=False):
        dirs[:] = sorted(name for name in dirs if name not in excluded and not name.startswith("."))
        directory = Path(current)
        for name in sorted(files):
            path = directory / name
            if path.is_symlink() or name.startswith("~$") or name.lower() == "thumbs.db" or path.suffix.lower() not in supported:
                continue
            relative = path.relative_to(collection)
            group = relative.parts[0] if len(relative.parts) > 1 else "[root]"
            groups.setdefault(group, []).append(path)
    selected = []
    ordered_groups = sorted(groups, key=str.casefold)
    depth = 0
    while len(selected) < 6:
        added = False
        for group in ordered_groups:
            if depth < len(groups[group]):
                selected.append(groups[group][depth])
                added = True
                if len(selected) == 6:
                    break
        if not added:
            break
        depth += 1
    if not selected:
        raise RuntimeError(f"no supported regular document found in {collection}")
    return selected


def load_yaml(path: Path) -> Any:
    result = subprocess.run(
        ["yq", "-o=json", ".", str(path)],
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or f"could not parse {path}")
    return json.loads(result.stdout)


def eligible_promotion(best: dict, promotion: dict, arena: dict, run_root: Path, tasks_path: Path, run_id: str, margin: float) -> tuple[bool, str]:
    winner = best.get("winner")
    if not isinstance(winner, str):
        return False, "Ryskat selected no winner"
    if best.get("run_id") != run_id:
        return False, "best.yaml run ID does not match the current Ryskat run"


    harnesses = arena.get("harnesses", [])
    smiths = arena.get("smiths", [])
    final_stages = [stage for stage in arena.get("stages", []) if stage.get("smith")]
    if len(harnesses) != 1 or len(smiths) != 1 or len(final_stages) != 1:
        return False, "expected one seed harness, one smith and one smith stage"
    seed_name = harnesses[0]["name"]
    expected_prefix = f"{seed_name}-{final_stages[0]['stage']}-{smiths[0]['name']}-"
    if not winner.startswith(expected_prefix):
        return False, f"winner {winner!r} is not a child produced by {smiths[0]['name']}"
    if winner not in best.get("selected", []):
        return False, "winner is not in the selected candidate set"

    rows = best.get("candidates", [])
    row = next((item for item in rows if item.get("name") == winner), None)
    if not row or row.get("stage") != final_stages[0]["stage"] or row.get("eligible") is not True:
        return False, "smith child is missing, ineligible, or not evaluated in the final stage"

    metric_name = promotion.get("metric")
    score = row.get("metrics", {}).get(metric_name)
    promoted_score = promotion.get("score")
    baseline_score = promotion.get("baseline")
    if not isinstance(score, (int, float)) or not math.isfinite(score):
        return False, "winner score is missing or non-finite"
    if not isinstance(promoted_score, (int, float)) or not math.isfinite(promoted_score):
        return False, "promotion score is missing or non-finite"
    if not isinstance(baseline_score, (int, float)) or not math.isfinite(baseline_score):
        return False, "baseline score is missing or non-finite"
    score = float(score)
    promoted_score = float(promoted_score)
    baseline_score = float(baseline_score)
    if not math.isclose(score, promoted_score, rel_tol=0, abs_tol=1e-9):
        return False, "promotion score does not match the selected winner's score"
    if score < baseline_score + margin:
        return False, f"candidate gain is below the required margin ({score:g} vs {baseline_score:g}, margin {margin:g})"

    baseline = next((item for item in rows if item.get("name") == f"baseline-{seed_name}"), None)
    baseline_row_score = baseline.get("metrics", {}).get(metric_name) if baseline else None
    if not baseline or baseline.get("eligible") is not True or not isinstance(baseline_row_score, (int, float)):
        return False, "evaluated baseline is missing or ineligible"
    if not math.isclose(baseline_row_score, baseline_score, rel_tol=0, abs_tol=1e-9):
        return False, "promotion baseline does not match the evaluated baseline candidate"

    task_names = {task.get("name") for task in load_yaml(tasks_path)}
    datasets = [dataset for dataset in arena.get("datasets", []) if dataset.get("name") == "archive_tasks"]
    if len(datasets) != 1:
        return False, "expected exactly one archive evaluation dataset"
    dataset_name = datasets[0]["name"]
    feedback = row.get("judge_feedback", [])
    counts = {name: 0 for name in task_names}
    for result in feedback:
        task = result.get("task")
        result_score = result.get("score")
        if task not in counts or not isinstance(result_score, (int, float)) or not math.isfinite(result_score):
            return False, "candidate has an unknown task or a missing/non-finite task score"
        counts[task] += 1
    trials = final_stages[0].get("trials", 1)
    if not task_names or any(counts[name] != trials for name in task_names):
        return False, f"candidate has incomplete or duplicate task/trial results: {counts}, expected exactly {trials} per task"
    for task_name in task_names:
        for trial in range(1, trials + 1):
            result_dir = run_root / "rounds" / final_stages[0]["stage"] / "results" / winner / dataset_name / task_name / f"trial-{trial}"
            usage_path = result_dir / "usage.yaml"
            if not usage_path.is_file() or load_yaml(usage_path).get("status") != "ok":
                return False, f"candidate has missing or failed execution: {task_name}, trial {trial}"

    candidate_harness = run_root / "candidates" / winner / "harness.yaml"
    promoted_harness = run_root / "promoted" / str(promotion.get("harness")) / "harness.yaml"
    if promotion.get("harness") != seed_name or not candidate_harness.is_file() or not promoted_harness.is_file():
        return False, "promotion artifact does not point to the selected seed harness candidate"
    if load_yaml(candidate_harness) != load_yaml(promoted_harness):
        return False, "promoted harness differs from the selected smith-child harness"
    return True, f"eligible smith child {winner} scored {score:g} vs baseline {baseline_score:g}"


def sample_text(collection: Path) -> list[str]:
    excerpts = []
    for path in sample_documents(collection):
        result = subprocess.run(
            ["python3", str(Path(__file__).resolve().parents[1] / "bin/read_document.py"), str(path)],
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=40,
        )
        excerpt = " ".join(result.stdout.split())[:400] if result.returncode == 0 else "Text extraction failed"
        excerpts.append(f"- {path.relative_to(collection)}: {excerpt}")
    return excerpts


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("collection", help="archive root used for the read-only evaluation tasks")
    parser.add_argument("--repo", type=Path, help="repository root (auto-detected from this script by default)")
    parser.add_argument("--min-improvement", type=float, default=0.25, help="minimum judge-score gain over the evaluated baseline (default: 0.25)")
    args = parser.parse_args()
    if not math.isfinite(args.min_improvement) or args.min_improvement < 0:
        parser.error("--min-improvement must be a finite non-negative number")

    repo = (args.repo or Path(__file__).resolve().parents[3]).resolve()
    example = Path(__file__).resolve().parent
    sorter = example.parent
    collection = Path(args.collection).expanduser().resolve()
    if not collection.is_dir():
        parser.error(f"collection directory not found: {collection}")

    source_prompt = sorter / "prompts/agent_system.md"
    working_prompt = example / "harnesses/agent.yaml"
    tasks_path = example / "tasks.runtime.yaml"
    tasks_template = example / "tasks.yaml"
    lock_path = example / ".improvement.lock"
    report_dir = example / "runs"
    report_dir.mkdir(parents=True, exist_ok=True)
    if tasks_path.exists():
        parser.error(f"refusing to overwrite existing runtime task file: {tasks_path}")

    with lock_path.open("w", encoding="utf-8") as lock:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("another sorter self-improvement run is already active", file=sys.stderr)
            return 2

        tasks = tasks_template.read_text(encoding="utf-8")
        tasks = tasks.replace("__COLLECTION_ROOT__", str(collection))
        tasks = tasks.replace("__ARCHIVE_SAMPLE__", "\n    ".join(sample_text(collection)))
        tasks = tasks.replace("__SAMPLE_DOCUMENT__", str(sample_documents(collection)[0]))
        tasks_path.write_text(tasks, encoding="utf-8")
        source_before = sha256(source_prompt)
        sync_seed = subprocess.run(
            ["yq", "-i", '.prompts[] |= (select(.name == "organizer").text = strenv(NEW_PROMPT))', str(working_prompt)],
            env={**os.environ, "NEW_PROMPT": source_prompt.read_text(encoding="utf-8")},
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        if sync_seed.returncode:
            tasks_path.unlink(missing_ok=True)
            raise RuntimeError(sync_seed.stderr.strip() or "could not sync Ryskat baseline to active sorter prompt")
        working_before = sha256(working_prompt)

        validate = subprocess.run(
            ["cargo", "run", "--quiet", "--bin", "ryskat", "--", "validate", str(example / "arena.yaml")],
            cwd=repo,
            check=False,
        )
        if validate.returncode:
            tasks_path.unlink(missing_ok=True)
            return validate.returncode

        run = subprocess.run(
            ["cargo", "run", "--quiet", "--bin", "ryskat", "--", "run", str(example / "arena.yaml")],
            cwd=repo,
            env={**os.environ, "SORTER_COLLECTION_ROOT": str(collection)},
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        print(run.stdout, end="")
        run_id = None
        for line in run.stdout.splitlines():
            if "ryskat:" in line:
                run_id = line.rsplit("ryskat:", 1)[1].strip()

        state_value = os.environ.get("UZDA_STATE_DIR")
        if state_value:
            state_root = Path(state_value).expanduser()
        else:
            home_state = Path.home() / ".uzda"
            state_root = home_state if home_state.is_dir() else repo / ".uzda"
        if not state_root.is_absolute():
            state_root = (repo / state_root).resolve()
        promoted = state_root / "ryskat" / "runs" / str(run_id) / "promoted" / "sorter" / "harness.yaml" if run_id else None
        if run.returncode:
            tasks_path.unlink(missing_ok=True)
            print("Ryskat evaluation failed; active sorter prompt was not changed", file=sys.stderr)
            return run.returncode
        if promoted is None or not promoted.is_file():
            tasks_path.unlink(missing_ok=True)
            print("Ryskat found no strictly better candidate; active sorter prompt was not changed")
            return 0

        run_root = promoted.parents[2]
        try:
            best = load_yaml(run_root / "best.yaml")
            promotion = load_yaml(promoted.with_name("promotion.yaml"))
            arena = load_yaml(example / "arena.yaml")
            accepted, reason = eligible_promotion(
                best, promotion, arena, run_root, tasks_path, str(run_id), args.min_improvement
            )
        except Exception as error:
            tasks_path.unlink(missing_ok=True)
            print(f"Could not verify Ryskat promotion ({error}); active sorter prompt was not changed", file=sys.stderr)
            return 1
        if not accepted:
            tasks_path.unlink(missing_ok=True)
            print(f"Promotion rejected: {reason}; active sorter prompt was not changed")
            return 0
        print(f"Promotion checks passed: {reason}")

        candidate_tmp = working_prompt.with_suffix(".candidate.yaml")
        shutil.copyfile(promoted, candidate_tmp)
        extract = subprocess.run(
            ["yq", "-r", '.prompts[] | select(.name == "organizer") | .text', str(candidate_tmp)],
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            candidate = extract.stdout
            if extract.returncode or not candidate.strip() or candidate.startswith("null"):
                raise RuntimeError(extract.stderr.strip() or "promoted prompt is empty")

            # Update the canonical prompt and the Ryskat seed harness together;
            # the other tools and model configuration are preserved.
            prompt_tmp = source_prompt.with_suffix(".md.candidate")
            prompt_tmp.write_text(candidate, encoding="utf-8")
            backup = source_prompt.with_name(
                f"agent_system.md.bak-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
            )
            shutil.copy2(source_prompt, backup)

            update_working_tmp = working_prompt.with_suffix(".yaml.candidate")
            shutil.copy2(working_prompt, update_working_tmp)
            update_working = subprocess.run(
                ["yq", "-i", '.prompts[] |= (select(.name == "organizer").text = strenv(NEW_PROMPT))', str(update_working_tmp)],
                env={**os.environ, "NEW_PROMPT": candidate},
                check=False,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            if update_working.returncode:
                update_working_tmp.unlink(missing_ok=True)
                raise RuntimeError(update_working.stderr.strip())
            check_working = subprocess.run(
                ["cargo", "run", "--quiet", "--bin", "uzda", "--", "validate", str(update_working_tmp)],
                cwd=repo,
                check=False,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            if check_working.returncode:
                update_working_tmp.unlink(missing_ok=True)
                raise RuntimeError(check_working.stderr.strip() or "promoted harness validation failed")
            source_previous = source_prompt.with_suffix(".md.previous")
            working_previous = working_prompt.with_suffix(".yaml.previous")
            shutil.copy2(source_prompt, source_previous)
            shutil.copy2(working_prompt, working_previous)
            try:
                prompt_tmp.replace(source_prompt)
                update_working_tmp.replace(working_prompt)
            except Exception:
                source_previous.replace(source_prompt)
                working_previous.replace(working_prompt)
                raise
            finally:
                source_previous.unlink(missing_ok=True)
                working_previous.unlink(missing_ok=True)
            metadata = {
                "run_id": run_id,
                "promoted_harness": str(promoted),
                "old_prompt_sha256": source_before,
                "new_prompt_sha256": sha256(source_prompt),
                "working_harness_old_sha256": working_before,
                "backup": str(backup),
                "applied_at_utc": datetime.now(timezone.utc).isoformat(),
            }
            (report_dir / f"{run_id}.promotion.json").write_text(
                json.dumps(metadata, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
            )
            print(f"Promoted Ryskat candidate {run_id}; updated {source_prompt} and {working_prompt}")
        except Exception as error:
            candidate_tmp.unlink(missing_ok=True)
            print(f"promotion deployment failed: {error}", file=sys.stderr)
            return 1
        finally:
            candidate_tmp.unlink(missing_ok=True)
            tasks_path.unlink(missing_ok=True)
            source_prompt.with_suffix(".md.candidate").unlink(missing_ok=True)
            working_prompt.with_suffix(".yaml.candidate").unlink(missing_ok=True)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
