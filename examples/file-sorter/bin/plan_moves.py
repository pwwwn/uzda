#!/usr/bin/env python3
"""Validate and execute a reviewed JSON move plan with an undo journal."""
import json
import os
import shutil
import sys
from pathlib import Path


def main() -> int:
    if len(sys.argv) != 4 or sys.argv[1] not in {"plan", "apply"}:
        print("usage: plan_moves.py plan|apply ROOT MOVES_JSON", file=sys.stderr)
        return 2
    mode = sys.argv[1]
    root = Path(sys.argv[2]).expanduser().resolve()
    if not root.is_dir():
        print(f"not a directory: {root}", file=sys.stderr)
        return 2

    try:
        payload = json.loads(sys.argv[3])
    except json.JSONDecodeError as error:
        print(f"invalid JSON plan: {error}", file=sys.stderr)
        return 2
    if not isinstance(payload, dict) or set(payload) != {"root", "moves"}:
        print("plan must be an object with exactly root and moves", file=sys.stderr)
        return 2
    declared_root = Path(payload["root"]).expanduser().resolve()
    if declared_root != root:
        print("declared plan root does not match command root", file=sys.stderr)
        return 2
    plan = payload["moves"]
    if not isinstance(plan, list):
        print("moves must be a JSON array of {src,dest} objects", file=sys.stderr)
        return 2

    moves = []
    sources = set()
    destinations = set()
    for index, item in enumerate(plan):
        if not isinstance(item, dict) or set(item) != {"src", "dest"}:
            print(f"item {index}: expected exactly src and dest", file=sys.stderr)
            return 2
        source = Path(item["src"])
        destination = Path(item["dest"])
        if source.is_absolute() or destination.is_absolute() or ".." in source.parts or ".." in destination.parts:
            print(f"item {index}: paths must stay relative to the root and cannot use '..'", file=sys.stderr)
            return 2
        src = (root / source).resolve()
        dst = (root / destination).resolve()
        if root not in src.parents or root not in dst.parents:
            print(f"item {index}: root itself is not a valid source or destination", file=sys.stderr)
            return 2
        if src == dst:
            print(f"item {index}: source and destination are identical", file=sys.stderr)
            return 2
        if not src.is_file() or src.is_symlink():
            print(f"item {index}: source is missing or is a symlink: {source}", file=sys.stderr)
            return 2
        if src.name.startswith("~$") or src.name.lower() == "thumbs.db":
            print(f"item {index}: temporary/OS files cannot be moved: {source}", file=sys.stderr)
            return 2
        if src.suffix.lower() not in {
            ".doc", ".docx", ".docm", ".pdf", ".xls", ".xlsx", ".xlsm",
            ".ppt", ".pptx", ".pptm", ".rtf",
        }:
            print(f"item {index}: unsupported document type: {source}", file=sys.stderr)
            return 2
        src_rel = src.relative_to(root).as_posix()
        dst_rel = dst.relative_to(root).as_posix()
        if src_rel in sources or dst_rel in destinations:
            print(f"item {index}: duplicate source or destination in plan", file=sys.stderr)
            return 2
        if dst.exists():
            print(f"item {index}: destination already exists; refusing overwrite: {destination}", file=sys.stderr)
            return 2
        sources.add(src_rel)
        destinations.add(dst_rel)
        moves.append((src, dst, src_rel, dst_rel))

    # Disallow destination collisions with files that are themselves scheduled
    # to move; the caller should stage those in a separately reviewed plan.
    for _, dst, _, dst_rel in moves:
        if dst.exists() and dst_rel not in sources:
            print(f"destination exists: {dst_rel}", file=sys.stderr)
            return 2

    if mode == "plan":
        print(json.dumps([{"src": src, "dest": dst} for _, _, src, dst in moves], ensure_ascii=False, indent=2))
        print(f"VALID: {len(moves)} moves; no files changed", file=sys.stderr)
        return 0

    journal = root / ".uzda-sort-undo.json"
    if journal.exists():
        print(f"undo journal already exists; refusing to overwrite: {journal}", file=sys.stderr)
        return 2
    completed = []
    try:
        for src, dst, src_rel, dst_rel in moves:
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(src), str(dst))
            completed.append({"src": src_rel, "dest": dst_rel})
        journal.write_text(json.dumps(completed, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    except Exception as error:
        for move in reversed(completed):
            old, new = root / move["dest"], root / move["src"]
            old.rename(new)
        print(f"move failed; already completed moves were rolled back: {error}", file=sys.stderr)
        return 1
    print(f"APPLIED: {len(completed)} moves. Undo journal: {journal}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
