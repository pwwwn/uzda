#!/usr/bin/env python3
"""Read-only inventory and bounded content samples for a document collection."""
import os
import subprocess
import sys
from collections import Counter, defaultdict
from pathlib import Path

EXTENSIONS = {
    ".doc", ".docx", ".docm", ".pdf", ".xls", ".xlsx", ".xlsm",
    ".ppt", ".pptx", ".pptm", ".rtf",
}
SKIP_DIRS = {
    ".build", "build", "dist", "runtime", "node_modules", "vendor",
    ".git", "__pycache__",
}
MAX_TOTAL_SAMPLES = 6
MAX_CHARS_PER_SAMPLE = 400
TIMEOUT = 30


def extract(path: Path) -> tuple[str, str]:
    if path.suffix.lower() == ".pdf":
        command = ["pdftotext", "-f", "1", "-l", "3", "-layout", str(path), "-"]
        parser = "pdftotext"
    else:
        command = ["office-oxide", "text", "--strict", str(path)]
        parser = "office-oxide"
    result = subprocess.run(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=TIMEOUT,
        check=False,
    )
    if result.returncode:
        detail = result.stderr.strip().splitlines()
        return "", f"{parser} exit {result.returncode}: {(detail[-1] if detail else 'unknown error')[:240]}"
    return " ".join(result.stdout.split()), ""


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: inspect_collection.py DIRECTORY", file=sys.stderr)
        return 2
    root = Path(sys.argv[1]).expanduser().resolve()
    if not root.is_dir():
        print(f"not a directory: {root}", file=sys.stderr)
        return 2

    groups: dict[str, list[Path]] = defaultdict(list)
    all_paths: list[Path] = []
    excluded_temporary = 0
    for current, dirs, files in os.walk(root, followlinks=False):
        dirs[:] = sorted(
            name for name in dirs
            if name not in SKIP_DIRS and not name.startswith(".")
        )
        directory = Path(current)
        for name in sorted(files):
            path = directory / name
            if path.is_symlink():
                continue
            if name.startswith("~$") or name.lower() == "thumbs.db":
                excluded_temporary += 1
                continue
            if path.suffix.lower() not in EXTENSIONS:
                continue
            relative = path.relative_to(root)
            group = relative.parts[0] if len(relative.parts) > 1 else "[root]"
            groups[group].append(path)
            all_paths.append(path)

    print(f"COLLECTION: {root}")
    print(f"Supported documents: {len(all_paths)}")
    print(f"Temporary Office/Thumbs.db files excluded: {excluded_temporary}")
    print("Project/build files, hidden directories, shortcuts, and unknown formats are not scanned or moved.")
    print("\nTOP-LEVEL BRANCHES:")
    summary = []
    for group, paths in sorted(groups.items(), key=lambda item: item[0].casefold()):
        formats = Counter(path.suffix.lower() for path in paths)
        line = f"- {group}: {len(paths)} documents; formats: " + ", ".join(f"{ext}={count}" for ext, count in sorted(formats.items()))
        summary.append(line)
    for line in summary:
        print(line)

    # Read every standalone document in each top-level group, plus one
    # representative from each existing subfolder, within a bounded sample.
    ordered_groups = sorted(groups.items(), key=lambda item: item[0].casefold())
    candidates: dict[str, list[Path]] = {}
    for group, paths in ordered_groups:
        direct_depth = 1 if group == "[root]" else 2
        direct = [path for path in paths if len(path.relative_to(root).parts) == direct_depth]
        nested = [path for path in paths if len(path.relative_to(root).parts) > direct_depth]
        by_subfolder: dict[str, list[Path]] = defaultdict(list)
        for path in nested:
            relative_parts = path.relative_to(root).parts
            subfolder = relative_parts[1] if group != "[root]" else relative_parts[0]
            by_subfolder[subfolder].append(path)
        representatives = [
            by_subfolder[name][0]
            for name in sorted(by_subfolder, key=str.casefold)
        ]
        candidates[group] = direct[:1] + representatives

    selected: list[Path] = []
    ordered_names = list(candidates)
    depth = 0
    while len(selected) < MAX_TOTAL_SAMPLES:
        added = False
        for group in ordered_names:
            if depth < len(candidates[group]):
                selected.append(candidates[group][depth])
                added = True
                if len(selected) == MAX_TOTAL_SAMPLES:
                    break
        if not added:
            break
        depth += 1

    print(f"\nREAD SAMPLES: {len(selected)} files (bounded representative sample across existing branches; up to {MAX_CHARS_PER_SAMPLE} characters per file; not a full content audit)")
    sys.stdout.flush()
    failures = 0
    for path in selected:
        relative = path.relative_to(root)
        try:
            text, error = extract(path)
        except (OSError, subprocess.TimeoutExpired) as exception:
            text, error = "", str(exception)
        print(f"\n--- FILE: {relative} ---")
        if error:
            failures += 1
            print(f"READ FAILED: {error}")
        elif text:
            if len(text) > MAX_CHARS_PER_SAMPLE:
                text = text[:MAX_CHARS_PER_SAMPLE] + " [SAMPLE TRUNCATED]"
            print(text)
        else:
            print("No text found (empty document or scan without OCR).")
    print(f"\nRESULT: read {len(selected) - failures}/{len(selected)} samples successfully; no sorting was performed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
