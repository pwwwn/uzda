import json
import shutil
import sys
from pathlib import Path

reference_dir, holdout_dir, out_dir = map(Path, sys.argv[1:])
out_dir.mkdir(parents=True, exist_ok=True)
summary = {"name": "intelligent-search-v1", "format": "yaml"}
for split, directory in (("reference", reference_dir), ("holdout", holdout_dir)):
    source = directory / "data.yaml"
    if not source.is_file() or source.stat().st_size == 0:
        raise SystemExit(f"empty or missing input: {source}")
    name = f"{split}.yaml"
    shutil.copyfile(source, out_dir / name)
    summary[split] = name
(out_dir / "benchmark.json").write_text(json.dumps(summary, indent=2) + "\n")
