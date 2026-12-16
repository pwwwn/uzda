#!/usr/bin/env python3
"""Run the bounded archive inspector only for the configured collection."""
import os
import runpy
import sys
from pathlib import Path


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: inspect_collection.py DIRECTORY", file=sys.stderr)
        return 2
    collection = Path(os.environ.get("SORTER_COLLECTION_ROOT", "")).resolve()
    supplied = Path(sys.argv[1]).expanduser().resolve()
    if not collection.is_dir() or supplied != collection:
        print("inspection path must match the configured archive root", file=sys.stderr)
        return 2
    source = Path(__file__).resolve().parents[2] / "bin/inspect_collection.py"
    sys.argv = [str(source), str(supplied)]
    runpy.run_path(str(source), run_name="__main__")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
