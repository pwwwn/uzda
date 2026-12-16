#!/usr/bin/env python3
"""Read a bounded, non-sensitive sample from one document in the supplied archive."""
import os
import runpy
import sys
from pathlib import Path


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: read_document.py PATH", file=sys.stderr)
        return 2
    collection = Path(os.environ.get("SORTER_COLLECTION_ROOT", "")).resolve()
    if not collection.is_dir():
        print("SORTER_COLLECTION_ROOT must name an existing archive directory", file=sys.stderr)
        return 2
    supplied = Path(sys.argv[1]).expanduser()
    path = supplied.resolve() if supplied.is_absolute() else (Path.cwd() / supplied).resolve()
    if collection not in path.parents or not path.is_file() or path.is_symlink():
        print("document path must be a regular file inside the configured archive", file=sys.stderr)
        return 2
    source = Path(__file__).resolve().parents[2] / "bin/read_document.py"
    sys.argv = [str(source), str(path)]
    runpy.run_path(str(source), run_name="__main__")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
