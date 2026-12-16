#!/usr/bin/env python3
"""Extract bounded text from Office documents using office-oxide."""
import subprocess
import sys

MAX_CHARS = 800


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: read_office.py PATH", file=sys.stderr)
        return 2
    try:
        result = subprocess.run(
            ["office-oxide", "text", sys.argv[1]],
            check=False,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=25,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        print(f"office-oxide failed: {error}", file=sys.stderr)
        return 1
    if result.returncode:
        print(result.stderr[-1500:] or "office-oxide failed", file=sys.stderr)
        return result.returncode
    try:
        info = subprocess.run(
            ["office-oxide", "info", sys.argv[1]],
            check=False,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired):
        info = None
    text = result.stdout.strip()
    if info is not None and info.returncode == 0:
        metadata = [line for line in info.stdout.splitlines() if line.startswith(("Format:", "Created:", "Modified:", "Language:"))]
        if metadata:
            text = "Metadata: " + "; ".join(metadata) + "\n" + text
    if len(text) > MAX_CHARS:
        text = text[:MAX_CHARS] + "\n[Text truncated for concise classification]"
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
