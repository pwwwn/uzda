#!/usr/bin/env python3
"""Extract bounded text from the first PDF page using pdftotext."""
import subprocess
import sys

MAX_CHARS = 800


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: read_pdf.py PATH", file=sys.stderr)
        return 2
    try:
        result = subprocess.run(
            ["pdftotext", "-f", "1", "-l", "1", "-layout", sys.argv[1], "-"],
            check=False,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=25,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        print(f"pdftotext failed: {error}", file=sys.stderr)
        return 1
    if result.returncode:
        print(result.stderr[-1500:] or "pdftotext failed", file=sys.stderr)
        return result.returncode
    try:
        info = subprocess.run(
            ["pdfinfo", sys.argv[1]],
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
        metadata = [line for line in info.stdout.splitlines() if line.startswith(("Title:", "CreationDate:", "ModDate:", "Pages:"))]
        if metadata:
            text = "Metadata: " + "; ".join(metadata) + "\n" + text
    if len(text) > MAX_CHARS:
        text = text[:MAX_CHARS] + "\n[Text truncated to the first page and classification limit]"
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
