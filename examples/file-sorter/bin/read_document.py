#!/usr/bin/env python3
"""Read metadata and bounded text from one Office document or PDF."""
import subprocess
import sys
from pathlib import Path

MAX_CHARS = 500
SUPPORTED = {".doc", ".docx", ".docm", ".pdf", ".xls", ".xlsx", ".xlsm", ".ppt", ".pptx", ".pptm", ".rtf"}


def run(command: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        command,
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=30,
    )


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: read_document.py PATH", file=sys.stderr)
        return 2
    path = str(Path(sys.argv[1]).expanduser())
    suffix = Path(path).suffix.lower()
    if suffix not in SUPPORTED:
        print(f"unsupported document extension: {suffix or '(none)'}", file=sys.stderr)
        return 2
    try:
        if suffix == ".pdf":
            info = run(["pdfinfo", path])
            extracted = run(["pdftotext", "-f", "1", "-l", "3", "-layout", path, "-"])
            parser = "pdftotext"
            metadata = [
                line for line in info.stdout.splitlines()
                if line.startswith(("Title:", "CreationDate:", "ModDate:", "Pages:"))
            ] if info.returncode == 0 else []
        else:
            info = run(["office-oxide", "info", path])
            metadata = [
                line for line in info.stdout.splitlines()
                if line.startswith(("Format:", "Created:", "Modified:", "Language:"))
            ] if info.returncode == 0 else []
            extracted = run(["office-oxide", "text", path])
            parser = "office-oxide"
    except (OSError, subprocess.TimeoutExpired) as error:
        print(f"document reader failed: {error}", file=sys.stderr)
        return 1

    if extracted.returncode:
        print(extracted.stderr[-1500:] or f"{parser} failed", file=sys.stderr)
        return extracted.returncode

    text = extracted.stdout.strip()
    if len(text) > MAX_CHARS:
        text = text[:MAX_CHARS] + "\n[Text truncated for concise classification]"
    if metadata:
        print("Metadata: " + "; ".join(metadata))
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
