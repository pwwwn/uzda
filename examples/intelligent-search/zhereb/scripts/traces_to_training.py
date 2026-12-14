"""Convert successful trace conversations into deterministic training rows."""

import hashlib
import json
import sys
from pathlib import Path


def load_yaml(path):
    result = __import__("subprocess").run(
        ["yq", "-M", "-o=json", ".", str(path)],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip())
    return json.loads(result.stdout)


def main():
    if len(sys.argv) != 3:
        raise SystemExit("usage: traces_to_training.py input.yaml output-dir")
    source, output = map(Path, sys.argv[1:])
    records = load_yaml(source)
    if not isinstance(records, list):
        raise ValueError("trace source must be a YAML sequence")

    rows = []
    for record in records:
        if not isinstance(record, dict) or record.get("code") != 0:
            continue
        conversation = record.get("conversation")
        if not isinstance(conversation, list):
            continue
        users = [m.get("content") for m in conversation
                 if isinstance(m, dict) and m.get("role") == "user"]
        assistants = [m.get("content") for m in conversation
                      if isinstance(m, dict) and m.get("role") == "assistant"]
        if len(users) != 1 or len(assistants) != 1:
            continue
        prompt, answer = users[0], assistants[0]
        if not isinstance(prompt, str) or not isinstance(answer, str):
            continue
        rows.append({
            "id": record.get("task", "unknown") + ":" + hashlib.sha256(
                prompt.encode("utf-8")).hexdigest()[:12],
            "task": record.get("task", "unknown"),
            "prompt": prompt,
            "answer": answer,
        })

    if not rows:
        raise ValueError("no successful prompt/answer conversations")
    output.mkdir(parents=True, exist_ok=True)
    (output / "data.yaml").write_text(
        __import__("subprocess").check_output(
            ["yq", "-P", "."], input=json.dumps(rows), text=True
        ), encoding="utf-8"
    )
    (output / "summary.json").write_text(
        json.dumps({"format": "zhereb-training-v1", "examples": len(rows)}, indent=2) + "\n",
        encoding="utf-8",
    )


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError, json.JSONDecodeError) as exc:
        print(f"traces_to_training: {exc}", file=sys.stderr)
        raise SystemExit(1)
