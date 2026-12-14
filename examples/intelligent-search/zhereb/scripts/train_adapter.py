"""Fit a tiny deterministic byte-linear adapter using only the Python stdlib."""

import json
import math
import random
import subprocess
import sys
from pathlib import Path


def load_rows(path):
    result = subprocess.run(["yq", "-M", "-o=json", ".", str(path / "data.yaml")],
                            capture_output=True, text=True, check=False)
    if result.returncode:
        raise RuntimeError(result.stderr.strip())
    rows = json.loads(result.stdout)
    if not isinstance(rows, list) or not rows:
        raise ValueError("training data is empty")
    return rows


def features(prompt, vocab):
    counts = [0.0] * len(vocab)
    for byte in prompt.encode("utf-8"):
        index = vocab.get(str(byte))
        if index is not None:
            counts[index] += 1.0
    total = sum(counts) or 1.0
    return [value / total for value in counts]


def main():
    if len(sys.argv) != 3:
        raise SystemExit("usage: train_adapter.py training-dir output-dir")
    training_dir, output = map(Path, sys.argv[1:])
    rows = load_rows(training_dir)
    alphabet = sorted({byte for row in rows for byte in row["answer"].encode("utf-8")})
    if not alphabet:
        raise ValueError("answers contain no bytes")
    prompt_bytes = sorted({byte for row in rows for byte in row["prompt"].encode("utf-8")})
    vocab = {str(byte): index for index, byte in enumerate(prompt_bytes)}
    rng = random.Random(zhereb_seed(rows))
    weights = [[rng.uniform(-0.01, 0.01) for _ in vocab] for _ in alphabet]
    bias = [0.0] * len(alphabet)
    learning_rate = 0.8
    epochs = 40
    loss = 0.0
    for _ in range(epochs):
        loss = 0.0
        for row in rows:
            x = features(row["prompt"], vocab)
            target = {byte: row["answer"].encode("utf-8").count(byte) for byte in alphabet}
            target_total = sum(target.values())
            scores = [sum(w * value for w, value in zip(weight, x)) + b
                      for weight, b in zip(weights, bias)]
            maximum = max(scores)
            probabilities = [math.exp(score - maximum) for score in scores]
            normalizer = sum(probabilities)
            probabilities = [value / normalizer for value in probabilities]
            for i, byte in enumerate(alphabet):
                expected = target[byte] / target_total
                error = probabilities[i] - expected
                loss -= expected * math.log(max(probabilities[i], 1e-12))
                bias[i] -= learning_rate * error
                for j, value in enumerate(x):
                    weights[i][j] -= learning_rate * error * value

    output.mkdir(parents=True, exist_ok=True)
    adapter = {
        "format": "byte-linear-adapter-v1",
        "examples": len(rows),
        "epochs": epochs,
        "vocab": vocab,
        "alphabet": alphabet,
        "bias": bias,
        "weights": weights,
    }
    (output / "adapter.json").write_text(json.dumps(adapter, indent=2) + "\n", encoding="utf-8")
    (output / "metrics.yaml").write_text(
        subprocess.check_output(["yq", "-P", "."], input=json.dumps({
            "format": "byte-linear-adapter-v1",
            "examples": len(rows),
            "epochs": epochs,
            "final_loss": round(loss / len(rows), 6),
        }), text=True), encoding="utf-8"
    )
    (output / "trained-by-zhereb").write_text("exec stage: adapter\n", encoding="utf-8")


def zhereb_seed(rows):
    return sum(sum(bytearray(row["prompt"], "utf-8")) for row in rows)


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError, KeyError, subprocess.SubprocessError) as exc:
        print(f"train_adapter: {exc}", file=sys.stderr)
        raise SystemExit(1)
