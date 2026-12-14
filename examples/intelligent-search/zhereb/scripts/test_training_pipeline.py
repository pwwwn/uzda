"""Run the training pipeline through Zhereb's exec stages only."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


EXAMPLE = Path(__file__).resolve().parents[1]


def main():
    if len(sys.argv) != 2:
        raise SystemExit("usage: test_training_pipeline.py path/to/zhereb")
    zhereb = Path(sys.argv[1]).resolve()
    if not zhereb.is_file():
        raise SystemExit(f"missing binary: {zhereb}")
    with tempfile.TemporaryDirectory(prefix="zhereb-training-") as directory:
        root = Path(directory)
        (root / "scripts").mkdir()
        shutil.copy(EXAMPLE / "scripts/traces_to_training.py", root / "scripts")
        shutil.copy(EXAMPLE / "scripts/train_adapter.py", root / "scripts")
        shutil.copy(EXAMPLE.parent / "traces/search-runs.yaml", root / "traces.yaml")
        (root / "manifest.yaml").write_text("""src:
  - name: traces
    path: traces.yaml
    on_invalid: fail
stages:
  - name: training-data
    from: [traces]
    exec: python3 scripts/traces_to_training.py {traces} {out}
  - name: adapter
    from: [training-data]
    exec: python3 scripts/train_adapter.py {training-data} {out}
    to: export
""", encoding="utf-8")
        env = {**os.environ, "UZDA_STATE_DIR": str(root / "state")}
        subprocess.run([str(zhereb), "build", str(root / "manifest.yaml")],
                       check=True, env=env)
        training = root / "state" / "store"
        adapters = list(training.glob("*/adapter.json"))
        metrics = list(training.glob("*/metrics.yaml"))
        if len(adapters) != 1 or len(metrics) != 1:
            raise AssertionError("Zhereb did not publish one adapter artifact")
        adapter = json.loads(adapters[0].read_text(encoding="utf-8"))
        if adapter["format"] != "byte-linear-adapter-v1" or adapter["examples"] != 4:
            raise AssertionError(f"unexpected adapter metadata: {adapter}")
        if not (root / "export/trained-by-zhereb").is_file():
            raise AssertionError("terminal export was not materialized")
        print(f"training pipeline verified: {adapter['examples']} examples, {len(adapter['weights'])} output classes")


if __name__ == "__main__":
    main()
