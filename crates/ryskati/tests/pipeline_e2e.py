
"""Loopback-only CLI integration test (Python standard library, Unix).

From the workspace root:
    cargo build --offline --locked -p ryskati -p uzda -p zhereb
    python3 crates/ryskati/tests/pipeline_e2e.py

Pass --bin-dir for a different Cargo target directory/profile.
"""

import argparse
import json
import os
import pty
import re
import select
import shutil
import signal
import subprocess
import tempfile
import time
import unittest
from collections import Counter
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Thread
from typing import ClassVar

TOOL_TASK = "tool"
TOOL_NAME = "fixture_print"
TOOL_OUTPUT = "violet otter"
ANSWERS = {"alpha": "red kite", "beta": "green frog", "gamma": "blue whale",
           TOOL_TASK: f"verified {TOOL_OUTPUT}"}
TEMPERATURES = (0.1, 0.2, 0.3)
DATASETS = {"search": ("alpha", "beta"), "tools": ("gamma", TOOL_TASK)}


def candidate_id(temperature):
    return f"base.temperature-{str(temperature).replace('.', '_')}"


def expected_reply(temperature, task):
    if temperature == 0.1:
        if task == "beta":
            return "wrong reply", "stop"
        if task == "gamma":
            return "partial reply", "length"
    if temperature == 0.3 and task == "beta":
        return "wrong reply", "stop"
    return ANSWERS[task], "stop"


@contextmanager
def provider():
    requests = []
    errors = []
    tasks = {f"--fixture {name}": name for name in ANSWERS}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:
            pass

        def do_POST(self):
            self.connection.settimeout(5)
            try:
                request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                if (self.path != "/v1/chat/completions" or request["model"] != "default"
                        or request["stream"] is not True):
                    raise ValueError(f"unexpected path or request: {self.path} {request!r}")
                users = [m["content"] for m in request["messages"] if m["role"] == "user"]
                if len(users) != 1 or request["temperature"] not in TEMPERATURES:
                    raise ValueError(f"unexpected task or sweep parameters: {request!r}")
                task = tasks[users[0]]
                temperature = request["temperature"]
                tool_results = [m for m in request["messages"] if m["role"] == "tool"]
                requests.append((temperature, task, bool(tool_results)))
                if task == TOOL_TASK and not tool_results:
                    advertised = [t["function"]["name"] for t in request["tools"]]
                    if TOOL_NAME not in advertised:
                        raise ValueError(f"missing {TOOL_NAME} in advertised tools: {advertised!r}")
                    if any(m["role"] == "assistant" for m in request["messages"]):
                        raise ValueError("tool request unexpectedly has assistant history")
                    chunks = [
                        {"tool_calls": [{"index": 0, "id": "fixture-call", "type": "function",
                                         "function": {"name": TOOL_NAME, "arguments": "{"}}]},
                        {"tool_calls": [{"index": 0, "function": {"arguments": "}"}}]},
                    ]
                    finish = "tool_calls"
                else:
                    if task == TOOL_TASK:
                        assistant, result = request["messages"][-2:]
                        calls = assistant["tool_calls"]
                        if (assistant["role"] != "assistant" or len(calls) != 1
                                or tool_results != [result]
                                or result["tool_call_id"] != calls[0]["id"]
                                or calls[0]["function"]["name"] != TOOL_NAME
                                or json.loads(calls[0]["function"]["arguments"]) != {}
                                or result["content"] != TOOL_OUTPUT):
                            raise ValueError(f"unexpected tool exchange: {assistant!r} {result!r}")
                        answer, finish = f"verified {result['content']}", "stop"
                    else:
                        if tool_results:
                            raise ValueError(f"unexpected tool result for {task}")
                        answer, finish = expected_reply(temperature, task)
                    chunks = [{"content": answer[:4]}, {"content": answer[4:]}]
            except (KeyError, ValueError, TypeError, OSError) as exc:
                errors.append(str(exc))
                self.send_error(400, "unexpected fixture request")
                return

            chunks.append({})
            events = [{"choices": [{"index": 0, "delta": delta,
                                    "finish_reason": finish if not delta else None}]}
                      for delta in chunks]
            body = ("".join(f"data: {json.dumps(event)}\n\n" for event in events)
                    + "data: [DONE]\n\n").encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/v1", requests, errors
        finally:
            server.shutdown()
            thread.join()


def write(path, text):
    path.write_text(text, encoding="utf-8")


def read(path):
    return path.read_text(encoding="utf-8")


def make_arena(root):
    # A loopback-only fallback; tests either set the harness URL or override it.
    write(root / "harness.yaml", f"""\
url: http://127.0.0.1:1/v1
models:
  - name: default
    id: unpatched-model
    params: {{reasoning: false, temperature: 0.0}}
cmds:
  - name: {TOOL_NAME}
    run: printf '%s' '{TOOL_OUTPUT}'
    desc: Print a fixed fixture value.
budget: {{turns: 2, time: 10}}
""")
    for dataset, tasks in DATASETS.items():
        # JSON arrays are also YAML sequences, including the option-looking input.
        write(root / f"{dataset}.yaml", json.dumps([
            {"name": name, "input": f"--fixture {name}", "expected": ANSWERS[name]}
            for name in tasks
        ]))
    datasets = "".join(f"  - {{name: {name}, path: {name}.yaml}}\n" for name in DATASETS)
    write(root / "arena.yaml", f"""\
harnesses:
  - {{name: base, harness: harness.yaml}}
datasets:
{datasets}metrics:
  - {{name: exact, calc: exact_normal, field: expected}}
  - {{name: wall, calc: wall}}
sweeps:
  - name: temperature
    models[default].params.temperature: {list(TEMPERATURES)}
select:
  _checks:
    - {{name: quality, metric: exact, min: 0.3}}
  by: exact
  keep: 1
budget: {{candidates: {len(TEMPERATURES)}, runs: {len(TEMPERATURES) * len(ANSWERS)}, wall: 60}}
""")


class PipelineTest(unittest.TestCase):
    binaries: ClassVar[dict[str, Path]]

    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="ryskati-e2e-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.state = self.root / "state"
        # Do not inherit provider credentials, URLs, proxy or trace overrides.
        self.env = {"PATH": os.defpath, "HOME": str(self.root), "UZDA_STATE_DIR": str(self.state),
                    "UZDA_BIN": str(self.binaries["uzda"]), "PROVIDER_MODEL": "default"}
        make_arena(self.root)

    def cli(self, name, *args, expect_failure=False):
        command = [self.binaries[name], *args]
        # Kill the whole CLI process group if ryskati gets stuck with a child.
        with subprocess.Popen(command, cwd=self.root, env=self.env, text=True,
                              stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, start_new_session=True) as proc:
            try:
                stdout, stderr = proc.communicate(timeout=45)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                stdout, stderr = proc.communicate()
                self.fail(f"{command} timed out\nstdout:\n{stdout}\nstderr:\n{stderr}")
        detail = f"{command}\nstdout:\n{stdout}\nstderr:\n{stderr}"
        if expect_failure:
            self.assertGreater(proc.returncode, 0, detail)  # Not success or a signal.
        else:
            self.assertEqual(proc.returncode, 0, detail)
        return stdout, stderr

    def check_run_tables(self, stdout, stderr, run, outcomes, winner):
        self.assertIn(f"# winner: {winner}\n", stdout)
        self.assertIn(f"# report: {run / 'report.md'}\n", stdout)
        legend, table = stdout.split("stages:\n  - stage: select\n    table: |\n")
        self.assertIn("candidates: |\n", legend)
        self.assertRegex(legend, r"(?m)^  № +harness +temperature$")
        for number, temperature in enumerate(TEMPERATURES, 1):
            self.assertRegex(legend, rf"(?m)^  {number} +base +{re.escape(str(temperature))}$")
        self.assertRegex(table, r"(?m)^      № +exact +sec +result$")
        self.assertEqual(len(re.findall(r"(?m)^      \d+ +", table)), len(outcomes))
        for number, (score, outcome) in enumerate(outcomes, 1):
            self.assertRegex(table, rf"(?m)^      {number} +{re.escape(score)} +\d+\.\d{{2}} +{outcome}$")
        for output in (stdout, stderr):
            self.assertNotIn("\x1b[", output)
            self.assertNotIn(r"\t", output)
        self.assertNotRegex(stdout, r"(?m)^# .*base-\d+")

    def run_dir(self, stderr):
        runs = list((self.state / "ryskati" / "runs").glob("*"))
        self.assertEqual(len(runs), 1, stderr)
        return runs[0]

    def test_tournament_interrupts_and_terminal_progress(self):
        child = self.root / "slow-uzda"
        write(child, "#!/bin/sh\nexec sleep 30\n")
        child.chmod(0o700)
        self.env.update(UZDA_BIN=str(child), PROVIDER_URL="http://127.0.0.1:1/v1")
        arena = self.root / "arena.yaml"
        text = read(arena)
        start = text.index("select:\n")
        end = text.index("budget:", start)
        write(arena, text[:start] + "stages:\n  - {stage: screen, by: exact, keep: 1}\n"
              "  - {stage: final, by: exact, keep: 1}\n" + text[end:]
              .replace("runs: 12", "runs: 24"))

        master, slave = pty.openpty()
        self.addCleanup(os.close, master)
        self.addCleanup(os.close, slave)
        with subprocess.Popen([self.binaries["ryskati"], "run", arena], cwd=self.root,
                              env=self.env, stdout=slave, stderr=subprocess.PIPE,
                              stdin=subprocess.DEVNULL, start_new_session=True) as proc:
            output = bytearray()

            def await_progress(label):
                deadline = time.monotonic() + 5
                while label not in output and (remaining := deadline - time.monotonic()) > 0:
                    if select.select([master], [], [], remaining)[0]:
                        output.extend(os.read(master, 8192))
                self.assertIn(label, output)

            try:
                await_progress(b"screen /")
                proc.send_signal(signal.SIGINT)
                await_progress(b"final /")
                proc.send_signal(signal.SIGINT)
                _, stderr = proc.communicate(timeout=5)
            finally:
                if proc.poll() is None:
                    os.killpg(proc.pid, signal.SIGKILL)

        self.assertIn(b"interrupted", stderr)
        self.assertGreater(proc.returncode, 0)
        self.assertIn(b"screen: skipped; next round gets the same 3 candidates", output)
        plain = re.sub(rb"\x1b\[[0-9;]*[Km]", b"", output)
        self.assertEqual(plain.count(b"- stage: screen"), 1)
        self.assertNotIn(b"- stage: final", plain)
        self.assertIn(b"\x1b[1;36m", output)  # Table headings.
        self.assertIn(b"\x1b[35m", output)    # Harness names.
        self.assertIn(b"\x1b[2;34m", output)  # Progress bar.

    def test_wall_budget_covers_blocked_stdin(self):
        child = self.root / "blocked-uzda"
        write(child, "#!/bin/sh\nexec sleep 30\n")
        child.chmod(0o700)
        self.env.update(UZDA_BIN=str(child), PROVIDER_URL="http://127.0.0.1:1/v1")
        arena = self.root / "arena.yaml"
        write(arena, read(arena).replace("wall: 60", "wall: 1"))
        dataset = self.root / "search.yaml"
        tasks = json.loads(read(dataset))
        next(task for task in tasks if task["name"] == "alpha")["input"] = "x" * (2 * 1024 * 1024)
        write(dataset, json.dumps(tasks))
        _, stderr = self.cli("ryskati", "run", "./arena.yaml", expect_failure=True)
        run = self.run_dir(stderr)
        self.assertIn("arena stopped", stderr)
        self.assertIn("winner: null", read(run / "best.yaml"))
        usages = list(run.glob("results/*/*/*/usage.yaml"))
        self.assertEqual(usages, [run / "results" / candidate_id(0.1) / "search/alpha/usage.yaml"])
        self.assertIn("status: timeout", read(usages[0]))
        wall_match = re.search(r"(?m)^wall: (\S+)", read(usages[0]))
        if wall_match is None:
            self.fail("usage record has no wall time")
        self.assertLess(float(wall_match.group(1)), 5)

    def test_pipeline_and_cache(self):
        self.env.pop("PROVIDER_MODEL")
        with provider() as (url, requests, errors):
            harness = self.root / "harness.yaml"
            write(harness, read(harness).replace("http://127.0.0.1:1/v1", url)
                  .replace("    id: unpatched-model\n", ""))
            stdout, stderr = self.cli("ryskati", "run", "./arena.yaml")
        self.assertEqual(errors, [], stderr)
        self.assertEqual(Counter(requests), Counter(
            (temperature, task, has_result)
            for temperature in TEMPERATURES for task in ANSWERS
            for has_result in ((False, True) if task == TOOL_TASK else (False,))
        ), stderr)

        run = self.run_dir(stderr)
        source = self.root / "trace-batch"
        for temperature in TEMPERATURES:
            candidate = candidate_id(temperature)
            for dataset, tasks in DATASETS.items():
                for name in tasks:
                    expected = ANSWERS[name]
                    result = run / "results" / candidate / dataset / name
                    reply, finish = expected_reply(temperature, name)
                    usage = read(result / "usage.yaml")
                    metric = read(result / "metric.yaml")
                    trace = read(result / "trace.yaml")
                    self.assertRegex(metric, rf"(?m)^dataset: {dataset}$")
                    self.assertNotRegex(metric, r"(?m)^pass:")
                    self.assertIn(f"--fixture {name}", trace, usage)
                    self.assertIn(reply, trace)
                    if finish == "length":
                        self.assertIn("status: failed", usage)
                        self.assertIn("reason: truncated", usage)
                        self.assertIn("error: truncated", metric)
                        self.assertFalse((result / "answer.txt").exists())
                    else:
                        self.assertIn("status: ok", usage)
                        self.assertEqual(read(result / "answer.txt"), reply)
                        self.assertIn(f"checks:\n  exact: {str(reply == expected).lower()}", metric)
                        self.assertIn("error: null", metric)
                    if name == TOOL_TASK:
                        self.assertIn(f"- tool:\n    {TOOL_NAME}:\n"
                                      f"      args: {{}}\n      ok: true\n"
                                      f"      output: {TOOL_OUTPUT}\n", trace)
                    # Directory sources recognize data.yaml plus sibling usage.yaml.
                    # Copy generated files verbatim; do not build substitute trace rows.
                    batch = source / candidate / dataset / name
                    batch.mkdir(parents=True)
                    shutil.copyfile(result / "trace.yaml", batch / "data.yaml")
                    shutil.copyfile(result / "usage.yaml", batch / "usage.yaml")

        winner = candidate_id(0.2)
        self.check_run_tables(stdout, stderr, run, [
            ("—", "eliminated"), ("1.00", "selected"), ("0.75", "eliminated"),
        ], "2")
        self.assertRegex(read(run / "best.yaml"), rf"(?m)^winner: {re.escape(winner)}$")
        self.assertIn(f"## Winner\n\n`{winner}`", read(run / "report.md"))
        self.check_zhereb()

    def test_all_executions_fail_to_spawn(self):
        missing = self.root / "missing-uzda"
        self.env["UZDA_BIN"] = str(missing)
        with provider() as (url, requests, errors):
            self.env["PROVIDER_URL"] = url
            stdout, stderr = self.cli("ryskati", "run", "./arena.yaml", expect_failure=True)
        self.assertEqual(requests, [], stderr)
        self.assertEqual(errors, [], stderr)
        self.assertIn("no candidate met the selection requirements", stderr)
        self.assertNotIn(f"spawn {missing}", stdout + stderr)

        run = self.run_dir(stderr)
        self.check_run_tables(stdout, stderr, run, [("—", "eliminated")] * 3, "none")
        self.assertRegex(read(run / "best.yaml"), r"(?m)^winner: null$")
        self.assertIn("## Winner\n\n`none`", read(run / "report.md"))
        for temperature in TEMPERATURES:
            candidate = candidate_id(temperature)
            for dataset, tasks in DATASETS.items():
                for task in tasks:
                    result = run / "results" / candidate / dataset / task
                    usage = read(result / "usage.yaml")
                    self.assertIn("status: failed", usage)
                    self.assertRegex(usage, rf"(?m)^reason: .*spawn {re.escape(str(missing))}")
                    metric = read(result / "metric.yaml")
                    self.assertIn("error: runner_error", metric)
                    self.assertRegex(metric, rf"(?m)^dataset: {dataset}$")
                    self.assertNotRegex(metric, r"(?m)^pass:")
                    self.assertFalse((result / "answer.txt").exists())

    def check_zhereb(self):
        # Quote the log path so Zhereb's whitespace-token scan for exec inputs
        # does not hash the log once the command creates it.
        write(self.root / "manifest.yaml", """\
src:
  - {name: traces, path: trace-batch}
stages:
  - name: successful
    from: [traces]
    filter: {status: ok}
  - name: export
    from: [successful]
    exec: >-
      printf 'executed\\n' >> 'executions.log' &&
      cp '{successful}/data.yaml' '{out}/records.yaml'
    to: exported.yaml
""")
        self.cli("zhereb", "build", "./manifest.yaml")
        export = self.root / "exported.yaml"
        first = export.read_bytes()
        for task, answer in ANSWERS.items():
            self.assertIn(f"--fixture {task}".encode(), first)
            self.assertIn(answer.encode(), first)
        self.assertIn(f"output: {TOOL_OUTPUT}".encode(), first)
        self.assertIn(b"wrong reply", first)  # Wrong answer, successful protocol run.
        self.assertNotIn(b"partial reply", first)  # Failed protocol run was filtered.

        locks = list((self.state / "zhereb" / "locks").glob("*.json"))
        self.assertEqual(len(locks), 1)
        first_lock = json.loads(read(locks[0]))
        self.assertEqual(set(first_lock["nodes"]), {"successful", "export"})
        log = self.root / "executions.log"
        self.assertEqual(read(log), "executed\n")

        # Re-materialize the missing export, proving the exec stage was not rerun.
        export.unlink()
        self.cli("zhereb", "build", "./manifest.yaml")
        self.assertEqual(export.read_bytes(), first)
        self.assertEqual(read(log), "executed\n")
        self.assertEqual(json.loads(read(locks[0])), first_lock)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    workspace = Path(__file__).resolve().parents[3]
    parser.add_argument("--bin-dir", type=Path, default=workspace / "target" / "debug")
    args, unittest_args = parser.parse_known_args()
    PipelineTest.binaries = {name: (args.bin_dir / name).resolve()
                             for name in ("ryskati", "uzda", "zhereb")}
    for path in PipelineTest.binaries.values():
        if not path.is_file() or not os.access(path, os.X_OK):
            parser.error(f"missing executable {path}; build the workspace binaries first")
    unittest.main(argv=[__file__, *unittest_args])
