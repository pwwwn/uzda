"""Loopback-only CLI integration test (Python standard library, Unix).

From the workspace root:
    cargo build --offline --locked -p ryskat -p uzda -p zhereb
    python3 crates/ryskat/tests/pipeline_e2e.py

Pass --bin-dir for a different Cargo target directory/profile.
"""

import argparse
import fcntl
import json
import os
import pty
import re
import select
import shutil
import signal
import struct
import subprocess
import tempfile
import termios
import time
import unittest
from collections import Counter
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Thread
from typing import ClassVar, override

TOOL_TASK = "tool"
TOOL_NAME = "fixture_print"
TOOL_OUTPUT = "violet otter"
ANSWERS = {
    "alpha": "red kite",
    "beta": "green frog",
    "gamma": "blue whale",
    TOOL_TASK: f"verified {TOOL_OUTPUT}",
}
TEMPERATURES = (0.1, 0.2, 0.3)
DATASETS = {"search": ("alpha", "beta"), "tools": ("gamma", TOOL_TASK)}


def candidate_id(temperature: float) -> str:
    return f"base.temperature-{str(temperature).replace('.', '_')}"


def expected_reply(temperature: float, task: str) -> tuple[str, str]:
    if temperature == 0.0 and task == "alpha":
        return "wrong reply", "stop"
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
                request = json.loads(
                    self.rfile.read(int(self.headers["Content-Length"]))
                )
                if (
                    self.path != "/v1/chat/completions"
                    or request["model"] != "default"
                    or request["stream"] is not True
                ):
                    raise ValueError(
                        f"unexpected path or request: {self.path} {request!r}"
                    )
                users = [
                    message["content"]
                    for message in request["messages"]
                    if message["role"] == "user"
                ]
                if len(users) != 1:
                    raise ValueError(f"unexpected user messages: {request!r}")
                user = users[0]
                tool_results = []
                if user.startswith("{"):
                    payload = json.loads(user)
                    if "task" in payload and "answer" in payload:
                        task = payload["task"]
                        requests.append(("judge", task))
                        answer = json.dumps(
                            9.0 if payload["answer"] == ANSWERS[task] else -2.0
                        )
                        chunks = [{"content": answer}]
                        finish = "stop"
                    elif "editable_fields" in payload:
                        if not payload.get("parent", {}).get("evaluation"):
                            raise ValueError(
                                f"smith input lacks parent evaluation: {payload!r}"
                            )
                        if not payload.get("selected_candidates"):
                            raise ValueError(
                                f"smith input lacks candidate comparison: {payload!r}"
                            )
                        if not payload.get("mutation", {}).get("child_number"):
                            raise ValueError(
                                f"smith input lacks mutation direction: {payload!r}"
                            )
                        requests.append(("smith", payload))
                        answer = json.dumps(
                            {
                                "patches": [
                                    {"path": "prompts[base].text", "value": "improved"}
                                ]
                            }
                        )
                        chunks = [{"content": answer}]
                        finish = "stop"
                    else:
                        raise ValueError(f"unexpected JSON input: {payload!r}")
                else:
                    if request["temperature"] not in (*TEMPERATURES, 0.0):
                        raise ValueError(f"unexpected sweep parameters: {request!r}")
                    task = tasks[user]
                    temperature = request["temperature"]
                    tool_results = [
                        message
                        for message in request["messages"]
                        if message["role"] == "tool"
                    ]
                    if task == TOOL_TASK and not tool_results:
                        advertised = [
                            tool["function"]["name"] for tool in request["tools"]
                        ]
                        if TOOL_NAME not in advertised:
                            raise ValueError(
                                f"missing {TOOL_NAME} in advertised tools: {advertised!r}"
                            )
                        if any(
                            message["role"] == "assistant"
                            for message in request["messages"]
                        ):
                            raise ValueError(
                                "tool request unexpectedly has assistant history"
                            )
                        chunks = [
                            {
                                "tool_calls": [
                                    {
                                        "index": 0,
                                        "id": "fixture-call",
                                        "type": "function",
                                        "function": {
                                            "name": TOOL_NAME,
                                            "arguments": "{",
                                        },
                                    }
                                ]
                            },
                            {
                                "tool_calls": [
                                    {"index": 0, "function": {"arguments": "}"}}
                                ]
                            },
                        ]
                        finish = "tool_calls"
                    else:
                        if task == TOOL_TASK:
                            assistant, result = request["messages"][-2:]
                            calls = assistant["tool_calls"]
                            if (
                                assistant["role"] != "assistant"
                                or len(calls) != 1
                                or tool_results != [result]
                                or result["tool_call_id"] != calls[0]["id"]
                                or calls[0]["function"]["name"] != TOOL_NAME
                                or json.loads(calls[0]["function"]["arguments"]) != {}
                                or result["content"] != TOOL_OUTPUT
                            ):
                                raise ValueError(
                                    f"unexpected tool exchange: {assistant!r} {result!r}"
                                )
                            answer, finish = f"verified {result['content']}", "stop"
                        else:
                            if tool_results:
                                raise ValueError(f"unexpected tool result for {task}")
                            answer, finish = expected_reply(temperature, task)
                        chunks = [{"content": answer[:4]}, {"content": answer[4:]}]
                    requests.append((temperature, task, bool(tool_results)))
            except (KeyError, ValueError, TypeError, OSError) as exc:
                errors.append(str(exc))
                self.send_error(400, "unexpected fixture request")
                return

            chunks.append({})
            events = [
                {
                    "choices": [
                        {
                            "index": 0,
                            "delta": delta,
                            "finish_reason": finish if not delta else None,
                        }
                    ]
                }
                for delta in chunks
            ]
            body = (
                "".join(f"data: {json.dumps(event)}\n\n" for event in events)
                + "data: [DONE]\n\n"
            ).encode("utf-8")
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
    write(
        root / "harness.yaml",
        f"""\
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
""",
    )
    for dataset, tasks in DATASETS.items():
        write(
            root / f"{dataset}.yaml",
            json.dumps(
                [
                    {
                        "name": name,
                        "input": f"--fixture {name}",
                        "expected": ANSWERS[name],
                    }
                    for name in tasks
                ]
            ),
        )
    datasets = "".join(
        f"  - {{name: {name}, path: {name}.yaml}}\n" for name in DATASETS
    )
    write(
        root / "arena.yaml",
        f"""\
harnesses:
  - {{name: base, harness: harness.yaml}}
datasets:
{datasets}metrics:
  - {{name: exact, calc: exact_normal, field: expected}}
  - {{name: wall, calc: wall}}
sweeps:
  - name: temperature
    models[default].params.temperature: {list(TEMPERATURES)}
stages:
  - stage: final
    metrics: [exact, wall]
    gates:
      - exact: 0.3
    by: exact
    keep: 1
""",
    )


class PipelineTest(unittest.TestCase):
    binaries: ClassVar[dict[str, Path]]
    root: Path
    state: Path
    env: dict[str, str]

    def __init__(self, methodName: str = "runTest") -> None:
        super().__init__(methodName)
        self.root = Path()
        self.state = Path()
        self.env = {}

    @override
    def setUp(self) -> None:
        temp = tempfile.TemporaryDirectory(prefix="ryskat-e2e-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.state = self.root / "state"
        self.env = {
            "PATH": os.defpath,
            "HOME": str(self.root),
            "UZDA_STATE_DIR": str(self.state),
            "UZDA_BIN": str(self.binaries["uzda"]),
            "PROVIDER_MODEL": "default",
        }
        make_arena(self.root)

    def cli(self, name, *args, expect_failure=False):
        command = [self.binaries[name], *args]
        with subprocess.Popen(
            command,
            cwd=self.root,
            env=self.env,
            text=True,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
        ) as proc:
            try:
                stdout, stderr = proc.communicate(timeout=45)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                stdout, stderr = proc.communicate()
                self.fail(f"{command} timed out\nstdout:\n{stdout}\nstderr:\n{stderr}")
        detail = f"{command}\nstdout:\n{stdout}\nstderr:\n{stderr}"
        if expect_failure:
            self.assertGreater(proc.returncode, 0, detail)
        else:
            self.assertEqual(proc.returncode, 0, detail)
        return stdout, stderr

    def check_run_tables(self, stdout, stderr, run, outcomes, winner):
        self.assertNotIn("# grid:", stdout)
        self.assertIn("- stage: final # 1x3 candidates\n", stdout)
        self.assertIn(f"# winner: {winner}\n", stdout)
        self.assertIn(f"# report: {run / 'report.md'}\n", stdout)
        self.assertRegex(stdout, r"(?m)^  eval: \|$")
        if winner != "none":
            self.assertIn("  win: |\n", stdout)
            self.assertRegex(stdout, r"(?m)^    № +temperature$")
            self.assertRegex(stdout, r"(?m)^    \d+ +0\.2$")
        self.assertRegex(stdout, r"(?m)^    № +exact +sec$")
        eval_output = stdout.split("  win: |", maxsplit=1)[0]
        rows = re.findall(r"(?m)^ {4,}\d+ +[^\n]*$", eval_output)
        self.assertEqual(len(rows), len(outcomes))
        self.assertNotRegex(stdout, r"(?m)^ {4,}\d+ +[^\n]*\n\n {4,}\d+ +")
        for output in (stdout, stderr):
            self.assertNotIn("\x1b[", output)
            self.assertNotIn("\t", output)
        self.assertNotRegex(stdout, r"(?m)^# .*base-\d+")

    def pty_run(self, stdout=None):
        return stdout

    def run_dir(self, stderr):
        runs = list((self.state / "ryskat" / "runs").glob("*"))
        self.assertEqual(len(runs), 1, stderr)
        return runs[0]

    def test_tournament_interrupts_and_terminal_progress(self):
        child = self.root / "slow-uzda"
        write(child, "#!/bin/sh\nexec sleep 30\n")
        child.chmod(0o700)
        self.env.update(UZDA_BIN=str(child), PROVIDER_URL="http://127.0.0.1:1/v1")
        arena = self.root / "arena.yaml"
        text = read(arena)
        start = text.index("stages:\n")
        write(
            arena,
            text[:start] + "stages:\n  - {stage: screen, by: exact, keep: 1}\n"
            "  - {stage: final, by: exact, keep: 1}\n",
        )

        master, slave = pty.openpty()
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 24, 40, 0, 0))
        self.addCleanup(os.close, master)
        self.addCleanup(os.close, slave)
        with subprocess.Popen(
            [self.binaries["ryskat"], "run", arena],
            cwd=self.root,
            env=self.env,
            stdout=slave,
            stderr=subprocess.PIPE,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        ) as proc:
            output = bytearray()

            def await_progress(label, start=0):
                deadline = time.monotonic() + 5
                while (
                    label not in re.sub(rb"\x1b\[[0-9;?]*[A-Za-z]", b"", output[start:])
                    and (remaining := deadline - time.monotonic()) > 0
                ):
                    if select.select([master], [], [], remaining)[0]:
                        output.extend(os.read(master, 8192))
                plain = re.sub(rb"\x1b\[[0-9;?]*[A-Za-z]", b"", output[start:])
                self.assertIn(label, plain)

            try:
                await_progress("№1 on search".encode())
                transition_start = len(output)
                proc.send_signal(signal.SIGINT)
                await_progress(b"- stage: final # 3 candidates", transition_start)
                await_progress("№1 on search".encode(), transition_start)
                proc.send_signal(signal.SIGINT)
                _, stderr = proc.communicate(timeout=5)
            finally:
                if proc.poll() is None:
                    os.killpg(proc.pid, signal.SIGKILL)

        self.assertIn(b"interrupted", stderr)
        self.assertGreater(proc.returncode, 0)
        self.assertIn(b"screen: skipped; next round gets the same 3 candidates", output)
        plain = re.sub(rb"\x1b\[[0-9;?]*[A-Za-z]", b"", output)
        self.assertIn(b"- stage: screen \x1b[2;3m# 1x3 candidates", output)
        self.assertIn(b"- stage: final \x1b[2;3m# 3 candidates", output)
        self.assertNotIn(b"# grid:", plain)
        self.assertIn(b"\x1b[?7l", output)
        self.assertIn(b"\r\x1b[2K", output)
        live_rows = [
            line
            for line in plain.decode("utf-8").split("\r")
            if re.match(r"[|/\\\\-] №\d+ on search", line)
        ]
        self.assertTrue(live_rows)
        self.assertLessEqual(max(map(len, live_rows)), 40)
        self.assertTrue(all("[" not in line and "]" not in line for line in live_rows))
        labels = [re.search(r" on (.*?) ", line) for line in live_rows]
        self.assertTrue(all(label is not None for label in labels))
        self.assertTrue(all(len(label.group(1)) <= 12 for label in labels if label))
        bars = [re.search(r" ([█▏▎▍▌▋▊▉░]+) \d+/\d+$", line) for line in live_rows]
        self.assertTrue(all(bar and len(bar.group(1)) == 12 for bar in bars))
        self.assertIn(b"harness=base  temperature=0.1", plain)
        self.assertNotIn(b"# harness=base", plain)
        status_start = output.index(b"harness=base  temperature=0.1")
        status_end = output.index(b"\n", status_start)
        cleared_status = output.find(b"\r\x1b[2K\x1b[1A\r\x1b[2K", status_end)
        self.assertGreaterEqual(cleared_status, status_end)
        self.assertNotIn(b"[exact] on", plain)
        self.assertIn(b"\x1b[1;35m", output)
        self.assertIn(b"\x1b[1;36m", output)
        self.assertIn(b"\x1b[2;34m", output)

    def test_process_timeout_covers_blocked_stdin(self):
        child = self.root / "blocked-uzda"
        write(child, "#!/bin/sh\nexec sleep 30\n")
        child.chmod(0o700)
        self.env.update(UZDA_BIN=str(child), PROVIDER_URL="http://127.0.0.1:1/v1")
        arena = self.root / "arena.yaml"
        harness = self.root / "harness.yaml"
        write(harness, read(harness).replace("time: 10", "time: 1"))
        dataset = self.root / "search.yaml"
        tasks = json.loads(read(dataset))
        alpha = next(task for task in tasks if task["name"] == "alpha")
        alpha["input"] = "x" * (2 * 1024 * 1024)
        write(dataset, json.dumps([alpha]))
        arena = self.root / "arena.yaml"
        text = read(arena).replace("  - {name: tools, path: tools.yaml}\n", "")
        text = text.replace("[0.1, 0.2, 0.3]", "[0.1]")
        write(arena, text)
        _, stderr = self.cli("ryskat", "run", "./arena.yaml", expect_failure=True)
        run = self.run_dir(stderr)
        self.assertIn("no candidate met the selection requirements", stderr)
        self.assertIn("winner: null", read(run / "best.yaml"))
        usages = list(run.glob("results/*/*/*/*/usage.yaml"))
        self.assertEqual(
            usages,
            [run / "results" / candidate_id(0.1) / "search/alpha/trial-1/usage.yaml"],
        )
        self.assertIn("status: timeout", read(usages[0]))
        wall_match = re.search(r"(?m)^wall: (\S+)", read(usages[0]))
        if wall_match is None:
            self.fail("usage record has no wall time")
        self.assertLess(float(wall_match.group(1)), 8)

    def test_pipeline_and_cache(self):
        self.env.pop("PROVIDER_MODEL")
        with provider() as (url, requests, errors):
            harness = self.root / "harness.yaml"
            write(
                harness,
                read(harness)
                .replace("http://127.0.0.1:1/v1", url)
                .replace("    id: unpatched-model\n", ""),
            )
            stdout, stderr = self.cli("ryskat", "run", "./arena.yaml")
        self.assertEqual(errors, [], stderr)
        self.assertEqual(
            Counter(requests),
            Counter(
                (temperature, task, has_result)
                for temperature in TEMPERATURES
                for task in ANSWERS
                for has_result in ((False, True) if task == TOOL_TASK else (False,))
            ),
            stderr,
        )
        run = self.run_dir(stderr)
        source = self.root / "trace-batch"
        for temperature in TEMPERATURES:
            candidate = candidate_id(temperature)
            for dataset, tasks in DATASETS.items():
                for name in tasks:
                    result = run / "results" / candidate / dataset / name / "trial-1"
                    reply, finish = expected_reply(temperature, name)
                    usage, metric, trace = (
                        read(result / "usage.yaml"),
                        read(result / "metric.yaml"),
                        read(result / "trace.yaml"),
                    )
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
                        self.assertIn(
                            f"checks:\n  exact: {str(reply == ANSWERS[name]).lower()}",
                            metric,
                        )
                        self.assertIn("error: null", metric)
                    if name == TOOL_TASK:
                        self.assertIn(
                            f"- tool:\n    {TOOL_NAME}:\n      args: {{}}\n      ok: true\n      output: {TOOL_OUTPUT}\n",
                            trace,
                        )
                    batch = source / candidate / dataset / name
                    batch.mkdir(parents=True)
                    shutil.copyfile(result / "trace.yaml", batch / "data.yaml")
                    shutil.copyfile(result / "usage.yaml", batch / "usage.yaml")
        winner = candidate_id(0.2)
        self.check_run_tables(
            stdout,
            stderr,
            run,
            [("0.50", "eliminated"), ("1.00", "selected"), ("0.50", "eliminated")],
            "2",
        )
        self.assertRegex(read(run / "best.yaml"), rf"(?m)^winner: {re.escape(winner)}$")
        self.assertIn(f"## Winner\n\n`{winner}`", read(run / "report.md"))
        self.check_zhereb()

    def test_promotion_compares_selected_candidate_to_its_baseline(self):
        arena = self.root / "arena.yaml"
        text = read(arena).replace("stages:\n", "policy: {promote: better}\nstages:\n")
        write(arena, text)
        original_harness = read(self.root / "harness.yaml")
        with provider() as (url, requests, errors):
            self.env["PROVIDER_URL"] = url
            write(
                self.root / "harness.yaml",
                original_harness.replace("http://127.0.0.1:1/v1", url).replace(
                    "    id: unpatched-model\n", ""
                ),
            )
            _, stderr = self.cli("ryskat", "run", "./arena.yaml")

        self.assertEqual(errors, [], stderr)
        self.assertEqual(
            read(self.root / "harness.yaml"),
            original_harness.replace("http://127.0.0.1:1/v1", url).replace(
                "    id: unpatched-model\n", ""
            ),
        )
        run = self.run_dir(stderr)
        baseline_rows = list(run.glob("results/baseline-base/*/*/trial-1/usage.yaml"))
        self.assertEqual(len(baseline_rows), len(ANSWERS))
        promoted = run / "promoted/base"
        self.assertTrue((promoted / "harness.yaml").is_file())
        promotion = read(promoted / "promotion.yaml")
        self.assertIn("metric: exact", promotion)
        self.assertIn("source_modified: false", promotion)
        self.assertTrue(
            any(
                request[0] == 0.0
                for request in requests
                if isinstance(request[0], float)
            )
        )

    def test_unselected_judge_is_not_called(self):
        judge_harness = self.root / "judge.yaml"
        write(judge_harness, read(self.root / "harness.yaml"))
        arena = self.root / "arena.yaml"
        text = read(arena).replace(
            "metrics:\n",
            "judges:\n  - {name: quality, harness: judge.yaml}\n"
            "metrics:\n  - {name: quality, judge: quality}\n",
        )
        write(arena, text)
        with provider() as (url, requests, errors):
            self.env["PROVIDER_URL"] = url
            write(
                judge_harness,
                read(judge_harness)
                .replace("http://127.0.0.1:1/v1", url)
                .replace("    id: unpatched-model\n", ""),
            )
            _, stderr = self.cli("ryskat", "run", "./arena.yaml")
        self.assertEqual(errors, [], stderr)
        self.assertFalse(any(request[0] == "judge" for request in requests))

    def test_execution_and_judge_results_are_reused_across_stages(self):
        judge_harness = self.root / "judge.yaml"
        write(judge_harness, read(self.root / "harness.yaml"))
        arena = self.root / "arena.yaml"
        text = read(arena).replace(
            "metrics:\n",
            "judges:\n  - {name: quality, harness: judge.yaml}\n"
            "metrics:\n  - {name: quality, judge: quality}\n",
        )
        text = text.replace(
            "  - stage: final\n    metrics: [exact, wall]\n    gates:\n      - exact: 0.3\n    by: exact\n    keep: 1\n",
            "  - stage: screen\n    metrics: [quality]\n    by: quality\n    keep: 1\n"
            "  - stage: final\n    metrics: [quality]\n    by: quality\n    keep: 1\n",
        )
        write(arena, text)
        with provider() as (url, requests, errors):
            self.env["PROVIDER_URL"] = url
            write(
                judge_harness,
                read(judge_harness)
                .replace("http://127.0.0.1:1/v1", url)
                .replace("    id: unpatched-model\n", ""),
            )
            _, stderr = self.cli("ryskat", "run", "./arena.yaml")
        self.assertEqual(errors, [], stderr)
        candidate_calls = [
            request for request in requests if isinstance(request[0], float)
        ]
        judge_calls = [request for request in requests if request[0] == "judge"]
        self.assertEqual(len(candidate_calls), 15)
        self.assertEqual(len(judge_calls), 6)
        run = self.run_dir(stderr)
        final_judges = list(
            run.glob("rounds/final/results/*/*/*/trial-1/judge-quality.json")
        )
        self.assertEqual(len(final_judges), 4)

    def test_judge_only_runs_when_selected_and_affects_selection(self):
        judge_harness = self.root / "judge.yaml"
        write(judge_harness, read(self.root / "harness.yaml"))
        arena = self.root / "arena.yaml"
        text = read(arena).replace(
            "metrics:\n",
            "judges:\n  - {name: quality, harness: judge.yaml}\n"
            "metrics:\n  - {name: quality, judge: quality}\n",
        )
        text = text.replace("metrics: [exact, wall]", "metrics: [exact, quality]")
        text = text.replace("by: exact", "by: quality")
        write(arena, text)
        with provider() as (url, requests, errors):
            self.env["PROVIDER_URL"] = url
            write(
                judge_harness,
                read(judge_harness)
                .replace("http://127.0.0.1:1/v1", url)
                .replace("    id: unpatched-model\n", ""),
            )
            stdout, stderr = self.cli("ryskat", "run", "./arena.yaml")
        self.assertEqual(errors, [], stderr)
        self.assertEqual(
            len([request for request in requests if request[0] == "judge"]), 6
        )
        self.assertIn("# winner: 2", stdout)
        run = self.run_dir(stderr)
        judge_artifacts = list(run.glob("results/*/*/*/trial-1/judge-quality.json"))
        self.assertEqual(len(judge_artifacts), 12)
        judge_scores = [json.loads(read(path))["score"] for path in judge_artifacts]
        self.assertIn(9.0, judge_scores)
        self.assertIn(-2.0, judge_scores)

    def test_probe_scalars_and_opaque_output_are_persisted(self):
        probe = self.root / "probe.py"
        write(
            probe,
            "import json,sys\np=json.load(sys.stdin)\nprint(json.dumps({'score': 1 if p['answer'] == p['expected'] else 0, 'detail': {'source': 'fixture'}}))\n",
        )
        arena = self.root / "probe-arena.yaml"
        write(
            arena,
            "harnesses:\n  - {name: base, harness: harness.yaml}\ndatasets:\n  - {name: search, path: search.yaml}\nprobes:\n  - name: quality\n    run: [python3, probe.py]\n    fields: {score: number}\nmetrics:\n  - {name: score, probe: quality, field: score}\nstages:\n  - {stage: final, by: score, keep: 1}\n",
        )
        with provider() as (url, _requests, errors):
            self.env["PROVIDER_URL"] = url
            stdout, stderr = self.cli("ryskat", "run", "./probe-arena.yaml")
        self.assertEqual(errors, [], stderr)
        run = self.run_dir(stderr)
        artifacts = list(run.glob("results/*/*/*/trial-1/probe-quality.json"))
        self.assertEqual(len(artifacts), 2)
        self.assertIn('"source": "fixture"', read(artifacts[0]))
        self.assertIn("# winner:", stdout)

    def test_improvement_budget_runs_complete_smith_cycles(self):
        prompt = "\nprompts:\n  - {name: base, text: Improve the candidate.}\n"
        write(self.root / "harness.yaml", read(self.root / "harness.yaml") + prompt)
        write(self.root / "smith.yaml", read(self.root / "harness.yaml"))
        arena = self.root / "arena.yaml"
        smith = (
            "smiths:\n"
            "  - name: mutate\n"
            "    harness: smith.yaml\n"
            '    allow: ["prompts[base].text"]\n'
            "    children: 1\n"
        )
        text = read(arena).replace("stages:\n", f"{smith}stages:\n")
        text = text.replace(
            "  - stage: final\n",
            "  - stage: screen\n    metrics: [exact]\n    by: exact\n    keep: 1\n  - stage: final\n    smith: mutate\n",
        )
        text += "\nbudget: {runs: 2}\npolicy: {sample: 2, seed: 7}\n"
        write(arena, text)
        with provider() as (url, requests, errors):
            self.env["PROVIDER_URL"] = url
            harness = self.root / "smith.yaml"
            write(
                harness,
                read(harness)
                .replace("http://127.0.0.1:1/v1", url)
                .replace("    id: unpatched-model\\n", ""),
            )
            _, stderr = self.cli("ryskat", "run", "./arena.yaml")
        self.assertEqual(errors, [], stderr)
        self.assertEqual(sum(request[0] == "smith" for request in requests), 2)
        run = self.run_dir(stderr)
        smith_artifacts = list(run.glob("candidates/*-mutate-1/smith.json"))
        self.assertEqual(len(smith_artifacts), 2)
        round_names = {path.name for path in (run / "rounds").iterdir()}
        self.assertIn("final-2", round_names)
        self.assertTrue((run / "rounds" / "final-2" / "results").is_dir())

    def test_smith_expands_selected_parent_between_stages(self):
        prompt = "\nprompts:\n  - {name: base, text: Improve the candidate.}\n"
        write(self.root / "harness.yaml", read(self.root / "harness.yaml") + prompt)
        write(self.root / "smith.yaml", read(self.root / "harness.yaml"))
        arena = self.root / "arena.yaml"
        smith = (
            "smiths:\n"
            "  - name: mutate\n"
            "    harness: smith.yaml\n"
            '    allow: ["prompts[base].text"]\n'
            "    children: 1\n"
        )
        text = read(arena).replace("stages:\n", f"{smith}stages:\n")
        text = text.replace(
            "  - stage: final\n",
            "  - stage: screen\n    metrics: [exact]\n    by: exact\n    keep: 1\n  - stage: final\n    smith: mutate\n",
        )

        write(arena, text)
        with provider() as (url, requests, errors):
            self.env["PROVIDER_URL"] = url
            harness = self.root / "smith.yaml"
            write(
                harness,
                read(harness)
                .replace("http://127.0.0.1:1/v1", url)
                .replace("    id: unpatched-model\n", ""),
            )
            _, stderr = self.cli("ryskat", "run", "./arena.yaml")
        self.assertEqual(errors, [], stderr)
        smith_requests = [request[1] for request in requests if request[0] == "smith"]
        self.assertEqual(len(smith_requests), 1)
        parent = smith_requests[0]["parent"]
        self.assertEqual(parent["evaluation"]["stage"], "screen")
        self.assertIn("exact", parent["evaluation"]["metrics"])
        self.assertIn("temperature", parent["sweep_labels"])
        self.assertEqual(len(smith_requests[0]["selected_candidates"]), 1)
        self.assertEqual(smith_requests[0]["mutation"]["child_number"], 1)
        self.assertTrue(smith_requests[0]["mutation"]["direction"])
        run = self.run_dir(stderr)
        lineage = list(run.glob("candidates/*-mutate-1/origin.yaml"))
        self.assertEqual(len(lineage), 1)
        self.assertIn("parent:", read(lineage[0]))
        smith_artifacts = list(run.glob("candidates/*-mutate-1/smith.json"))
        self.assertEqual(len(smith_artifacts), 1)
        smith_record = json.loads(read(smith_artifacts[0]))
        self.assertEqual(
            smith_record["input"]["parent"]["evaluation"]["stage"], "screen"
        )
        self.assertIn("trace", smith_record)

    def test_trace_replay_uses_defaults_without_spawning_agent(self):
        for candidate, answers in {
            "replay-a": (
                ANSWERS["alpha"],
                ANSWERS["beta"],
                ANSWERS["gamma"],
                ANSWERS[TOOL_TASK],
            ),
            "replay-b": (
                "wrong",
                ANSWERS["beta"],
                ANSWERS["gamma"],
                ANSWERS[TOOL_TASK],
            ),
        }.items():
            path = self.root / f"{candidate}.yaml"
            records = []
            for dataset, tasks in DATASETS.items():
                for task in tasks:
                    answer = answers[list(ANSWERS).index(task)]
                    records.append(
                        {
                            "dataset": dataset,
                            "task": task,
                            "conversation": [{"role": "assistant", "content": answer}],
                        }
                    )
            write(path, json.dumps(records))
        arena = self.root / "replay.yaml"
        write(
            arena,
            "datasets:\n  - {name: search, path: search.yaml}\n  - {name: tools, path: tools.yaml}\nmetrics:\n  - {name: exact, calc: exact_normal}\ntraces:\n  - {name: replay-a, path: replay-a.yaml}\n  - {name: replay-b, path: replay-b.yaml}\n",
        )
        validated, stderr = self.cli("ryskat", "validate", "./replay.yaml")
        self.assertIn("valid: 2 candidates, 4 tasks", validated, stderr)
        master, slave = pty.openpty()
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 24, 80, 0, 0))
        with subprocess.Popen(
            [self.binaries["ryskat"], "run", "./replay.yaml"],
            cwd=self.root,
            env=self.env,
            stdout=slave,
            stderr=subprocess.PIPE,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        ) as proc:
            os.close(slave)
            output = bytearray()
            while True:
                ready, _, _ = select.select([master], [], [], 5)
                if not ready:
                    if proc.poll() is not None:
                        break
                    self.fail("trace replay timed out")
                try:
                    output.extend(os.read(master, 8192))
                except OSError:
                    break
            stderr = proc.communicate(timeout=5)[1].decode()
        os.close(master)
        self.assertEqual(proc.returncode, 0, stderr)
        plain = (
            re.sub(rb"\x1b\[[0-9;?]*[A-Za-z]", b"", output)
            .replace(b"\r\n", b"\n")
            .replace(b"\r", b"")
        )
        self.assertIn(b"- stage: select # 2 candidates", plain)
        self.assertNotIn(b"# grid:", plain)
        self.assertIn(b"# winner: 1", plain)
        self.assertIn(b"  win: |", plain)
        rows = re.findall(rb"(?m)^ {4,}[12] +[^\n]*$", plain)
        self.assertEqual(len(rows), 2, plain.decode(errors="replace"))
        self.assertNotRegex(plain, rb"(?m)^ {4,}1 +[^\n]*\n\n {4,}2 +")
        run = next((self.state / "ryskat" / "runs").glob("*"))
        self.assertEqual(
            len(list(run.glob("results/replay-a/*/*/trial-1/usage.yaml"))), 4
        )
        self.assertNotIn(b"spawn", output)

    def test_all_executions_fail_to_spawn(self):
        missing = self.root / "missing-uzda"
        self.env["UZDA_BIN"] = str(missing)
        with provider() as (url, requests, errors):
            self.env["PROVIDER_URL"] = url
            stdout, stderr = self.cli(
                "ryskat", "run", "./arena.yaml", expect_failure=True
            )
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
                    result = run / "results" / candidate / dataset / task / "trial-1"
                    usage = read(result / "usage.yaml")
                    self.assertIn("status: failed", usage)
                    self.assertRegex(
                        usage, rf"(?m)^reason: .*spawn {re.escape(str(missing))}"
                    )
                    metric = read(result / "metric.yaml")
                    self.assertIn("error: runner_error", metric)
                    self.assertRegex(metric, rf"(?m)^dataset: {dataset}$")
                    self.assertNotRegex(metric, r"(?m)^pass:")
                    self.assertFalse((result / "answer.txt").exists())

    def check_zhereb(self):
        write(
            self.root / "manifest.yaml",
            """\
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
""",
        )
        self.cli("zhereb", "build", "./manifest.yaml")
        export = self.root / "exported.yaml"
        first = export.read_bytes()
        for task, answer in ANSWERS.items():
            self.assertIn(f"--fixture {task}".encode(), first)
            self.assertIn(answer.encode(), first)
        self.assertIn(f"output: {TOOL_OUTPUT}".encode(), first)
        self.assertIn(b"wrong reply", first)
        self.assertNotIn(b"partial reply", first)
        locks = list((self.state / "zhereb" / "locks").glob("*.json"))
        self.assertEqual(len(locks), 1)
        first_lock = json.loads(read(locks[0]))
        self.assertEqual(set(first_lock["nodes"]), {"successful", "export"})
        log = self.root / "executions.log"
        self.assertEqual(read(log), "executed\n")
        export.unlink()
        self.cli("zhereb", "build", "./manifest.yaml")
        self.assertEqual(export.read_bytes(), first)
        self.assertEqual(read(log), "executed\n")
        self.assertEqual(json.loads(read(locks[0])), first_lock)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=Path("target/debug"))
    args = parser.parse_args()
    PipelineTest.binaries = {
        name: (args.bin_dir / name).resolve() for name in ("ryskat", "uzda", "zhereb")
    }
    unittest.main(argv=[__file__])
