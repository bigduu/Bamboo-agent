#!/usr/bin/env python3
"""Measure real Bamboo CLI tool turnaround against deterministic local SSE replies.

Run with Python 3.10+ on Unix. Use a trusted local binary. Each run uses a
private HOME, data directory and workspace. Automatic plugin downloads
are disabled. Commands only sleep and update a
fixture file in the private workspace.
Example: python3 scripts/benchmark_tool_rounds.py target/debug/bamboo --wide
"""

import argparse
import concurrent.futures
import hashlib
import http.server
import json
import math
import pathlib
import platform
import re
import sqlite3
import statistics
from contextlib import ExitStack, closing
import subprocess
import tempfile
import threading
import time


def batches(work, rounds, wide):
    def read(i):
        path = work / f"f{i}.txt"
        path.write_text(f"File {i}\n")
        return ("Read", {"file_path": str(path)})

    def command(seconds):
        return ("exec_command", {"cmd": f"/bin/sleep {seconds}"})

    plan = []
    if not wide:
        plan = [
            [("discover_capabilities", {"query": "Sleep"})],
            [("Sleep", {"seconds": t}) for t in (0.1, 0.3, 0.5)],
            [command(t) for t in (0.2, 0.3, 0.4)],
            [
                read(-1),
                read(-2),
                (
                    "exec_command",
                    # A real write fences both pairs of reads. A bare literal
                    # sleep would be eligible for independent scheduling.
                    {"cmd": "/bin/sleep 0.1 && echo updated > f-3.txt"},
                ),
                read(-3),
                read(-4),
            ],
        ]
    widths = [2, 4, 8, 16, 32] if wide else [1, 3, 3, 1] * rounds
    offset = 0
    for width in widths:
        plan.append([read(i) for i in range(offset, offset + width)])
        offset += width
    return plan


def check(value, message):
    if not value:
        raise RuntimeError(message)


def mock_handler(plan, timeline, rate, before_reply=None):
    class Provider(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(
                b'{"object":"list","data":[{"id":"gpt-4o","object":"model"}]}'
            )

        def do_POST(self):
            arrival = time.monotonic()
            req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            check(req.get("stream") and req.get("tools"), "unexpected model request")
            index = len(timeline)
            check(index <= len(plan), "unexpected retry")
            row = {
                "arrival": arrival,
                "returned": [
                    m["tool_call_id"]
                    for m in req["messages"]
                    if m.get("role") == "tool"
                ],
            }
            timeline.append(row)
            if before_reply:
                before_reply(index)
            calls = plan[index] if index < len(plan) else []
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()

            def send(delta, finish=None):
                item = {
                    "id": f"chatcmpl-{index + 1}",
                    "created": int(time.time()),
                    "object": "chat.completion.chunk",
                    "model": "gpt-4o",
                    "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
                }
                self.wfile.write(f"data: {json.dumps(item)}\n\n".encode())

            stream_test = calls and calls[0][0] == "Sleep"
            if stream_test:
                start = time.monotonic()
                for n in range(2000):
                    time.sleep(max(0, start + n / rate - time.monotonic()))
                    send({"content": " ping"})
                row["stream_s"] = time.monotonic() - start
            if calls:
                send(
                    {
                        "role": "assistant",
                        "tool_calls": [
                            {
                                "index": i,
                                "type": "function",
                                "id": f"call_{index + 1}_{i}",
                                "function": {
                                    "name": name,
                                    "arguments": json.dumps(args),
                                },
                            }
                            for i, (name, args) in enumerate(calls)
                        ],
                    }
                )
            else:
                send({"role": "assistant", "content": "Done."})
            if stream_test:
                time.sleep(0.4)
            send({}, "tool_calls" if calls else "stop")
            self.wfile.write(b"data: [DONE]\n\n")
            row["sent"] = time.monotonic()

    return Provider


def lifecycles(ids, events, mixed):
    """Measure CLI lifecycle overlap separately from ordered result delivery."""
    started = set()
    active = set()
    finished = {}
    elapsed = {}
    completed = {}
    peak = 0
    early = False
    for at, event in events:
        key = event["tool_call_id"]
        kind = event["type"]
        if kind == "tool_start":
            check(key not in started, f"duplicate start for {key}")
            if mixed:
                barrier = ids[2]
                if key == barrier:
                    check(
                        set(finished) == set(ids[:2]), "command crossed earlier reads"
                    )
                elif key in ids[3:]:
                    check(barrier in finished, "read crossed command")
            started.add(key)
        elif kind == "tool_lifecycle":
            phase = event["phase"]
            if phase == "begin":
                check(
                    key in started and key not in active and key not in finished,
                    f"unexpected lifecycle begin for {key}",
                )
                active.add(key)
                peak = max(peak, len(active))
            elif phase == "finished":
                check(key in active, f"unexpected lifecycle finish for {key}")
                active.remove(key)
                finished[key] = at
                elapsed[key] = event.get("elapsed_ms")
            elif phase in ("error", "cancelled"):
                raise RuntimeError(f"unsuccessful lifecycle for {key}")
        elif kind == "tool_complete":
            check(key in finished, f"completion before finish for {key}")
            check(key not in completed, f"duplicate completion for {key}")
            if not completed:
                early = len(finished) < len(ids)
            completed[key] = at
    check(not active and set(finished) == set(ids), "missing finished lifecycle")
    check(list(completed) == ids, "missing or unordered tool results")
    return {
        "peak": peak,
        "first_complete_before_last_finish": early,
        "lifecycle_ms": [elapsed[k] for k in ids],
        "finish_to_complete_ms": [(completed[k] - finished[k]) * 1000 for k in ids],
    }


DEFERRED = 'phase="observation_intent_deferred"'
CONFIRMED = 'phase="observation_confirmed"'


def persistence_spans(log, count):
    """Assign paired native observations to the call that produced them."""
    spans = re.sub(r"\x1b\[[\d;]*m", "", log).split("OpenAI request protocol=")
    check(len(spans) == count + 2, "unexpected number of request spans")
    for index in range(1, count + 1):
        # A paired checkpoint can finish while the next response is private.
        # Move only its prefix, leaving the next round and final saves in place.
        span = spans[index]
        if DEFERRED in span and CONFIRMED not in span:
            prefix, marker, rest = spans[index + 1].partition(CONFIRMED)
            check(marker and DEFERRED not in prefix, f"unconfirmed batch {index}")
            spans[index] += "\n" + prefix + marker
            spans[index + 1] = rest
        span = spans[index]
        check(
            span.count(DEFERRED) == span.count(CONFIRMED) <= 1
            and span.find(DEFERRED) <= span.find(CONFIRMED),
            f"ambiguous checkpoint in batch {index}",
        )
    check(
        not any(marker in spans[-1] for marker in (DEFERRED, CONFIRMED)),
        "orphan checkpoint marker",
    )
    return spans


def check_read_checkpoint(row):
    expected = 1 if row["paired_checkpoint"] else 2
    check(
        row["empty_inbox_checks"] == 1
        and row["full_lock_acquisitions"] == row["commits"] == expected,
        f"unexpected empty Inbox or checkpoint path in batch {row['batch']}",
    )


def analyze(plan, timeline, events, log):
    check(len(timeline) == len(plan) + 1, "provider did not reach final response")
    check(
        any(
            e.get("type") == "result" and e.get("status") == "finished"
            for _, e in events
        ),
        "missing terminal success",
    )
    stream = next((row for row in timeline if "stream_s" in row), None)
    text = "".join(e["content"] for _, e in events if e["type"] == "token")
    check(text == (" ping" * 2000 if stream else "") + "Done.", "stream text mismatch")
    spans = persistence_spans(log, len(plan))
    rows = []
    for i, calls in enumerate(plan, 1):
        if calls[0][0] == "discover_capabilities":
            continue
        ids = [f"call_{i}_{j}" for j in range(len(calls))]
        relevant = [(t, e) for t, e in events if e.get("tool_call_id") in ids]
        starts = [(t, e) for t, e in relevant if e["type"] == "tool_start"]
        done = [
            (t, e)
            for t, e in relevant
            if e["type"] == "tool_complete" and e["result"]["success"]
        ]
        check(
            [e["tool_call_id"] for _, e in done] == ids,
            f"missing/failed/out-of-order completions in {i}",
        )
        check(
            timeline[i]["returned"][-len(ids) :] == ids
            and [key for key in timeline[i]["returned"] if key in ids] == ids,
            f"unpaired provider results in {i}",
        )
        mixed = len({name for name, _ in calls}) > 1
        timings = lifecycles(ids, relevant, mixed)
        if mixed:
            changed = pathlib.Path(calls[3][1]["file_path"])
            check(changed.read_text() == "updated\n", "barrier write missing")
        for _, e in done:
            name, args = calls[ids.index(e["tool_call_id"])]
            output = e["result"]["result"]
            if name == "exec_command":
                check(
                    json.loads(output).get("exit_code") == 0, "command did not complete"
                )
            if name == "Read":
                check(
                    output.rstrip().endswith(
                        pathlib.Path(args["file_path"]).read_text().rstrip()
                    ),
                    "wrong read result",
                )
        commits = [
            int(n)
            for n in re.findall(
                r'save_type="full" phase="durable_commit".*?total_ms=(\d+)', spans[i]
            )
        ]
        # The durable_commit span covers either a full replacement or
        # a checkpoint append. Report the physical path separately.
        appends = re.findall(
            r'phase="checkpoint_append" delta_bytes=(\d+) manifest_bytes=(\d+)',
            spans[i],
        )
        waits = [
            int(n)
            for n in re.findall(
                r'save_type="full" phase="session_lock_acquired".*?lock_wait_ms=(\d+)',
                spans[i],
            )
        ]
        observations = re.findall(
            r'phase="root_inbox_observation" empty=(true|false) actor_us=(\d+) total_us=(\d+)',
            spans[i],
        )
        check(commits and waits, f"missing persistence diagnostics in batch {i}")
        if mixed:
            check(
                DEFERRED not in spans[i] and len(commits) >= 2,
                "expected separate intent and result commits for the write",
            )
        sent = timeline[i - 1]["sent"]
        arrival = timeline[i]["arrival"]
        first = starts[0][0]
        last = done[-1][0]
        rows.append(
            {
                "batch": i,
                "tools": [n for n, _ in calls],
                **timings,
                "provider_ms": (sent - timeline[i - 1]["arrival"]) * 1000,
                "before_ms": (first - sent) * 1000,
                "tool_ms": (last - first) * 1000,
                "after_ms": (arrival - last) * 1000,
                "round_ms": (arrival - sent) * 1000,
                "paired_checkpoint": DEFERRED in spans[i],
                "commits": len(commits),
                "full_lock_acquisitions": len(waits),
                "runtime_lock_acquisitions": spans[i].count(
                    'save_type="runtime" phase="session_lock_acquired"'
                ),
                "empty_inbox_checks": sum(
                    flag == "true" for flag, _, _ in observations
                ),
                "inbox_observation_us": (
                    sum(int(total) for _, _, total in observations)
                    if observations
                    else None
                ),
                "checkpoint_appends": len(appends),
                "checkpoint_bytes": sum(int(delta) for delta, _ in appends),
                "manifest_bytes": sum(int(full) for _, full in appends),
                "commit_ms": sum(commits),
                "max_wait_ms": max(waits),
            }
        )
    read = [r["round_ms"] for r in rows if set(r["tools"]) == {"Read"}]
    inspection = sorted(
        row["inbox_observation_us"] / 1000
        for row in rows
        if set(row["tools"]) == {"Read"} and row["inbox_observation_us"] is not None
    )
    return {
        "rows": rows,
        "read_inbox_samples": len(inspection),
        "read_inbox_p50_ms": statistics.median(inspection) if inspection else None,
        "read_inbox_p95_ms": (
            inspection[math.ceil(len(inspection) * 0.95) - 1] if inspection else None
        ),
        "stream_s": stream and stream["stream_s"],
        "read_p50_ms": statistics.median(read),
        "read_p95_ms": sorted(read)[math.ceil(len(read) * 0.95) - 1],
    }


def hold_writer(path, ready, complete):
    """Keep the writer busy across the terminal event without blocking stdout."""
    with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True)) as db:
        db.execute("BEGIN IMMEDIATE")
        ready.set()
        check(complete.wait(2), "tool progress stalled behind metrics")
        # Outlast the CLI's quiet window and polling interval within SQLite's
        # 5 s busy timeout. Closing the connection rolls back the empty write.
        time.sleep(2.5)
        return time.monotonic()


def audit_metrics(path, plan, session_id):
    """Validate durable rows after process exit, including duplicate aggregates."""
    expected = sorted(
        (f"call_{batch}_{i}", name, 1)
        for batch, calls in enumerate(plan, 1)
        for i, (name, _) in enumerate(calls)
        # Discovery is handled inside the model pipeline without tool events.
        if name != "discover_capabilities"
    )
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        check(
            db.execute("PRAGMA quick_check").fetchall() == [("ok",)],
            "invalid metrics database",
        )
        check(
            not db.execute("PRAGMA foreign_key_check").fetchall(), "orphan metrics rows"
        )
        sessions = db.execute(
            "SELECT session_id, status, total_rounds, tool_call_count FROM session_metrics"
        ).fetchall()
        rounds = db.execute(
            "SELECT status, count(*) FROM round_metrics WHERE session_id=? GROUP BY status",
            (session_id,),
        ).fetchall()
        tools = db.execute(
            "SELECT tool_call_id, tool_name, success FROM tool_call_metrics "
            "JOIN round_metrics USING (session_id, round_id) WHERE session_id=? ORDER BY tool_call_id",
            (session_id,),
        ).fetchall()
        check(
            sessions == [(session_id, "completed", len(plan) + 1, len(expected))]
            and rounds == [("success", len(plan) + 1)]
            and tools == expected,
            f"incomplete exit metrics: {sessions=}, {rounds=}, tools={len(tools)}, missing={sorted(set(expected) - set(tools))}",
        )


def run(args):
    with tempfile.TemporaryDirectory(prefix="tool-rounds-") as directory:
        root = pathlib.Path(directory).resolve()
        work = root / "work"
        work.mkdir()
        plan = batches(work, args.rounds, args.wide)
        timeline = []
        events = []
        siblings = [
            root / "data" / "sessions" / f"other-root-{i}" / "children"
            for i in range(args.sibling_roots)
        ]
        if siblings:
            # Keep fixture setup outside the CLI timeout and the timed requests.
            (root / "data" / "sessions").mkdir(parents=True)
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as setup:
                list(setup.map(lambda path: path.mkdir(parents=True), siblings))
        metrics = root / "data" / "metrics.db"
        blocker = None
        complete = threading.Event()

        def block_last_batches(index):
            nonlocal blocker
            if index == len(plan) - 2:
                ready = threading.Event()
                pool = stack.enter_context(
                    concurrent.futures.ThreadPoolExecutor(max_workers=1)
                )
                blocker = pool.submit(hold_writer, metrics, ready, complete)
                check(ready.wait(6), "metrics writer unavailable")

        handler = mock_handler(
            plan,
            timeline,
            args.rate,
            block_last_batches if args.block_metrics else None,
        )
        with (
            ExitStack() as stack,
            http.server.HTTPServer(("127.0.0.1", 0), handler) as server,
            (root / "err").open("w+") as err,
        ):
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            env = {
                "HOME": str(root),
                "PATH": "/usr/bin:/bin:/usr/sbin:/sbin",
                "BAMBOO_DATA_DIR": str(root / "data"),
                "BAMBOO_PLUGIN_OFFLINE": "1",
                "BAMBOO_OPENAI_MODEL": "gpt-4o",
                "BAMBOO_OPENAI_API_KEY": "local-mock",
                "NO_PROXY": "127.0.0.1,localhost",
                "BAMBOO_OPENAI_BASE_URL": f"http://127.0.0.1:{server.server_port}/v1",
            }
            cmd = [
                str(args.binary.resolve()),
                "-p",
                "Run the local timing probe and report done.",
                "--provider",
                "openai",
                "-m",
                "gpt-4o",
                "--workspace",
                str(work),
                "--data-dir",
                str(root / "data"),
                "--permission-mode",
                "bypass",
                "--timeout",
                str(args.timeout),
                "--stream-json",
                "--log-level",
                "debug",
            ]
            try:
                with subprocess.Popen(
                    cmd, cwd=work, env=env, stdout=subprocess.PIPE, stderr=err
                ) as proc:
                    deadline = threading.Timer(args.timeout + 30, proc.kill)
                    deadline.start()
                    try:
                        for line in proc.stdout:
                            event = json.loads(line)
                            events.append((time.monotonic(), event))
                            if args.block_metrics and event["type"] == "complete":
                                complete.set()
                            if args.consumer_ms:
                                time.sleep(args.consumer_ms / 1000)
                        check(proc.wait() == 0, f"Bamboo exited with {proc.returncode}")
                        exited = time.monotonic()
                    finally:
                        deadline.cancel()
            finally:
                server.shutdown()
                thread.join()
            err.seek(0)
            stats = analyze(plan, timeline, events, err.read())
            if args.audit_metrics or args.block_metrics:
                at, result = next((t, e) for t, e in events if e["type"] == "result")
                audit_metrics(metrics, plan, result["session_id"])
                if args.block_metrics:
                    check(
                        blocker is not None and blocker.result() <= at,
                        "CLI reported success with the metrics writer blocked",
                    )
                stats["final_response_to_exit_ms"] = (
                    exited - timeline[-1]["sent"]
                ) * 1000
            check(
                all(p.is_dir() for p in siblings), "sibling directory fixture changed"
            )
            if args.require_parallel:
                for row in stats["rows"]:
                    if set(row["tools"]) == {"Sleep"}:
                        check(
                            row["first_complete_before_last_finish"],
                            "fast Sleep result waited for all siblings",
                        )
                    if len(set(row["tools"])) == 1 and len(row["tools"]) > 1:
                        check(
                            row["peak"] > 1,
                            f"unexpected serial execution in batch {row['batch']}",
                        )
            if args.require_empty_inbox:
                for row in stats["rows"]:
                    if set(row["tools"]) == {"Read"}:
                        check_read_checkpoint(row)
            return stats


def positive(value):
    n = int(value)
    if n <= 0:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return n


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=pathlib.Path)
    parser.add_argument(
        "--wide",
        action="store_true",
        help="Run 2/4/8/16/32 reads instead of the streaming workload",
    )
    parser.add_argument(
        "--sessions", type=positive, default=1, help="Concurrent isolated CLI processes"
    )
    parser.add_argument(
        "--rounds", type=positive, default=5, help="Number of 1/3/3/1 read sequences"
    )
    parser.add_argument(
        "--rate", type=positive, default=1000, help="Target SSE deltas per second"
    )
    parser.add_argument(
        "--consumer-ms", type=positive, default=0, help="Delay after each CLI event"
    )
    parser.add_argument(
        "--require-parallel",
        action="store_true",
        help="Require lifecycle overlap and early completion of the shortest Sleep",
    )
    parser.add_argument(
        "--require-empty-inbox",
        action="store_true",
        help="Require one paired or two separate Read commits without extra full locks",
    )
    parser.add_argument("--timeout", type=positive, default=90)
    parser.add_argument(
        "--sibling-roots",
        type=positive,
        default=0,
        help="Add N synthetic sibling session directories with empty children directories",
    )
    parser.add_argument(
        "--audit-metrics", action="store_true", help="Check SQLite after CLI exit"
    )
    parser.add_argument(
        "--block-metrics",
        action="store_true",
        help="Hold the SQLite writer through the terminal event, then audit exit metrics",
    )
    args = parser.parse_args()
    digest = hashlib.sha256()
    with args.binary.open("rb") as binary:
        for block in iter(lambda: binary.read(1024 * 1024), b""):
            digest.update(block)
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.sessions) as pool:
        runs = list(pool.map(lambda _: run(args), range(args.sessions)))
    print(
        json.dumps(
            {
                "binary": args.binary.name,
                "binary_sha256": digest.hexdigest(),
                "machine": platform.machine(),
                "platform": platform.platform(),
                "target_rate": args.rate,
                "consumer_ms": args.consumer_ms,
                "sessions": args.sessions,
                "sibling_roots": args.sibling_roots,
                "runs": runs,
            },
            indent=2,
        )
    )
