#!/usr/bin/env python3
"""Measure real Bamboo CLI tool turnaround against deterministic local SSE replies.

Run with Python 3.10+ on Unix. Use a trusted local binary. Each run uses a
private HOME, data directory and workspace. The native CLI may bootstrap its
signed plugins over the network. Only fixture reads and /bin/sleep execute.
Example: python3 scripts/benchmark_tool_rounds.py target/debug/bamboo --wide
"""

import argparse
import concurrent.futures
import http.server
import json
import math
import pathlib
import platform
import re
import statistics
import sqlite3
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
                    {"cmd": "/bin/sleep 0.1", "assumption": {"defer": "settled"}},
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


def mock_handler(plan, timeline, rate):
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
    spans = re.sub(r"\x1b\[[\d;]*m", "", log).split("OpenAI request protocol=")
    check(len(spans) == len(plan) + 2, "unexpected number of request spans")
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
            sorted(e["tool_call_id"] for _, e in starts) == sorted(ids),
            f"missing/duplicate starts in {i}",
        )
        check(
            [e["tool_call_id"] for _, e in done] == ids,
            f"missing/failed/out-of-order completions in {i}",
        )
        check(
            timeline[i]["returned"][-len(ids) :] == ids,
            f"unpaired provider results in {i}",
        )
        mixed = len({name for name, _ in calls}) > 1
        finished = set()
        active = set()
        peak = 0
        for _, e in relevant:
            key = e["tool_call_id"]
            if e["type"] == "tool_start":
                if mixed:
                    j = ids.index(key)
                    barrier = ids[2]
                    if j == 2:
                        check(finished == set(ids[:2]), "command crossed earlier reads")
                    elif j > 2:
                        check(barrier in finished, "read crossed command")
                active.add(key)
                peak = max(peak, len(active))
            elif e["type"] == "tool_lifecycle" and e["phase"] == "finished":
                active.remove(key)
                finished.add(key)
        check(not active and finished == set(ids), "missing finished lifecycle")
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
        check(commits and waits, "missing persistence diagnostics")
        sent = timeline[i - 1]["sent"]
        arrival = timeline[i]["arrival"]
        first = starts[0][0]
        last = done[-1][0]
        rows.append(
            {
                "batch": i,
                "tools": [n for n, _ in calls],
                "peak": peak,
                "before_ms": (first - sent) * 1000,
                "tool_ms": (last - first) * 1000,
                "after_ms": (arrival - last) * 1000,
                "round_ms": (arrival - sent) * 1000,
                "commits": len(commits),
                "full_lock_acquisitions": len(waits),
                "runtime_lock_acquisitions": spans[i].count(
                    'save_type="runtime" phase="session_lock_acquired"'
                ),
                "empty_inbox_checks": sum(flag == "true" for flag, _, _ in observations),
                "inbox_observation_us": (
                    sum(int(total) for _, _, total in observations)
                    if observations else None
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


def distribution(values):
    """Nanoseconds in; milliseconds out. A missing sample is not zero."""
    ordered = sorted(values)
    return {
        "n": len(ordered),
        "p50_ms": statistics.median(ordered) / 1e6 if ordered else None,
        "p95_ms": ordered[math.ceil(len(ordered) * 0.95) - 1] / 1e6
        if ordered else None,
        "total_ms": sum(ordered) / 1e6 if ordered else None,
    }


def verify_metrics(data, plan):
    """Reopen only after clean process exit; never repair the measured DB."""
    path = data / "metrics.db"
    check(path.is_file(), "missing metrics database")
    expected = {
        (f"call_{i}_{j}", name)
        for i, calls in enumerate(plan, 1)
        for j, (name, _) in enumerate(calls)
    }
    with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as db:
        check(db.execute("PRAGMA quick_check").fetchall() == [("ok",)], "metrics quick_check failed")
        check(db.execute("PRAGMA foreign_key_check").fetchall() == [], "metrics foreign key check failed")
        rows = db.execute(
            "SELECT tool_call_id, tool_name, success, completed_at FROM tool_call_metrics"
        ).fetchall()
        actual = {(tool, name) for tool, name, _, _ in rows}
        check(len(rows) == len(expected) and actual == expected, "missing, duplicate or unexpected metrics tools")
        check(all(ok == 1 and completed for _, _, ok, completed in rows), "unfinished or failed metrics tool")
        sessions = db.execute(
            "SELECT status, completed_at, total_rounds, tool_call_count FROM session_metrics"
        ).fetchall()
        rounds = db.execute("SELECT status, completed_at FROM round_metrics").fetchall()
        check(len(sessions) == 1, "unexpected metrics session count")
        check(len(rounds) == len(plan) + 1, "missing or extra round metrics")
        check(all(status == "success" and completed for status, completed in rounds), "unfinished or failed round metric")
        check(sessions == [("completed", sessions[0][1], len(rounds), len(rows))]
              and sessions[0][1], "incomplete session aggregates")
        tool_rounds = dict(db.execute("SELECT tool_call_id, round_id FROM tool_call_metrics"))
    return {"tools": len(rows), "rounds": len(rounds), "sessions": len(sessions),
            "quick_check": "ok"}, tool_rounds


def metrics_timings(log, plan, rows, tool_rounds, require_drain):
    """Separate measured caller work and background work; never add nested phases."""
    samples = []
    for line in re.sub(r"\x1b\[[\d;]*m", "", log).splitlines():
        if "metrics timing" not in line:
            continue
        fields = {
            key: quoted or bare for key, quoted, bare in re.findall(
                r'(\w+)=(?:"([^"]*)"|([^ \t]+))', line
            )
        }
        keys = {"phase", "origin", "items", "elapsed_ns", "ok"}
        check(keys <= fields.keys(), "incomplete metrics timing record")
        check(fields["ok"] in ("true", "false"), "invalid metrics timing outcome")
        samples.append({**fields, "elapsed_ns": int(fields["elapsed_ns"]),
                        "items": int(fields["items"]), "ok": fields["ok"] == "true"})
    check(samples, "no metrics timing records (check env and debug tracing)")
    required = {"segment", "open", "sqlite_open", "close", "begin_immediate",
                "mutation_write", "commit", "blocking_queue", "caller_wait",
                "producer_enqueue", "foreground_tool_metrics"}
    check(required <= {s["phase"] for s in samples}, "missing required timing phases")
    groups = {}
    for sample in samples:
        groups.setdefault((sample["origin"], sample["phase"]), []).append(sample)
    summary = {
        f"{origin}.{phase}": {
            **distribution([s["elapsed_ns"] for s in group]),
            "success": sum(s["ok"] for s in group),
            "failures": sum(not s["ok"] for s in group),
        }
        for (origin, phase), group in sorted(groups.items())
    }
    segments = [s for s in samples if s["phase"] == "segment"]
    check(all(1 <= s["items"] <= 32 for s in segments), "invalid metrics segment size")
    check(not any(not s["ok"] for s in samples), "a measured metrics operation failed")
    drain = [s for s in samples if s["phase"] == "collector_drain"]
    if require_drain:
        check(drain, "collector drain trace missing; runtime may have exited before observation")
    # Match the actual foreground tool call IDs rather than assigning background
    # writes to a provider round by incidental log ordering.
    foreground = {}
    for sample in samples:
        if sample["phase"] == "foreground_tool_metrics":
            foreground.setdefault(sample["tool_call_id"], []).append(sample["elapsed_ns"])
    for row in rows:
        i = row["batch"]
        if set(row["tools"]) != {"Read"}:
            continue
        ids = [f"call_{i}_{j}" for j in range(len(plan[i - 1]))]
        check(all(len(foreground.get(key, [])) == 2 for key in ids),
              f"missing foreground tool metrics records in batch {i}")
        row["foreground_tool_metrics_ms"] = sum(
            sum(foreground[key]) for key in ids
        ) / 1e6
        # Round lifecycle samples are reported separately; their timing can
        # cross the HTTP response-end boundary, so do not add them to this row.
        row["metrics_round_ids"] = sorted({tool_rounds[key] for key in ids})
    return {
        "phases": summary,
        "segment_sizes": [s["items"] for s in segments],
        "raw_sqlite_open_attempts": sum(s["phase"] == "sqlite_open" for s in samples),
        "raw_sqlite_opens": sum(s["phase"] == "sqlite_open" and s["ok"] for s in samples),
        "configured_open_attempts": sum(s["phase"] == "open" for s in samples),
        "configured_opens": sum(s["phase"] == "open" and s["ok"] for s in samples),
        "observed_closes": sum(s["phase"] == "close" for s in samples),
        "collector_drain_observed": bool(drain),
        "collector_drain_ms": [s["elapsed_ns"] / 1e6 for s in drain] if drain else None,
        "samples": samples,
    }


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
        handler = mock_handler(plan, timeline, args.rate)
        with (
            http.server.HTTPServer(("127.0.0.1", 0), handler) as server,
            (root / "err").open("w+") as err,
        ):
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            env = {
                "HOME": str(root),
                "PATH": "/usr/bin:/bin:/usr/sbin:/sbin",
                "BAMBOO_DATA_DIR": str(root / "data"),
                "BAMBOO_OPENAI_MODEL": "gpt-4o",
                "BAMBOO_OPENAI_API_KEY": "local-mock",
                "NO_PROXY": "127.0.0.1,localhost",
                "BAMBOO_OPENAI_BASE_URL": f"http://127.0.0.1:{server.server_port}/v1",
            }
            if args.metrics_timing:
                env["BAMBOO_METRICS_TIMING"] = "1"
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
                            events.append((time.monotonic(), json.loads(line)))
                            if args.consumer_ms:
                                time.sleep(args.consumer_ms / 1000)
                        check(proc.wait() == 0, f"Bamboo exited with {proc.returncode}")
                    finally:
                        deadline.cancel()
            finally:
                server.shutdown()
                thread.join()
            err.seek(0)
            log = err.read()
            stats = analyze(plan, timeline, events, log)
            stats["persisted_metrics"], tool_rounds = verify_metrics(root / "data", plan)
            if args.metrics_timing:
                stats["metrics_timing"] = metrics_timings(
                    log, plan, stats["rows"], tool_rounds, args.require_drain
                )
            check(all(p.is_dir() for p in siblings), "sibling directory fixture changed")
            if args.require_parallel:
                for row in stats["rows"]:
                    if len(set(row["tools"])) == 1 and len(row["tools"]) > 1:
                        check(
                            row["peak"] > 1,
                            f"unexpected serial execution in batch {row['batch']}",
                        )
            if args.require_empty_inbox:
                for row in stats["rows"]:
                    if set(row["tools"]) == {"Read"}:
                        check(
                            row["empty_inbox_checks"] == 1
                            and row["full_lock_acquisitions"] == row["commits"] == 2,
                            f"unexpected empty Inbox or checkpoint path in batch {row['batch']}",
                        )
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
        help="Fail if a homogeneous multi-tool batch never overlaps",
    )
    parser.add_argument(
        "--require-empty-inbox",
        action="store_true",
        help="Check that empty Read boundaries retain two commits without an extra full lock",
    )
    parser.add_argument("--metrics-timing", action="store_true",
                        help="Enable and require SQLite/caller timing diagnostics")
    parser.add_argument("--require-drain", action="store_true",
                        help="Fail if the final collector drain trace is absent")
    parser.add_argument("--timeout", type=positive, default=90)
    parser.add_argument(
        "--sibling-roots",
        type=positive,
        default=0,
        help="Add N synthetic sibling session directories with empty children directories",
    )
    args = parser.parse_args()
    if args.require_drain and not args.metrics_timing:
        parser.error("--require-drain requires --metrics-timing")
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.sessions) as pool:
        runs = list(pool.map(lambda _: run(args), range(args.sessions)))
    read_rows = [row for run in runs for row in run["rows"] if set(row["tools"]) == {"Read"}]
    aggregate = {"round_trip": distribution([row["round_ms"] * 1e6 for row in read_rows])}
    if args.metrics_timing:
        aggregate["foreground_tool_metrics"] = distribution(
            [row["foreground_tool_metrics_ms"] * 1e6 for row in read_rows]
        )
        all_samples = [sample for run in runs for sample in run["metrics_timing"]["samples"]]
        aggregate["phases"] = {
            f"{origin}.{phase}": distribution([
                sample["elapsed_ns"] for sample in all_samples
                if sample["origin"] == origin and sample["phase"] == phase
            ])
            for origin, phase in sorted({(s["origin"], s["phase"]) for s in all_samples})
        }
    print(
        json.dumps(
            {
                "binary": args.binary.name,
                "platform": platform.platform(),
                "target_rate": args.rate,
                "consumer_ms": args.consumer_ms,
                "sessions": args.sessions,
                "metrics_timing": args.metrics_timing,
                "aggregate": aggregate,
                "sibling_roots": args.sibling_roots,
                "runs": runs,
            },
            indent=2,
        )
    )
