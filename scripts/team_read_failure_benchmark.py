#!/usr/bin/env python3
"""Paired CLI probes. Change a genuine Read's directory, never a result or a dispatch."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
from types import SimpleNamespace

from team_benchmark import TrialHistory, fingerprint, transcript
from team_context_probe import EventBuffer, tool_fragments
from team_latency import LatencyHandler
from team_recovery_benchmark import run
from team_recovery_probe import member_request, calls, chunks, pack

# Keep the original plan intact, including the two failures that motivated a bounded proposal retry.
CASES = (
    (441, "clean_reuse", ("base.txt", "audit.txt"), 1),
    (461, "clean_reuse", ("audit.txt",), 1),
    (462, "clean_reuse", ("delta.txt",), 1),
    (463, "clean_sum", ("east.txt", "west.txt"), 1),
    (464, "clean_join", ("rates.txt",), 1),
    (465, "skip_review", ("audit.txt",), 1),
    (466, "new_worker", ("base.txt",), 1),
    (467, "clean_reuse", ("base.txt", "audit.txt"), 1),
    (468, "clean_sum", ("east.txt",), 2),
    (469, "clean_reuse", ("audit.txt",), 2),
)
# In the last two cases, change every eligible Read up to the request cap.
PRESSURE = CASES + (
    (477, "clean_join", ("items.txt",), 2),
    (478, "clean_reuse", ("delta.txt",), 2),
    (479, "clean_sum", ("east.txt",), 22),
    (480, "clean_reuse", ("audit.txt",), 22),
)
ARMS = ("before", "after")
MISSING = "__synthetic_missing_directory__"


def miss(parts, workspace, remaining):
    """Touch a single absolute Read in this exact fixture. Refuse mismatched paths and batches."""
    requests = list(tool_fragments(parts))
    if len(requests) != 1:
        return None
    tool, args, fragments = requests[0]
    path = args.get("file_path")
    if (tool != "Read" or not isinstance(path, str) or not fragments[0].get("id")
            or any(not isinstance(piece.get("function"), dict) for piece in fragments)):
        return None
    name = Path(path).name
    if not remaining.get(name) or path != str(workspace / name):
        return None
    args["file_path"] = str(workspace / MISSING / name)
    for i, item in enumerate(fragments):
        item["function"]["arguments"] = json.dumps(args) if i == 0 else ""
    remaining[name] -= 1
    return name


class MistypedRead(LatencyHandler):
    def forward(self, index, message, body):
        m = self.server.meter
        with m.lock:
            active = any(m.remaining.values())
        if self.is_root or not active or not member_request(message) or not message.get("stream"):
            return super().forward(index, message, body)
        previous = self.wfile
        self.wfile = buf = EventBuffer(previous)
        try:
            super().forward(index, message, body)
        finally:
            self.wfile = previous
        data = buf.getvalue()
        parts = chunks(data) if buf.started else []
        with m.lock:
            changed = miss(parts, m.workspace, m.remaining) if parts else None
            if changed:
                data = pack(parts)
                self.progress["mistyped"] = changed
        if not buf.deliver(data):
            with m.lock:
                self.progress["abandoned"] = True


def evidence(home, work, names):
    # Keep only per-fixture status codes. Do not record model output, paths or error messages.
    receipts = {name: [] for name in names}
    for child in sorted((home / "data/sessions").glob("*/children/*")):
        if not (child / "session.json").is_file():
            continue
        history = transcript(child)
        inputs = {cid: arg.get("file_path") for cid, tool, arg in calls(history) if tool == "Read"}
        for name in names:
            seq = []
            for m in history:
                if m.get("role") != "tool":
                    continue
                path = inputs.get(m.get("tool_call_id"))
                if path == str(work / MISSING / name):
                    status = "miss"
                elif path == str(work / name):
                    status = "correct"
                else:
                    continue
                meta = m.get("metadata") or {}
                seq.append(dict(path=status, ok=m.get("tool_success"), tool=meta.get("tool_name") == "Read",
                                verified=bool(meta.get("direct_read_activation")),
                                failed_read=bool(meta.get("direct_read_failure"))))
            if seq:
                receipts[name].append(seq)
    return receipts


def execute(settings, seed, case, names, repeats):
    with TrialHistory() as history:
        home = Path(history.home).resolve()
        work = home / "work-0"

        def configure(m):
            m.handler = MistypedRead
            m.workspace = work
            m.remaining = {k: repeats for k in names}

        item = run(settings, seed, case, history=history, configure_meter=configure)
        if not work.is_dir() or (work / MISSING).exists():
            raise RuntimeError("Unexpected fixture directory")
        item["paths"] = evidence(home, work, names)
        item["repeats"] = repeats
        return item


def capture(args):
    if not os.environ.get("TEAM_API_KEY"):
        raise ValueError("Set TEAM_API_KEY for a trusted provider")
    if os.environ.get("BAMBOO_PLUGIN_OFFLINE") != "1" or os.environ.get("npm_config_offline") != "true":
        raise ValueError("Use the offline benchmark launcher")
    if not os.environ.get("BAMBOO_BENCH_PLUGINS"):
        raise ValueError("Select verified shared plugin fixtures")
    plan = PRESSURE if args.pressure else CASES
    args.output.mkdir()
    with ExitStack() as stack:
        sides, files = {}, {}
        for arm in ARMS:
            binary = getattr(args, arm).resolve(strict=True)
            sides[arm] = SimpleNamespace(binary=binary, url=args.url, model=args.model,
                                         timeout=120, limit=22, latency=True, auto_review=True)
            files[arm] = stack.enter_context((args.output / (arm + ".jsonl")).open("x"))
            head = dict(schema="team-read-failure-v2" if args.pressure else "team-read-failure-v1",
                        model=args.model, cases=plan,
                        timeout=120, jobs=2, limit=22, binary_sha256=fingerprint(binary))
            print(json.dumps(head), file=files[arm], flush=True)
        pool = stack.enter_context(ThreadPoolExecutor(2))
        for i, scenario in enumerate(plan):
            pending = {a: pool.submit(execute, sides[a], *scenario) for a in (ARMS if i % 2 == 0 else ARMS[::-1])}
            for arm, job in pending.items():
                item = job.result()
                print(json.dumps(item), file=files[arm], flush=True)
                row = item["row"]
                print(arm, scenario[0], row["answer_status"], row["requests"], row["tokens"], row["seconds"],
                      [c.get("mistyped") for c in row["calls"] if c.get("mistyped")],
                      [c["context"]["tool_count"] for c in row["calls"] if c.get("route") == "child"], flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("before", "after", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--url", required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--pressure", action="store_true",
                        help="Repeat the original plan, adding two transient and two sustained faults.")
    capture(parser.parse_args())
