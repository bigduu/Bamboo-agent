#!/usr/bin/env python3
"""Paired live probes after a ranged Read or a private prefix. Never persist model text."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
from types import SimpleNamespace
import time

from team_benchmark import fingerprint
from team_context_probe import EventBuffer, perturb
from team_latency import LatencyHandler
from team_recovery_benchmark import run
from team_recovery_probe import member_request, chunks, last_read, pack

ARMS = ("before", "after")
CASES = ((332, "budget", "range"), (132, "skip_review", "private"),
         (432, "clean_sum", "arguments"), (433, "drop", "range"),
         (434, "clean_join", "private"), (435, "skip_review", "arguments"))
HOLD = 28
TIMEOUT = 76


def matches_prefix(line, stage):
    """Forward just one authentic SSE delta, never a finish marker or generated content."""
    if not line.startswith(b"data:") or len(line) > 256 * 1024:
        return False
    try:
        frame = json.loads(line[5:])
    except (ValueError, UnicodeError, RecursionError):
        return False
    if not isinstance(frame, dict) or frame.get("usage"):
        return False
    choices = frame.get("choices")
    if not isinstance(choices, list) or len(choices) != 1 or not isinstance(choices[0], dict):
        return False
    choice = choices[0]
    delta = choice.get("delta")
    if choice.get("finish_reason") or not isinstance(delta, dict) or delta.get("content"):
        return False
    fields = {k for k, v in delta.items() if v} - {"role"}
    if stage == "private":
        return bool(fields) and fields <= {"reasoning_content", "reasoning"} and all(
            isinstance(delta[k], str) and delta[k].strip() for k in fields)
    if stage != "arguments" or fields != {"tool_calls"}:
        return False
    calls = delta["tool_calls"]
    if not isinstance(calls, list) or len(calls) != 1 or not isinstance(calls[0], dict):
        return False
    call = calls[0]
    fn = call.get("function")
    return (call.get("index") == 0 and call.get("type") == "function"
            and isinstance(fn, dict) and fn.get("name") == "Read"
            and fn.get("arguments") in (None, "", "{"))


def assignment(messages, names):
    # Only retain a synthetic file label to match a retry to the original child.
    for msg in messages:
        if msg.get("role") != "user":
            continue
        text = msg.get("content")
        if isinstance(text, str):
            matches = [name for name in names if name in text]
            if len(matches) == 1:
                return matches[0]


class PrivatePause(LatencyHandler):
    def forward(self, index, message, body):
        m = self.server.meter
        child = not self.is_root and member_request(message) and message.get("stream")
        history = message.get("messages", [])
        name = last_read(history) if child else None
        task = assignment(history, m.expected_files) if child else None
        first = child and name is None
        self.lost = False
        self.sent_prefix = False
        with m.lock:
            gate = m.stage != "range" and first
            if m.stage == "range" and name == m.peer and m.ranged:
                m.peer_turn += 1
                gate = m.peer_turn == 2
            if gate and m.lost_index is None:
                m.lost_index = index
                self.lost = True
        old = self.wfile
        modify = m.stage == "range" and first
        if modify:
            self.wfile = buf = EventBuffer(old)
        try:
            super().forward(index, message, body)
        finally:
            self.wfile = old
        if modify:
            data = buf.getvalue()
            parts = chunks(data) if buf.started else []
            with m.lock:
                if parts and not m.ranged and perturb(parts, "sibling_clean", False, True, False, m.peer):
                    data = pack(parts)
                    m.ranged = True
                    self.progress["range_injected"] = True
            if not buf.deliver(data):
                with m.lock:
                    self.progress["abandoned"] = True
        with m.lock:
            if child:
                self.progress["assignment"] = task
        if not self.lost:
            return
        # Keep the upstream usage. Hide the rest of this result from Bamboo.
        # Send heartbeats after metering the upstream result. Stop if the
        # client disconnects. No other request is withheld.
        started = time.monotonic()
        with m.lock:
            self.progress["pause"] = m.stage
            self.progress["prefix_sent"] = self.sent_prefix
        while time.monotonic() - started < HOLD:
            try:
                self.wfile.write(b": alive\n\n")
            except OSError:
                break
            time.sleep(.25)
        with m.lock:
            self.progress["pause_end_ms"] = round((time.monotonic()-m.first_request_at)*1000, 2)

    def relay(self, line):
        if not self.lost:
            return super().relay(line)
        self.observe_progress(line)
        m = self.server.meter
        if not self.sent_prefix and matches_prefix(line, m.stage):
            self.wfile.write(line.rstrip(b"\r\n") + b"\n\n")
            self.sent_prefix = True
            with m.lock:
                self.progress["prefix_ms"] = round((time.monotonic()-m.first_request_at)*1000, 2)


def execute(settings, seed, case, stage):
    def configure(m):
        m.handler, m.stage = PrivatePause, stage
        m.peer = "west.txt" if seed % 2 else "east.txt"
        m.lost_index, m.peer_turn, m.ranged = None, 0, False
    result = run(settings, seed, case, configure_meter=configure)
    result["stage"] = stage
    return result


def capture(args):
    if not os.environ.get("TEAM_API_KEY"):
        raise ValueError("Set TEAM_API_KEY for a trusted provider")
    args.output.mkdir()
    with ExitStack() as stack:
        sides, files = {}, {}
        for arm in ARMS:
            binary = getattr(args, arm).resolve(strict=True)
            sides[arm] = SimpleNamespace(binary=binary, url=args.url, model=args.model,
                                         timeout=TIMEOUT, limit=22, latency=True, auto_review=True)
            files[arm] = stack.enter_context((args.output / (arm + ".jsonl")).open("x"))
            head = dict(schema="team-interruption-v1", model=args.model, cases=CASES, hold=HOLD,
                        timeout=TIMEOUT, jobs=2, limit=22, binary_sha256=fingerprint(binary))
            print(json.dumps(head), file=files[arm], flush=True)
        pool = stack.enter_context(ThreadPoolExecutor(2))
        for i, scenario in enumerate(CASES):
            pending = {a: pool.submit(execute, sides[a], *scenario) for a in (ARMS if i % 2 == 0 else ARMS[::-1])}
            for arm, job in pending.items():
                t = job.result()
                print(json.dumps(t), file=files[arm], flush=True)
                x = t["row"]
                print(arm, *scenario, x["answer_status"], x["requests"], x["tokens"], x["seconds"],
                      [(c.get("prefix_sent"), c.get("assignment")) for c in x["calls"] if c.get("pause")], flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("before", "after", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--url", required=True)
    parser.add_argument("--model", required=True)
    capture(parser.parse_args())
