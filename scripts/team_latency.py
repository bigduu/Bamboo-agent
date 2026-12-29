"""Monotonic, request-side timings for the real Team CLI. No prompt bodies are saved."""

from collections import Counter
import hashlib
import json
import re
from statistics import mean, median
import time

from team_context import request_context
from team_recovery_probe import member_request, NOTICE, RecoveryHandler, arguments, last_read

FILES = {"sum": ("east.txt", "west.txt"), "join": ("items.txt", "rates.txt"),
         "reuse": ("base.txt", "audit.txt", "delta.txt")}
REPORT = re.compile(r"EVIDENCE=([a-z]+\.txt):")


def visible_reports(messages, allowed):
    """A timing marker only. The usual independent evidence checks decide success."""
    visible = set()
    for msg in messages:
        text = msg.get("content")
        if not isinstance(text, str):
            continue
        bodies = []
        if msg.get("role") == "user" and NOTICE.match(text):
            bodies.append(text)
        elif msg.get("role") == "tool" and "untrusted_text" in text:
            try:
                ack = json.loads(text)
            except ValueError:
                continue
            rows = ack.get("results") if isinstance(ack, dict) else None
            if isinstance(rows, list):
                bodies.extend(r["untrusted_text"] for r in rows
                              if isinstance(r, dict) and isinstance(r.get("untrusted_text"), str))
        for body in bodies:
            visible.update(name for name in REPORT.findall(body) if name in allowed)
    return sorted(visible)


def pair_check_visible(messages):
    """Diagnostic marker for the separate reminder, never an input to scoring."""
    return any(m.get("role") in ("system", "user", "developer")
               and "Check both Read notifications separately" in str(m.get("content", ""))
               for m in messages)


def wait_rounds(messages):
    """Count model turns consisting entirely of wait requests, including parallel waits."""
    turns = 0
    for m in messages:
        calls = m.get("tool_calls")
        if m.get("role") == "assistant" and calls and all(
            c["function"].get("name") == "SubAgent" and arguments(c["function"]).get("intent") == "wait"
            for c in calls
        ):
            turns += 1
    return turns


class LatencyHandler(RecoveryHandler):
    def relay(self, line):
        # Preserve bounded progress evidence even if a stream never finishes.
        # Upstream timing only. The CLI may receive a buffered or faulted reply.
        self.observe_progress(line)
        super().relay(line)

    def observe_progress(self, line):
        if "first_delta_ms" in self.progress:
            return
        marks = []
        if "first_wire_ms" not in self.progress:
            marks.append("first_wire_ms")
        if line.startswith(b"data:") and len(line) <= 256 * 1024:
            try:
                frame = json.loads(line[5:])
            except (UnicodeError, ValueError, RecursionError):
                frame = None
            choices = frame.get("choices") if isinstance(frame, dict) else None
            if isinstance(choices, list) and any(
                isinstance(c, dict) and isinstance(c.get("delta"), dict)
                and any(c["delta"].get(k) for k in ("content", "tool_calls", "reasoning_content", "reasoning"))
                for c in choices
            ):
                marks.append("first_delta_ms")
        if marks:
            now = round((time.monotonic() - self.server.meter.first_request_at) * 1000, 2)
            with self.server.meter.lock:
                self.progress.update(dict.fromkeys(marks, now))

    def forward(self, index, message, body):
        meter = self.server.meter
        since = meter.first_request_at
        begin = time.monotonic()
        route = "root" if self.is_root else "child" if member_request(message) else "aux"
        messages = message.get("messages") or []
        digest = hashlib.sha256(body).digest()
        info = dict(begin_ms=round((begin-since)*1000, 2),
                    context=request_context(message, getattr(meter, "cli_started_at", None)))
        if route == "child":
            name = last_read(messages)
            if name in meter.expected_files:
                info["after_read"] = name
            elif name is not None:
                # Never log an unexpected path. This is a request marker, not proof of success.
                info["other_read"] = "other_name" if name else "empty_name"
        if self.is_root:
            info["pair_check"] = pair_check_visible(messages)
            info["visible"] = visible_reports(messages, meter.expected_files)
            info["wait_turns"] = wait_rounds(messages)
        with meter.lock:
            info["same_payload"] = digest in meter.payloads
            meter.payloads.add(digest)
            # An abandoned or still draining stream may outlive the CLI.
            # Publish bounded request facts first, without a duration, a
            # response, or a receipt. Replace the snapshot only on return.
            self.progress = dict(info, route=route, trace_incomplete=True)
            meter.trace[index] = self.progress
        super().forward(index, message, body)
        with meter.lock:
            self.progress["end_ms"] = round((time.monotonic()-since)*1000, 2)
            self.progress.pop("trace_incomplete")


def enable(meter, kind):
    meter.handler = LatencyHandler
    meter.expected_files = FILES[kind]
    meter.trace = {}
    meter.payloads = set()


def attach(meter, row):
    with meter.lock:
        for i, call in enumerate(row["calls"]):
            call.update(meter.trace.get(i, {}))


def latency(record):
    """Time from upstream post-Read response to the first Root request carrying all replies."""
    row = record["row"]
    calls = row["calls"]
    roots = [c for c in calls if c["route"] == "root"]
    needed = FILES[record["kind"]]
    initial = set(needed[:2])

    def gap(files):
        hits = [c for c in roots if files.issubset(c.get("visible", [])) and "begin_ms" in c]
        if not hits:
            return None
        begin = min(c["begin_ms"] for c in hits)
        finishes = {}
        for name in files:
            times = [c["end_ms"] for c in calls if c.get("after_read") == name
                     and c.get("status") == 200 and c.get("end_ms", float("inf")) <= begin]
            if times:
                finishes[name] = max(times)
        if len(finishes) != len(files):
            return None
        return round(begin - max(finishes.values()), 2)

    start = row["first_request_s"]
    last = roots[-1].get("end_ms") if roots else None
    counts = Counter(c["route"] for c in calls)
    return dict(first_ms=round(start*1000) if start is not None else None, join_ms=gap(initial),
                followup_ms=gap({needed[-1]}) if len(needed)==3 else None,
                tail_ms=round((row["seconds"]-start)*1000-last, 2) if start is not None and last is not None else None,
                partial_rounds=sum(len(initial.intersection(c.get("visible", [])))==1 for c in roots),
                wait_rounds=max((c.get("wait_turns", 0) for c in roots), default=0),
                wait_calls=row.get("recovery",{}).get("actions",[]).count("wait") if row.get("recovery") else None,
                root=counts["root"], child=counts["child"], aux=counts["aux"],
                duplicate_payloads=sum(bool(c.get("same_payload")) for c in calls))


def summarize(samples):
    result = {}
    for group, test in [
        ("clean", lambda t:t["case"].startswith("clean_")),
        ("ordinary", lambda t:t["kind"]!="reuse"),
        ("review", lambda t:t["case"]=="clean_reuse"),
        ("fault", lambda t:not t["case"].startswith("clean_")),
        ("all", lambda t:True),
    ]:
        metrics = [latency(t) for t in samples if test(t)]
        result[group] = {}
        for key in metrics[0] if metrics else ():
            values = [d[key] for d in metrics if d[key] is not None]
            result[group][key] = dict(n=len(values), mean=round(mean(values),3) if values else None,
                                      median=round(median(values),3) if values else None)
    return result


def check_quality(report):
    """Check the observed rates only. A missing fault exposure cannot establish parity."""
    checks = {}
    for name, arm in report.items():
        if not arm.get("latency") or "automatic" not in arm:
            raise ValueError("Capture both arms with --latency")
        if arm["trials"] == 0:
            raise ValueError("Empty latency run")
    before, after = (report[k] for k in ("before", "after"))

    def compare(label, left, right, total, other_total):
        checks[label] = dict(before=left, after=right, expected=total,
                             passed=bool(total and total == other_total and right >= left))

    for group in ("ordinary", "review_control", "all_clean", "review_requested"):
        a, b = (arm["automatic"][group] for arm in (before, after))
        if not a["trials"]:
            continue
        for key in ("strict_success", "correct_answer"):
            compare(group+"."+key, a[key], b[key], a["trials"], b["trials"])
        for key in ("first_reports", "final_reports"):
            compare(group+"."+key, a[key].get("exact", 0), b[key].get("exact", 0),
                    a["expected_reports"], b["expected_reports"])
    if not before["by_fault"] or before["by_fault"].keys() != after["by_fault"].keys():
        raise ValueError("Incomplete fault suite")
    for fault in before["by_fault"]:
        a, b = (arm["paired"][fault] for arm in (before, after))
        scheduled = before["by_fault"][fault]["scheduled"]
        compare(fault, a["recovered"], b["recovered"], scheduled, b["exposed"])
        checks[fault].update(both_exposed=a["exposed"])
        checks[fault]["passed"] &= a["exposed"] == scheduled
    # A correct public answer can hide an unvalidated reviewer or an
    # incomplete transport. Compare these separately when captured.
    if "context" in before and "context" in after:
        for group in ("normal", "review", "faults"):
            a, b = (arm["context"].get(group) for arm in (before, after))
            if a is None and b is None:
                continue
            if not a or not b:
                raise ValueError("Unmatched context diagnostics")
            for key, total in (("exact_validated", "expected"), ("confirmed", "trials"),
                               ("review_marked", "review_expected"), ("review_exact", "review_expected"),
                               ("review_confirmed", "review_expected")):
                if a[total] or b[total]:
                    compare(group+"."+key, a[key], b[key], a[total], b[total])
        for case in ("clean", *before["by_fault"]):
            a, b = (arm["delivery"][case] for arm in (before, after))
            compare(case+".strict_confirmed", a["strict_confirmed"], b["strict_confirmed"],
                    a["trials"], b["trials"])
    quality = all(v["passed"] for v in checks.values())
    return dict(observed_quality_preserved=quality, checks=checks)


if __name__ == "__main__":
    import argparse
    from pathlib import Path
    from team_recovery_score import compare

    parser = argparse.ArgumentParser(description="Recheck paired report accuracy and recovery offline.")
    parser.add_argument("--before", type=Path, required=True)
    parser.add_argument("--after", type=Path, required=True)
    args = parser.parse_args()
    result = check_quality(compare([args.before], [args.after]))
    print(json.dumps(result, indent=2))
    raise SystemExit(0 if result["observed_quality_preserved"] else 1)
