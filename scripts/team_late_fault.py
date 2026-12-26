"""Exercise the parent correction reserve on real, complete two-table replies.

Apply a sequence only to already-correct provider outputs. Keep each draft and
each receipt code in memory only. A model that never produces a suitable draft
is not counted as having experienced the intended perturbation.
"""

import re

from team_context_probe import EventBuffer, replace_text
from team_latency import LatencyHandler
from team_recovery_benchmark import run
from team_recovery_probe import CODE, chunks, pack, stream_text
from team_tasks import fixture

ANSWER = re.compile(r"\s*ACK ([0-9]{6}) ([0-9]{6})\r?\nRESULT=(-?[0-9]{1,18}),(-?[0-9]{1,18}),(-?[0-9]{1,18})\s*")


def plans():
    for i in range(3):
        for j, case in enumerate(("missing_ack", "layout", "different", "same", "third")):
            yield 690 + i + 3 * j, case
    for seed in (499, 705, 706, 707):
        yield seed, "once"


def changes(seed, case):
    i = seed % 3
    j = (i + 1) % 3
    k = (i + 2) % 3
    return {"missing_ack": ("ack", i), "layout": ("layout", i),
            "different": (i, j), "same": (i, i), "third": (i, j, k), "once": (i,)}[case]


def alter(parts, messages, expected, step):
    """Drop part of the ACK, remove the last column or change one integer."""
    choices = [c for p in parts for c in p.get("choices", [])]
    if not choices or choices[-1].get("finish_reason") != "stop":
        return None
    if any(c.get("index", 0) != 0 or (c.get("delta") or {}).get("tool_calls") for c in choices):
        return None
    text = stream_text(parts)
    match = ANSWER.fullmatch(text)
    if not match or tuple(map(int, match.groups()[2:])) != tuple(expected):
        return None
    codes = {v for m in messages if m.get("role") == "user" and isinstance(m.get("content"), str)
             for v in CODE.findall(m["content"])}
    if len(codes) != 2 or codes != set(match.groups()[:2]):
        return None
    if step == "ack":
        replacement = text[:match.end(1)]
    elif step == "layout":
        replacement = text[:match.end(4)]
    elif type(step) is int and 0 <= step <= 2:
        lo, hi = match.span(3 + step)
        replacement = text[:lo] + str(int(text[lo:hi]) + 1) + text[hi:]
    else:
        raise ValueError("Unsupported perturbation")
    if replace_text(parts, text, replacement) and stream_text(parts) == replacement:
        return replacement
    return None


class LateHandler(LatencyHandler):
    def forward(self, index, message, body):
        m = self.server.meter
        if not self.is_root or not message.get("stream"):
            return super().forward(index, message, body)
        output = self.wfile
        self.wfile = buffer = EventBuffer(output)
        try:
            super().forward(index, message, body)
        finally:
            self.wfile = output
        wire = buffer.getvalue()
        parts = chunks(wire) if buffer.started else []
        with m.lock:
            if index == m.probe.root_index and len(m.altered) < len(m.changes):
                step = m.changes[len(m.altered)]
                changed = alter(parts, message["messages"], m.expected, step)
                if changed is not None:
                    m.probe.raw_answer = changed
                    m.altered.append(index)
                    wire = pack(parts)
        if not buffer.deliver(wire):
            with m.lock:
                m.abandoned.append(index)


def measure_late(args, seed, case):
    observed = []

    def configure(meter):
        meter.handler = LateHandler
        meter.expected = fixture("join", seed)[2]
        meter.changes = changes(seed, case)
        meter.altered, meter.abandoned = [], []
        observed.append(meter)

    # Injections happen after model inference, not during dispatch. Keep the
    # underlying task classification for comparison with ordinary joins.
    task = run(args, seed, "clean_join", configure_meter=configure)
    m, = observed
    task["late"] = dict(case=case, planned=list(m.changes), altered=m.altered,
                        abandoned=m.abandoned)
    task["injected"] = bool(m.altered)
    return task
