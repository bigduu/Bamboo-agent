"""Delay the rest of one authentic parent SSE reply after private progress.

Keep both sides on identical CLI and connector budgets. The original upstream
request is fully metered even when the CLI abandons it. Never construct tool
calls, receipts, visible text or reasoning tokens.
"""

import json
import time

from team_context_probe import EventBuffer
from team_interruption_benchmark import matches_prefix
from team_latency import LatencyHandler
from team_recovery_benchmark import run

HOLD = 32


def private_prefix(wire):
    """Offset through the first private reasoning event, or no safe cut."""
    off = 0
    for line in wire.splitlines(keepends=True):
        off += len(line)
        if not line.strip() or line.startswith(b":"):
            continue
        if matches_prefix(line, "private"):
            return off
        if not line.startswith(b"data:") or len(line) > 256 * 1024:
            return None
        try:
            data = json.loads(line[5:])
            choice, = data["choices"]
            delta = choice["delta"]
            if (choice.get("finish_reason") or choice.get("index", 0) or data.get("usage")
                    or not isinstance(delta, dict) or any(v for k, v in delta.items() if k != "role")):
                return None
        except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
            return None
    return None


class ParentPause(LatencyHandler):
    def forward(self, index, message, body):
        meter = self.server.meter
        with meter.lock:
            active = (self.is_root and message.get("stream") and meter.held is None
                      and (meter.stage == "dispatch" and meter.probe.root_index < 0
                           or meter.stage == "answer" and any(
                               "Host transport protocol (first line removed before display)" in str(m.get("content"))
                               for m in message["messages"] if m.get("role") == "user")))
            if active:
                meter.held = index
        if not active:
            return super().forward(index, message, body)

        out = self.wfile
        self.wfile = buf = EventBuffer(out)
        try:
            super().forward(index, message, body)
        finally:
            self.wfile = out
        wire = buf.getvalue()
        cut = private_prefix(wire) if buf.started else None
        if not cut:
            buf.deliver(wire)
            return
        # Flush only the original private event. Keep the original event
        # separator in the remaining bytes. No payload is sent twice.
        if not buf.deliver(wire[:cut] + b"\n"):
            return
        start = time.monotonic()
        with meter.lock:
            self.progress.update(prefix_ms=round((start-meter.first_request_at)*1000, 2),
                                 stage=meter.stage, planned_hold=HOLD)
        released = False
        try:
            while time.monotonic()-start < HOLD:
                out.write(b": waiting\n\n")
                time.sleep(.25)
            released = buf.deliver(wire[cut:])
        except OSError:
            pass
        with meter.lock:
            self.progress.update(hold_ms=round((time.monotonic()-start)*1000, 2),
                                 released=released)


def measure_pause(args, seed, stage):
    def configure(m):
        m.handler, m.stage, m.held = ParentPause, stage, None

    item = run(args, seed, "clean_join" if seed % 2 else "clean_sum", configure_meter=configure)
    item["pause"] = stage
    item["injected"] = any(c.get("stage") == stage for c in item["row"]["calls"])
    return item
