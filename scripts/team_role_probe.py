"""Paired role perturbations on real automatic-review chats, never on replies."""
import json

from team_context_probe import EventBuffer, tool_fragments
from team_latency import LatencyHandler
from team_recovery_benchmark import run
from team_recovery_probe import chunks, pack

ROLES = {
    "default": (None, None),
    "labels": ("analyst", "auditor"),
    "implementer": ("implementer", "reviewer"),
    "inspection": ("explorer", "reviewer"),
    "labels_skip": ("analyst", "auditor"),
}
TASKS = (("[owner] ", "base.txt"), ("[review] ", "audit.txt"))


def assign(parts, condition):
    """Change only role on an unambiguous initial chat. Preserve targets and usage."""
    applied = []
    for name, args, pieces in tool_fragments(parts):
        if (name != "SubAgent" or args.get("intent", "chat") != "chat"
                or any(key in args for key in ("target", "model", "reply_to"))):
            continue
        text = args.get("message")
        if not isinstance(text, str):
            continue
        for (tag, file), role in zip(TASKS, ROLES[condition]):
            if not text.startswith(tag) or file not in text:
                continue
            applied.append(file)
            if role is None:
                args.pop("role", None)
            else:
                args["role"] = role
            for i, piece in enumerate(pieces):
                piece.setdefault("function", {})["arguments"] = (
                    json.dumps(args, ensure_ascii=False) if i == 0 else ""
                )
            break
    return applied


class RoleWire(LatencyHandler):
    def forward(self, index, message, body):
        if not self.is_root:
            return super().forward(index, message, body)
        meter = self.server.meter
        original = self.wfile
        try:
            self.wfile = buf = EventBuffer(original)
            # The common skip_review perturbation precedes role assignment.
            super().forward(index, message, body)
        finally:
            self.wfile = original
        wire = buf.getvalue()
        parts = chunks(wire) if buf.started else []
        applied = assign(parts, meter.condition)
        delivered = buf.deliver(pack(parts) if applied else wire)
        if applied:
            with meter.lock:
                meter.role_events.append(dict(index=index, applied=applied, delivered=delivered))


def exposed(trial, condition):
    """Check wire events against the actual dispatch receipts, even for failed runs."""
    seen = {name for event in trial["role_events"] if event["delivered"] for name in event["applied"]}
    assignments = trial["row"].get("recovery", {}).get("assignments", [])
    return all(file in seen and
               [a["role"] for a in assignments if a["file"] == file and not a["followup"]]
               == [role or "default"] for (_, file), role in zip(TASKS, ROLES[condition]))


def measure(spec, seed, condition):
    events = []

    def configure(meter):
        meter.handler = RoleWire
        meter.condition = condition
        meter.role_events = events

    case = "skip_review" if condition == "labels_skip" else "clean_reuse"
    trial = run(spec, seed, case, configure_meter=configure)
    trial["role_events"] = events
    return trial
