"""Per-assignment diagnostics for the synthetic Team benchmark. Export labels only."""

from collections import Counter
from datetime import datetime
import hashlib
import json
import re


def digest(text):
    return hashlib.sha256(text.encode()).digest()


class NoticeProofs(frozenset):
    """Retain exact digests plus bounded comparisons for the last Root request."""

    def __new__(cls, users):
        notices = [s for s in users if s.lstrip().startswith("Runtime notification: child session `")]
        result = super().__new__(cls, (digest(s) for s in notices))
        result.actors = {digest(s.split("`", 2)[1]) for s in notices}
        result.samples = [(len(s), digest(s), digest(s.strip())) for s in notices]
        return result

    def compare(self, original, answer):
        if digest(original) in self:
            return "full"
        trimmed = digest(original.strip())
        start = original.find(answer) if isinstance(answer, str) and answer else -1
        for length, exact, normalized in self.samples:
            if normalized == trimmed:
                return "whitespace"
            # A prefix ending inside the answer is stronger evidence than a
            # changed wrapper, a cut-off hint, or a wholly absent envelope.
            if start > 0 and start < length < start + len(answer) and digest(original[:length]) == exact:
                return "truncated"
        return "changed" if digest(original.split("`", 2)[1]) in self.actors else "absent"


def root_notices(request, prompt):
    """Return None for unrelated calls, including auxiliary memory extraction."""
    messages = request.get("messages")
    if not prompt or not isinstance(messages, list):
        return None
    if any(not isinstance(m, dict) or (m.get("role") == "user" and not isinstance(m.get("content"), str))
           for m in messages):
        return None
    users = [m["content"] for m in messages if m.get("role") == "user"]
    if prompt not in users or any(s.startswith("Delegated child assignment\n") for s in users):
        return None
    if not request.get("tools"):
        # A final answer can be text-only. A matching user task by itself
        # also occurs in auxiliary memory calls. Require the live protocol
        # and an admitted notification or its replacement on this request.
        hint = "Host transport protocol (first line removed before display)"
        if not (any(hint in s for s in users if s != prompt)
                and any(s.startswith(("Runtime notification: child session `",
                                      "Host redelivery from the admitted result.")) for s in users if s != prompt)):
            return None
    return NoticeProofs(users)


def report_status(name, reply, expected):
    if reply is None:
        return "missing"
    text = reply.get("content")
    if not isinstance(text, str):
        return "unknown"
    text = text.strip()
    if not text:
        return "empty"
    if expected is None:
        return "ungraded"
    if text == expected:
        return "exact"
    prefix = "EVIDENCE=" + name + ":"
    if not text.startswith(prefix):
        return "format"
    value = text[len(prefix):]
    if name in ("east.txt", "west.txt"):
        return "values" if re.fullmatch(r"-?(0|[1-9][0-9]*)", value) else "format"
    atom = r"[A-Z]" if name == "audit.txt" else r"[A-Z]=-?(?:0|[1-9][0-9]*)"
    parts = value.split(",")
    if not all(re.fullmatch(atom, part) for part in parts):
        return "format"
    keys = [part[0] for part in parts]
    return "values" if keys == sorted(set(keys)) else "format"


def activation_replies(messages, reads, restart=None):
    """Keep first and last post-Read replies separate across worker reuse."""
    replies = {name: [] for name in reads}
    for m in messages:
        if m["role"] != "assistant" or m.get("tool_calls") or m.get("phase") == "commentary":
            continue
        at = m.get("created_at")
        if not at and restart is not None:
            return {}
        when = datetime.fromisoformat(at.replace("Z", "+00:00")) if at else None
        for name, read_at in reads.items():
            if restart is not None and (name == "base.txt") != (when < restart):
                continue
            if when is None or when >= read_at:
                replies[name].append(m)
    return replies


def quoted_result(text):
    _, _, body = text.partition("\n\n")
    try:
        payload, _ = json.JSONDecoder().raw_decode(body)
    except ValueError:
        return None
    return payload.get("untrusted_text") if isinstance(payload, dict) else None


def typed_source(meta, text, reply):
    """Reproduce ChildCompletionSource's Rust field order for committed typed results."""
    observation = meta.get("child_result_observation")
    if (not isinstance(observation, dict) or observation.get("kind") != "committed_terminal_source"
            or observation.get("source_contents_match") is not True
            or "child_completion_source" in meta or not isinstance(text, str)):
        return {}
    source = observation.get("terminal_source")
    fields = ("activation_run_id", "child_session_id", "child_created_at", "parent_session_id",
              "assignment_sha256", "project_id", "runtime_run_id", "input_sha256", "status",
              "error_sha256", "last_assistant", "result_message_id")
    if (not isinstance(source, dict) or source.keys() != set(fields)
            or any(source[k] != observation.get(k) for k in (
                "child_session_id", "child_created_at", "parent_session_id", "assignment_sha256"))
            or source["error_sha256"] is not None):
        return {}
    last = source["last_assistant"]
    if (not isinstance(last, dict) or last.keys() != {"message_id", "message_sha256"}
            or last["message_id"] != reply["id"]):
        return {}
    ordered = {k: source[k] for k in fields}
    ordered["last_assistant"] = {k: last[k] for k in ("message_id", "message_sha256")}
    serialized = json.dumps(ordered, ensure_ascii=False, separators=(",", ":"))
    if digest(serialized).hex() != meta.get("child_completion_source_sha256"):
        return {}
    _, prefix, body = text.partition("\n\nChild typed result:\n")
    if not prefix:
        return {}
    try:
        payload, _ = json.JSONDecoder().raw_decode(body)
    except ValueError:
        return {}
    content = reply.get("content")
    if (not isinstance(content, str) or not isinstance(payload, dict)
            or payload.get("view") != "typed_result" or payload.get("available") is not True
            or payload.get("truncated", False) is not False
            or payload.get("child_status") != "completed" or payload.get("child_text") != content
            or payload.get("result_sha256") != digest(content).hex()):
        return {}
    return source


def handoff(parent, child, reply, messages, wire):
    """Bind an exact completion to the original child lifetime and reply.

    A transcript entry alone doesn't prove dispatch. A matching request doesn't
    prove that the model used the contribution. Never export text or identifiers.
    """
    unknown = dict(projection="unknown", before_first_answer=None, in_root_request=None)
    if not reply or not reply.get("id") or not child.get("created_at") or not child.get("id"):
        return unknown
    first_answer = next((
        i for i, m in enumerate(messages)
        if m["role"] == "assistant" and not m.get("tool_calls")
        and m.get("phase") != "commentary" and m.get("content")
    ), None)
    matches = []
    for index, m in enumerate(messages):
        meta = m.get("metadata") or {}
        source = (typed_source(meta, m.get("content"), reply)
                  if meta.get("child_typed_result_included") is True
                  else meta.get("child_completion_source") or {})
        envelope = meta.get("session_message") or {}
        body = envelope.get("body") or {}
        text = m.get("content")
        if (
            m["role"] == "user" and isinstance(text, str)
            and text.startswith(f"Runtime notification: child session `{child['id']}`")
            and meta.get("runtime_kind") == "child_completion_resume"
            and m.get("id") and envelope.get("id") == m["id"]
            and (body.get("provider_message") or {}).get("content", {}).get("text") == text
            and envelope.get("kind") == body.get("type") == "child_outcome"
            and envelope.get("source") == {"type": "runtime", "subsystem": "child_completion_coordinator"}
            and envelope.get("target_session_id") == source.get("parent_session_id") == parent
            and source.get("child_session_id") == meta.get("child_session_id") == child["id"]
            and body.get("child_session_id") == child["id"]
            and source.get("child_created_at") == child["created_at"]
            and source.get("result_message_id") == reply["id"]
            and source.get("status") == body.get("status") == meta.get("child_status") == "completed"
            and source.get("activation_run_id")
        ):
            matches.append((index, meta, text))
    if len(matches) != 1:
        return unknown
    index, meta, text = matches[0]
    included = meta.get("child_final_response_included")
    content = reply.get("content")
    projection = "unknown"
    if included is False:
        projection = "not_full"
    elif included is True and isinstance(content, str) and content.strip():
        # Host Read observations quote the result as JSON. Plain notices put
        # the same reply immediately after a fixed header.
        _, marker, plain = text.partition("\n\nChild final response:\n")
        if (meta.get("child_typed_result_included") is True
                or (marker and (plain == content or plain.startswith(content + "\n\n")))
                or quoted_result(text) == content):
            projection = "full"
    warning = meta.get("child_output_truncated") is True
    return dict(
        projection=projection,
        **({"limit_warning": warning and "Host: The child reached its output limit." in text
            and "Combine sufficient" not in text and "combine them now" not in text}
           if isinstance(wire, NoticeProofs) else {}),
        **({"wire_state": wire.compare(text, content)} if isinstance(wire, NoticeProofs) else {}),
        before_first_answer=index < first_answer if first_answer is not None else None,
        in_root_request=digest(text) in wire if wire is not None else None,
    )


def all_observed(values):
    """A counterexample suffices. Otherwise require positive evidence for every item."""
    items = list(values)
    if False in items:
        return False
    return True if items and all(items) else None


def evidence_counts(rows):
    """Keep missing assignments visible in the denominator of each comparison."""
    return {
        key: dict(Counter(
            "unknown" if row.get(key) is None else "yes" if row[key] else "no" for row in rows
        ))
        for key in ("first_reports_verified", "reports_verified", "handoff_verified", "ready_before_first_answer")
    }


def diagnose(kind, row):
    """Observable faults only. The task contract, never the injected condition, selects checks."""
    if row.get("evidence_error") or row.get("timeout") or row.get("cap") or row.get("exit_code", 0):
        return []
    members = row["member_evidence"]
    alerts = []
    for name, evidence in members.items():
        if not evidence:
            continue
        state = evidence.get("wire_state")
        if evidence.get("output_limited") and evidence["final"] not in ("exact", "ungraded"):
            alerts.append(("output_limit", name))
        elif evidence["projection"] == "full" and state == "truncated":
            alerts.append(("result_truncated", name))
        elif evidence["projection"] == "full" and state == "absent" and any(
            other and other.get("wire_state") == "full" for other in members.values()
        ):
            alerts.append(("handoff_missing", name))
    if kind == "reuse":
        if row.get("delta_same_worker") is False:
            alerts.append(("reuse_mismatch", "delta.txt"))
        if (row.get("delta_same_worker") is True and row.get("new_assignments") == 1
                and row["members"] == 1 and row.get("root_answers")
                and not members.get("audit.txt")):
            alerts.append(("review_omitted", "audit.txt"))
    return alerts
