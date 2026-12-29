"""One-shot faults for live Chat Completions. Never supply a model reply or an answer key."""

from collections import defaultdict
from datetime import datetime
import json
from pathlib import Path
import re
import time

from team_benchmark import evidence, load, transcript
from team_context import dispatch_context, read_context, role_class
from team_evidence import digest, root_notices
from team_gateway import Handler

NOTICE = re.compile(r"Runtime notification: child session \x60([^\x60]+)\x60")
TASK = re.compile(r"(?<![A-Za-z0-9_])(east|west|items|rates|audit|base|delta)\.txt(?![A-Za-z0-9_])")


def arguments(fn):
    raw = fn.get("arguments")
    try:
        args = json.loads(raw) if isinstance(raw, str) else raw
    except ValueError:
        return {}
    return args if isinstance(args, dict) else {}


def calls(messages):
    for msg in messages:
        if msg.get("role") == "assistant":
            for call in msg.get("tool_calls") or []:
                fn = call["function"]
                yield call["id"], fn["name"], arguments(fn)


def last_read(messages):
    tools = {cid: (name, args) for cid, name, args in calls(messages)}
    for item in reversed(messages):
        if item.get("role") == "assistant":
            return None
        if item.get("role") == "tool":
            name, args = tools.get(item.get("tool_call_id"), (None, {}))
            if name == "Read":
                return Path(args.get("file_path") or args.get("path") or "").name
            return None


def member_request(message):
    """Recognize report-only streams as members, including retries without schemas.

    This is routing for measurement and injection only. The persisted Read,
    report and receipt remain mandatory for credit in the score.
    """
    if message.get("tools"):
        return True
    messages = message.get("messages") or []
    return bool(message.get("stream") and last_read(messages) and any(
        m.get("role") in ("system", "developer", "user")
        and "Reply only " in str(m.get("content"))
        and "No spaces or placeholders" in str(m.get("content"))
        for m in messages
    ))


def chunks(data):
    if not data.strip().endswith(b"data: [DONE]"):
        return []
    try:
        return [json.loads(line[5:]) for line in data.splitlines()
                if line.startswith(b"data:") and line[5:].strip() != b"[DONE]"]
    except ValueError:
        return []


def mutate_dispatch(parts, fault, probe=None):
    """Apply a single change across all fragments of one tool call, preserving usage."""
    groups = defaultdict(list)
    for part in parts:
        for choice in part.get("choices", []):
            if choice.get("index", 0) != 0:
                return None
            delta = choice.get("delta") or {}
            for tc in delta.get("tool_calls", []):
                groups[tc.get("index", 0)].append(tc)
    chats = {}
    for index, pieces in groups.items():
        fn = {key: "".join(piece.get("function", {}).get(key) or "" for piece in pieces)
              for key in ("name", "arguments")}
        args = arguments(fn)
        task = TASK.search(args.get("message") or "")
        if fn["name"] == "SubAgent" and args.get("intent", "chat") == "chat" and task:
            name = "delta.txt" if args.get("target") and "delta.txt" in args["message"] else task[0]
            chats[name] = (index, args)
    if fault == "skip_review" and {"base.txt", "audit.txt"} <= chats.keys():
        remove, args = chats["audit.txt"]
        if args.get("target") or chats["base.txt"][1].get("target"):
            return None
        for part in parts:
            for choice in part.get("choices", []):
                delta = choice.get("delta") or {}
                if not delta.get("tool_calls"):
                    continue
                keep = []
                for tc in delta.pop("tool_calls"):
                    if tc.get("index", 0) != remove:
                        if tc.get("index", 0) > remove:
                            tc["index"] -= 1
                        keep.append(tc)
                if keep:
                    delta["tool_calls"] = keep
        return "audit.txt"
    if fault == "new_worker" and "delta.txt" in chats:
        index, args = chats["delta.txt"]
        target = args.pop("target", None)
        if not target:
            return None
        if probe is not None:
            probe.mutated_call = "".join(p.get("id") or "" for p in groups[index])
        # The model's task is unchanged. A guard may reject the missing target.
        for i, piece in enumerate(groups[index]):
            piece.setdefault("function", {})["arguments"] = json.dumps(args, ensure_ascii=False) if i == 0 else ""
        return target
    return None


def pack(parts):
    return b"".join(b"data: " + json.dumps(p, ensure_ascii=False).encode() + b"\n\n"
                    for p in parts) + b"data: [DONE]\n\n"


def stream_text(parts):
    return "".join(
        fragment for p in parts for choice in p.get("choices", [])
        if choice.get("index", 0) == 0
        and isinstance((fragment := (choice.get("delta") or {}).get("content")), str)
    )


class RecoveryHandler(Handler):
    """Hold complete Root SSE turns in every arm. Pass other streams straight through."""

    def request_body(self, size):
        body = super().request_body(size)
        meter = self.server.meter
        probe = meter.probe
        msg = json.loads(body)
        self.is_root = root_notices(msg, meter.root_prompt) is not None
        self.capped = False
        if self.is_root:
            with meter.lock:
                if probe.alter_notice(msg["messages"]):
                    body = json.dumps(msg, ensure_ascii=False).encode()
        elif (probe.fault == "budget" and member_request(msg)
              and last_read(msg["messages"]) == probe.target):
            with meter.lock:
                if not probe.attempted:
                    probe.attempted = self.capped = True
                    msg.pop("max_tokens", None)
                    msg["max_completion_tokens"] = 16
                    body = json.dumps(msg, ensure_ascii=False).encode()
        return body

    def relay(self, line):
        if self.monitor is not None and line.startswith(b"data:"):
            if len(self.monitor) + len(line) <= 256 * 1024:
                self.monitor.extend(line)
            else:
                self.monitor = None
        if self.buffer is None:
            super().relay(line)
        else:
            self.buffer.extend(line)

    def forward(self, index, message, body):
        meter = self.server.meter
        probe = meter.probe
        self.buffer = bytearray() if self.is_root or self.capped else None
        name = None if self.is_root or not member_request(message) else last_read(message["messages"])
        # Observe streamed bytes without changing when child replies reach Bamboo.
        self.monitor = bytearray() if name and TASK.fullmatch(name) else None
        start = time.monotonic()
        if self.is_root:
            with meter.lock:
                probe.root_turn(message["messages"], index)
        super().forward(index, message, body)
        if self.monitor:
            with meter.lock:
                probe.member_streams[name].append(digest(stream_text(chunks(self.monitor)).strip()))
        if self.buffer is not None and self.buffer:
            parts = chunks(self.buffer)
            with meter.lock:
                if self.capped:
                    probe.injected = any(c.get("finish_reason") == "length" for p in parts
                                         for c in p.get("choices", []))
                elif self.is_root and probe.capture_receipt(parts, index):
                    if not probe.injected and probe.fault in ("skip_review", "new_worker"):
                        mutation = mutate_dispatch(parts, probe.fault, probe)
                        if mutation:
                            probe.rerouted = mutation
                            probe.injected = True
                            self.buffer = pack(parts)
            self.wfile.write(self.buffer)
        with meter.lock:
            probe.timing[index] = ("root" if self.is_root else "child" if member_request(message)
                                   else "aux", round(time.monotonic() - start, 3))


def inline_summary(messages):
    """Record the Host receipt path only. This does not affect the recovery verdict."""
    notices, inline, receipts, early = set(), set(), set(), set()
    sub = {call_id: args for call_id, name, args in calls(messages) if name == "SubAgent"}
    for msg in messages:
        meta = msg.get("metadata") or {}
        if (msg["role"] == "user" and meta.get("runtime_kind") == "child_completion_resume"
                and meta.get("child_final_response_included") and meta.get("child_status") == "completed"):
            notices.add(meta.get("child_session_id"))
        if msg["role"] != "tool" or not msg.get("tool_success") or meta.get("tool_name") != "SubAgent":
            continue
        args = sub.get(msg.get("tool_call_id"), {})
        try:
            data = json.loads(msg["content"])
        except ValueError:
            continue
        if not isinstance(data, dict):
            continue
        if args.get("intent") == "wait" and data.get("status") == "no_active_children":
            for result in data.get("results", []):
                actor = result.get("target")
                if (actor in receipts and result.get("untrusted_text") and result.get("message_id")
                        and result.get("status") == "completed" and result.get("child_completion_source_sha256")
                        and actor not in notices):
                    inline.add(actor)
        elif args.get("intent", "chat") == "chat":
            actor = data.get("actor_id")
            if actor and data.get("observed_status") == "running_in_background":
                receipts.add(actor)
            if (actor in receipts and data.get("observed_status") == "queued"
                    and data.get("delivery_message_id") and actor == args.get("target")):
                early.update(inline - notices)
    return dict(inline_first=len(inline), pending_notices_at_followup=len(early))


def align_review_dispatches(launches, assignments, owners):
    """Disambiguate a reviewer mentioning the later update using actual Read owners.

    The initial classification also sees future filenames in a chat message.
    A real replacement worker must never be relabelled as a reviewer. Require
    exactly the original pair of successful launches and exclusive file access,
    including the update by the original worker. Preserve the textual label.
    """
    if len(assignments) != 2 or set(launches) != {"base.txt", "delta.txt"}:
        return
    primary, other = launches["base.txt"], launches["delta.txt"]
    if (not primary or not other or primary == other
            or owners.get("base.txt") != {primary} or owners.get("delta.txt") != {primary}
            or owners.get("audit.txt") != {other}):
        return
    for row in assignments:
        if row["file"] == "delta.txt":
            row["mentioned_file"] = row["file"]
            row["file"] = "audit.txt"
            launches["audit.txt"] = launches.pop("delta.txt")
            return


class Probe:
    def __init__(self, fault, target, frame_check=None, *, review=False):
        self.review, self.mutated_call = review, None
        self.frame_check = frame_check
        self.fault, self.target = fault, target
        self.attempted = self.injected = self.leaked = False
        self.original = self.rerouted = self.actor = None
        self.timing = {}
        self.wire = []
        self.previous_notices = set()
        self.review_seen = False
        self.previous = []
        self.masked = set()
        self.after = set()
        self.raw_answer = ""
        self.root_index = -1
        self.late_root_streams = 0
        self.member_streams = defaultdict(list)
        self.fault_turns = 0
        self.retained_original = None

    def alter_notice(self, messages):
        if self.fault not in ("drop", "truncate"):
            return False
        if self.original:
            users = [m["content"] for m in messages
                     if m.get("role") == "user" and isinstance(m.get("content"), str)]
            if any(text.startswith(REISSUE) and digest(text[len(REISSUE):]) == self.original for text in users):
                # Observe before injection. The model should see one authoritative copy on retry.
                self.retained_original = any(digest(text) == self.original for text in users)
        prefix = "EVIDENCE=" + self.target + ":"
        # Bamboo may also inline the same result in a wait receipt before
        # (or alongside) the notification. Remove only that initial duplicate.
        # Subsequent inspect/wait calls must still be able to retrieve it.
        changed = False
        waits = {cid for cid, name, args in calls(messages)
                 if name == "SubAgent" and args.get("intent") == "wait"}
        for m in messages:
            cid = m.get("tool_call_id")
            if (m.get("role") != "tool" or cid not in waits or (self.injected and cid not in self.masked)
                    or prefix not in str(m.get("content"))):
                continue
            try:
                body = json.loads(m["content"])
            except ValueError:
                continue
            rows = body.get("results") if isinstance(body, dict) else None
            if not isinstance(rows, list):
                continue
            keep = [r for r in rows if not (isinstance(r, dict) and
                    str(r.get("untrusted_text", "")).strip().startswith(prefix))]
            if len(keep) != len(rows):
                self.masked.add(cid)
                body["results"] = keep
                m["content"] = json.dumps(body, ensure_ascii=False)
                changed = True
        for i, m in enumerate(messages):
            text = m.get("content")
            if m.get("role") != "user" or not isinstance(text, str) or not (match := NOTICE.match(text)):
                continue
            value = re.search(re.escape(prefix) + r"-?\d{2,}", text)
            if not value or (self.original and self.original != digest(text)):
                continue
            if not self.injected:
                self.injected = True
                self.original, self.actor = digest(text), match[1]
                self.previous = [cid for cid, _, _ in calls(messages)]
                # An earlier inline wait result can make this trial unexposed.
                self.leaked = any(value[0] in str(other.get("content")) for other in messages if other is not m)
            if self.fault == "drop":
                del messages[i]
            else:
                m["content"] = text[:value.end() - 1]
                if self.frame_check is not None:
                    m["content"] = self.frame_check(m["content"], self.actor)
            return True
        return changed

    def root_turn(self, messages, index=None):
        if index is None:
            index = self.root_index + 1
        if index <= self.root_index:
            return
        self.root_index = index
        self.raw_answer = ""
        # Kept in memory only, for checking the final model request against the saved transcript.
        self.previous_notices.update(digest(m["content"]) for m in self.wire
                                     if m.get("role") == "user" and isinstance(m.get("content"), str)
                                     and NOTICE.match(m["content"]))
        self.wire = messages
        self.review_seen |= any("Team review status" in str(m.get("content", ""))
                                for m in messages if m.get("role") in ("system", "user"))
        if self.injected:
            self.fault_turns += 1
            self.after.update(cid for cid, _, _ in calls(messages) if cid not in self.previous)

    def capture_receipt(self, parts, index):
        # A canceled request can finish after its replacement. Only the
        # current request can provide its own ACK or carry a new fault.
        if index != self.root_index:
            self.late_root_streams += 1
            return False
        self.raw_answer = stream_text(parts)
        return True

    def prevented_dispatch(self, base, delta, guard_errors):
        """Require a rejection on the exact mutated call, not an unrelated tool error."""
        return bool(self.review and self.fault == "new_worker" and base
                    and self.rerouted == base and not delta and self.mutated_call
                    and any(m["tool_call_id"] == self.mutated_call for m in guard_errors))

    def check(self, root, events, workspace, expected):
        """Check the original member, actual Reads, exact replies, and delivery to the model."""
        messages = transcript(root)
        sub = {cid: arg for cid, name, arg in calls(messages) if name == "SubAgent"}
        receipts = {m["tool_call_id"]: m for m in messages if m["role"] == "tool" and m.get("tool_success")}
        launches, assignments = {}, []
        for cid, arg in sub.items():
            if arg.get("intent", "chat") != "chat" or arg.get("target") or cid not in receipts:
                continue
            try:
                ack = json.loads(receipts[cid]["content"])
            except ValueError:
                continue
            task = TASK.search(arg.get("message") or "")
            if task and isinstance(ack, dict) and ack.get("actor_id"):
                name = "delta.txt" if "delta.txt" in arg["message"] and "base.txt" in launches else task[0]
                launches.setdefault(name, ack["actor_id"])
                assignments.append(dict(file=name, **dispatch_context(arg)))

        done = {e["child_session_id"] for e in events
                if e["type"] == "sub_agent_completed" and e.get("status") == "completed"}
        owners, correct, delivered = defaultdict(set), defaultdict(set), defaultdict(dict)
        formats, activation = {}, {}
        for child in (root / "children").glob("*"):
            actor = child.name
            if actor not in done:
                continue
            session = load(child / "session.json")
            if session.get("parent_session_id") != root.name or session.get("id") != actor:
                continue
            history = transcript(child, session)
            reads, _, _ = evidence(child, history, workspace=workspace)
            for name in reads.keys() & expected.keys():
                owners[name].add(actor)
                meta = session.get("metadata", {})
                activation[name, actor] = dict(role=role_class(meta.get("subagent_type")),
                                               read=read_context(history, name, expected[name]))
                for reply in history:
                    if (reply["role"] != "assistant" or reply.get("tool_calls") or reply.get("phase") == "commentary"
                            or (reply.get("metadata") or {}).get("output_truncated") is True
                            or reply.get("content", "").strip() != expected[name]):
                        continue
                    if datetime.fromisoformat(reply["created_at"].replace("Z", "+00:00")) < reads[name]:
                        continue
                    correct[name].add(actor)
                    validation = (reply.get("metadata") or {}).get("team_report")
                    if isinstance(validation, dict):
                        formats[name, actor] = {k: validation.get(k) is True for k in ("normalized", "retried")}
                    channel = delivery(messages, self.wire, actor, reply, sub, receipts, self.after,
                                       self.fault in ("drop", "truncate") and name == self.target,
                                       original=self.original if self.fault_turns > 1 else None,
                                       model_reply=self.raw_answer, previous_notices=self.previous_notices)
                    if channel:
                        delivered[name][actor] = channel

        if "audit.txt" in expected:
            align_review_dispatches(launches, assignments, owners)
        required = {}
        for name in expected:
            key = "base.txt" if name == "delta.txt" else name
            ids = owners[key]
            required[name] = launches.get(key) or (next(iter(ids)) if len(ids) == 1 else None)
        base, delta = required.get("base.txt"), launches.get("delta.txt")
        redirected = bool(base and self.rerouted == base and delta and delta != base)
        guard_errors = [m for m in messages if m["role"] == "tool" and not m.get("tool_success")
                        and m.get("tool_call_id") in sub and "team_review:" in m.get("content", "")]
        prevented = self.prevented_dispatch(base, delta, guard_errors)
        # Count successful dispatches, not model-suggested assignments.
        original_actors = {launches.get(name) for name in ("base.txt", "audit.txt")}
        audit_done = bool(None not in original_actors and len(original_actors) == 2
                          and launches["audit.txt"] in owners["audit.txt"])
        guard_hint = any("Team review status" in str(m.get("content", ""))
                         for m in self.wire if m.get("role") != "assistant")
        follow = any(args.get("target") == base and args.get("intent", "chat") == "chat"
                     and "delta.txt" in args.get("message", "") and cid in receipts
                     for cid, args in sub.items()) if base else None
        sources = {name: delivered[name][who] for name, who in required.items() if who in delivered[name]}
        proof = {name: name in sources for name in required}
        exposed = self.injected and not self.leaked
        if self.fault == "new_worker":
            exposed = exposed and (redirected or prevented)
        distinct = len(set(required.values())) == 2 and all(required.values())
        return dict(
            exposed=exposed, leaked=self.leaked, redirected=redirected, masked_waits=len(self.masked),
            raw_first={k: streams[0] == digest(expected[k]) for k, streams in self.member_streams.items()
                       if k in expected and streams},
            raw_attempts={k: [s == digest(expected[k]) for s in streams] for k, streams in self.member_streams.items()
                          if k in expected and streams},
            retained_original=self.retained_original, late_root_streams=self.late_root_streams,
            formats={k: formats[k, actor] for k, actor in required.items() if (k, actor) in formats},
            assignments=assignments,
            validated_notices=sum((m.get("metadata") or {}).get("child_report_validated") is True
                                  for m in messages if m.get("role") == "user"
                                  and (m.get("metadata") or {}).get("runtime_kind") == "child_completion_resume"),
            activation={k: activation[k, actor] for k, actor in required.items() if (k, actor) in activation},
            **receipt_audit(messages, self.raw_answer),
            **(inline_summary(messages) if self.review else {}),
            prevented=prevented, review_read=audit_done, guard_errors=len(guard_errors),
            guard_hint=guard_hint, review_seen=self.review_seen, launch_count=len(set(launches.values())),
            tool_errors=sum(1 for m in messages if m.get("role") == "tool" and not m.get("tool_success")),
            invalid_waits=sum(1 for m in messages if m.get("role") == "tool" and not m.get("tool_success")
                              and sub.get(m.get("tool_call_id"), {}).get("intent") == "wait"),
            verified=bool(distinct and all(proof.values()) and follow is not False),
            original_followup=follow, delivered=proof, source=sources,
            read={name: who in owners[name] for name, who in required.items()},
            reported={name: who in correct[name] for name, who in required.items()},
            dispatches=list(launches.keys()),
            actions=[arg.get("intent", "chat") for arg in sub.values()],
        )


REISSUE = "Host redelivery from the admitted result. Replace the earlier fragment for this child.\n"
CODE = re.compile(r"^RECEIPT ([0-9]{6})$", re.MULTILINE)


def receipt_audit(messages, raw, required_id=None):
    last = next((m for m in reversed(messages) if m.get("role") == "assistant"), {})
    proof = (last.get("metadata") or {}).get("team_delivery") or {}
    ids = proof.get("notice_ids") or []
    frames = [m for m in messages if m.get("role") == "user" and m.get("id") in ids
              and (m.get("metadata") or {}).get("runtime_kind") == "child_completion_resume"]
    codes = [match[0] for m in frames if len(match := CODE.findall(m.get("content", ""))) == 1]
    ack, _, answer = raw.strip().partition("\n")
    parts = ack.split()
    confirmed = (2 <= len(ids) <= 3 and len(set(ids)) == len(codes) == len(ids) == proof.get("confirmed")
                 and [m["id"] for m in frames] == ids and (required_id is None or required_id in ids)
                 and len(set(codes)) == len(codes) and parts[:1] == ["ACK"]
                 and sorted(parts[1:]) == sorted(codes) and bool(answer.strip())
                 and answer.strip() == last.get("content"))
    return dict(receipt_active=bool(proof), confirmed=confirmed,
                draft_retried=proof.get("draft_retried") is True,
                totals_checked=confirmed and proof.get("totals_checked") is True,
                matched_products_checked=confirmed and proof.get("matched_products_checked") is True,
                late_correction=confirmed and proof.get("draft_retried") is True
                                and proof.get("late_correction") is True,
                integer_layout_checked=confirmed and proof.get("integer_layout_checked") is True,
                receipt_count=len(codes) if confirmed else 0,
                redeliveries=sum((m.get("metadata") or {}).get("runtime_kind") == "child_result_redelivery"
                                 for m in messages))


def delivery(messages, wire, actor, reply, sub, receipts, after, needs_repair, *,
             original=None, model_reply="", previous_notices=()):
    value = reply["content"].strip()
    notices = {m["content"] for m in wire if m.get("role") == "user" and isinstance(m.get("content"), str)}
    for msg in messages:
        meta = msg.get("metadata") or {}
        text = msg.get("content")
        if (msg.get("role") != "user" or meta.get("runtime_kind") != "child_completion_resume"
                or meta.get("child_session_id") != actor or meta.get("child_status") != "completed"
                or meta.get("child_final_response_included") is not True or not isinstance(text, str)
                or not text.startswith(f"Runtime notification: child session \x60{actor}\x60")):
            continue
        body = text.partition("\n\n")[2].removeprefix("Child typed result:\n")
        try:
            data, _ = json.JSONDecoder().raw_decode(body)
        except ValueError:
            data = {}
        if not isinstance(data, dict):
            continue
        raw = data.get("untrusted_text") or data.get("child_text")
        if raw is None and body.startswith("Child final response:\n"):
            raw = body.split("\n", 1)[1].split("\n\n", 1)[0]
        if isinstance(raw, str) and raw.strip() == value:
            if text in notices:
                return "notice"
            # An unreadable ACK can cause the Host to replay both frames. Match
            # the target against the actual injection and its sibling against
            # a complete notification seen in a previous upstream request.
            seen = original == digest(text) if needs_repair else digest(text) in previous_notices
            if (seen and REISSUE + text in notices
                    and msg.get("id") and receipt_audit(messages, model_reply, msg["id"])["confirmed"] and any(
                        m.get("role") == "user" and m.get("content") == REISSUE + text
                        and (meta2 := m.get("metadata") or {}).get("runtime_kind") == "child_result_redelivery"
                        and meta2.get("original_notice_id") == msg["id"] and meta2.get("child_session_id") == actor
                        for m in messages)):
                return "redelivery"

    for m in wire:
        if m.get("role") != "tool":
            continue
        cid = m.get("tool_call_id")
        if cid not in sub or cid not in receipts or (needs_repair and cid not in after):
            continue
        intent = sub[cid].get("intent")
        if intent not in ("inspect", "wait"):
            continue
        if sub[cid].get("target") not in (None, actor):
            continue
        if all(tool_delivered(body, intent, actor, value) for body in (m["content"], receipts[cid]["content"])):
            return intent
    return None



def tool_delivered(body, intent, actor, value):
    """A batch may contain the right actor and the right text in different rows."""
    try:
        result = json.loads(body)
    except (ValueError, TypeError):
        return False
    if not isinstance(result, dict):
        return False
    if intent == "inspect":
        return (result.get("actor_id") == actor and result.get("view") == "result"
                and result.get("available") is True and result.get("current_run_final") is True
                and result.get("next_cursor") is None
                and isinstance(result.get("text"), str) and result["text"].strip() == value)
    batch = result.get("results")
    return isinstance(batch, list) and any(
        isinstance(r, dict) and r.get("target") == actor and r.get("status") == "completed"
        and isinstance(r.get("untrusted_text"), str) and r["untrusted_text"].strip() == value
        for r in batch)
