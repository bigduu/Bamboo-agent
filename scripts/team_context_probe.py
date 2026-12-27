"""Real-model Team context checks. Only the named wire conditions are varied."""

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from io import BytesIO
import json
import os
from pathlib import Path
import re

from team_benchmark import fingerprint, trial
from team_gateway import Meter
from team_latency import FILES, LatencyHandler, enable, attach
from team_recovery_probe import member_request, Probe, arguments, chunks, last_read, pack, stream_text
from team_recovery_score import success

ROLE_PAIRS = ("default", "explorer")
FIRST_OWNER = "default_owner"
REVIEW_ROLES = ("direct_reviewer", "reviewer", "reviewer_bad")
CASES = (*ROLE_PAIRS, "redispatch", "period", "limit", "partial", "bad_label",
         *REVIEW_ROLES, "followup_range")
REFUSALS = ("range_twice", "bad_label_twice")
VALUES = ("wrong_value", "wrong_value_twice")
KEYS = ("missing_key", "missing_key_twice")
BOTH = "mixed_values"
TOTALS = ("wrong_total", "wrong_total_twice")
LAYOUT = {"short_budget": ("sum", "budget"), "long_answer": ("join", "clean_join"),
          "fractional_answer": ("sum", "clean_sum")}
LAYOUT.update({name + "_twice": spec for name, spec in LAYOUT.items()})
BATCH = ("repeated_read", "peer_read", "repeated_read_twice")
# Only alter an existing number in one assigned member response.
COLUMNS = {
    "wrong_sum": ("sum", "east.txt", "sum_checked"),
    "wrong_copy": ("join", "rates.txt", "copy_checked"),
    "wrong_selected": ("join", "items.txt", "copy_checked"),
    "wrong_initial": ("reuse", "base.txt", "copy_checked"),
}
COLUMNS.update({name + "_twice": spec for name, spec in COLUMNS.items()})
# Extra conditions are always reported separately from natural A/B trials.
# On sums bound only the *other* worker. The original fault remains unchanged.
SIBLING = dict(sibling_clean="clean_sum", sibling_budget="budget",
               sibling_truncate="truncate", sibling_drop="drop")
REVIEW_STRESS = dict(direct_reviewer="clean_reuse", reviewer="skip_review",
                     reviewer_new_worker="new_worker")
STRESS = (*SIBLING, *REVIEW_STRESS)


def change_count(case):
    if case in ROLE_PAIRS or case.endswith("_twice") or case in ("reviewer_bad", BOTH):
        return 2
    return 0 if case == "redispatch" else 1


def tool_fragments(parts):
    grouped = defaultdict(list)
    for part in parts:
        for choice in part.get("choices", []):
            if choice.get("index", 0) != 0:
                return
            for item in (choice.get("delta") or {}).get("tool_calls", []):
                grouped[item.get("index", 0)].append(item)
    for fragments in grouped.values():
        fn = {k: "".join(p.get("function", {}).get(k) or "" for p in fragments) for k in ("name", "arguments")}
        yield fn["name"], arguments(fn), fragments


def replace_text(parts, value, changed):
    if changed == value:
        return 0
    fields = [s["delta"] for p in parts for s in p.get("choices", [])
              if s.get("index", 0) == 0 and (s.get("delta") or {}).get("content")]
    for i, field in enumerate(fields):
        field["content"] = changed if not i else ""
    return int(bool(fields))


def perturb(parts, case, root, first_read, after_read, sibling=None):
    """Only alter an existing response. Never supply a result or missing dispatch."""
    if case in BATCH:
        # Duplicate one real follow-up Read. Only the isolated synthetic
        # workspace is used. Leave any already batched request unchanged.
        if root or not first_read:
            return 0
        calls = list(tool_fragments(parts))
        if len(calls) != 1:
            return 0
        name, args, pieces = calls[0]
        path = Path(args.get("file_path") or "")
        if name != "Read" or path.name != "delta.txt" or not pieces[0].get("id"):
            return 0
        if case == "peer_read":
            args["file_path"] = str(path.with_name("audit.txt"))
        for part in reversed(parts):
            for choice in part.get("choices", []):
                items = (choice.get("delta") or {}).get("tool_calls", [])
                if items and items[-1] is pieces[-1]:
                    items.append(dict(index=1, id="call_repeated_followup", type="function",
                                      function=dict(name="Read", arguments=json.dumps(args))))
                    return 1
        return 0
    if case in LAYOUT:
        if not root:
            return 0
        value = stream_text(parts)
        # Perturb a complete answer only after both receipt codes. Never
        # construct an answer or repair an already invalid response.
        m = re.fullmatch(r"(\s*ACK(?: [0-9]{6}){2}\r?\nRESULT=-?[0-9]+,-?[0-9]+)(,-?[0-9]+)(\s*)", value)
        if not m:
            return 0
        head, last, tail = m.groups()
        field = {"short_budget": "", "long_answer": last + last, "fractional_answer": last + ".5"}
        return replace_text(parts, value, head + field[case.removesuffix("_twice")] + tail)
    if case in TOTALS:
        if not root:
            return 0
        # Change only an already present integer after the complete ACK.
        # Keep the challenge codes and number of fields unchanged.
        value = stream_text(parts)
        if not re.fullmatch(r"\s*ACK(?: [0-9]{6}){3}\r?\nRESULT=-?[0-9]+(?:,-?[0-9]+){2}\s*", value):
            return 0
        changed = re.sub(r"(?<=,)-?[0-9]+(?=\s*$)", lambda m: str(int(m[0]) + 1000), value)
        return replace_text(parts, value, changed)
    if not root and after_read and case in ("bad_label", "reviewer_bad", "bad_label_twice", *VALUES, *KEYS, *COLUMNS):
        value = stream_text(parts)
        changed = value
        if case in COLUMNS:
            _, target, marker = COLUMNS[case]
            if f"{target}:" in value:
                pattern = (rf"(?<={re.escape(target)}:)-?[0-9]{{1,12}}(?![\d.])"
                           if marker == "sum_checked" else r"(?<=[a-zA-Z]=)-?[0-9]{1,12}(?![\d.])")
                changed = re.sub(pattern, lambda m: str(int(m[0]) + 1000), value, count=1)
        elif case in VALUES:
            # Perturb only an existing integer. No fixture answers are used.
            if "delta.txt:" in value:
                changed = re.sub(r"(?<=[a-zA-Z]=)-?[0-9]{1,12}(?!\d)",
                                 lambda m: str(int(m[0]) + 1000), value, count=1)
        elif case in KEYS:
            # Drop one existing key while keeping a nonempty letter list.
            changed = re.sub(r"(audit\.txt:\s*[A-Za-z](?:,[A-Za-z])*)\s*,[A-Za-z](\s*`?\s*)$",
                             r"\1\2", value, count=1)
        else:
            changed = value.replace("audit.txt:", "wrong.txt:", 1)
        if replace_text(parts, value, changed):
            return 1
    changed = 0
    for name, args, pieces in tool_fragments(parts):
        if root and name == "SubAgent" and not args.get("target") and args.get("intent", "chat") == "chat":
            text = args.get("message", "")
            if case in ROLE_PAIRS and re.search(r"\b(base|audit)\.txt\b", text):
                if case == "default":
                    args.pop("role", None)
                else:
                    args["role"] = "explorer"
            elif case == FIRST_OWNER and text.startswith("[owner] ") and "base.txt" in text:
                # After the omitted-review injection only one chat is left.
                args.pop("role", None)
            elif (case in REVIEW_ROLES or case in REVIEW_STRESS) and "audit.txt" in text and text.startswith("[review] "):
                args["role"] = "reviewer"
            elif case == "period" and "audit.txt" in text:
                # Keep the assigned file. Use a sentence-final period on its first mention.
                args["message"] = text.replace("audit.txt", "audit.txt. ", 1)
            else:
                continue
        elif (not root and first_read and name == "Read" and case in SIBLING
              and sibling in ("east.txt", "west.txt") and Path(args.get("file_path") or "").name == sibling):
            args["limit"] = 1
        elif (not root and name == "Read" and (first_read or (after_read and case == "range_twice"))
              and case in ("limit", "partial", "followup_range", "range_twice")
              and Path(args.get("file_path") or "").name == ("delta.txt" if case == "followup_range" else "audit.txt")):
            args["limit"] = 100 if case == "limit" else 1
        else:
            continue
        changed += 1
        for i, piece in enumerate(pieces):
            piece.setdefault("function", {})["arguments"] = json.dumps(args, ensure_ascii=False) if not i else ""
    return changed


class EventBuffer(BytesIO):
    """Pass HTTP headers straight through. Only the SSE events need editing.

    Holding headers would turn a stalled body into a different failure, under
    the connector's headers deadline instead of the stream's semantic timer.
    """

    def __init__(self, output):
        super().__init__()
        self.output = output
        self.started = False

    def write(self, data):
        count = super().write(data)
        if not self.started:
            head, delim, payload = self.getvalue().partition(b"\r\n\r\n")
            if delim:
                self.output.write(head + delim)
                self.output.flush()
                self.started = True
                self.seek(0)
                self.truncate()
                super().write(payload)
        return count

    def deliver(self, wire):
        # Incomplete headers have no editable body. Preserve their bytes.
        payload = wire if self.started else self.getvalue()
        if payload:
            try:
                self.output.write(payload)
            except (BrokenPipeError, ConnectionResetError):
                # A stalled response may have been replaced already. Never
                # attach it to a different request or alter the token ledger.
                return False
        return True


class ContextWire(LatencyHandler):
    def forward(self, index, message, body):
        meter = self.server.meter
        case = meter.condition
        after = last_read(message.get("messages") or [])
        root = self.is_root
        if not (root or member_request(message)) or case == "redispatch":
            return super().forward(index, message, body)
        original = self.wfile
        try:
            self.wfile = buf = EventBuffer(original)
            super().forward(index, message, body)
        finally:
            self.wfile = original
        wire = buf.getvalue()
        parts = chunks(wire) if buf.started else []
        with meter.lock:
            # A repeated dispatch cannot substitute for the distinct second
            # perturbation of a reviewer draft.
            stage_ok = case != "reviewer_bad" or (root == (meter.applied == 0))
            if parts and stage_ok and meter.applied < change_count(case):
                stage = ("missing_key" if meter.applied == 0 else "wrong_value") if case == BOTH else case
                selected = (COLUMNS[stage][1] if stage in COLUMNS else
                            "delta.txt" if stage in VALUES else "audit.txt")
                count = perturb(parts, stage, root, after is None, after == selected, meter.sibling)
                if count:
                    wire = pack(parts)
                    meter.applied += count
        if not buf.deliver(wire):
            with meter.lock:
                meter.trace[index]["abandoned"] = True


def run(args, seed, case):
    meter = Meter(args.url, args.model, os.environ["TEAM_API_KEY"], 22)
    kind = "sum" if case in SIBLING else "reuse"
    meter.sibling = None
    if case in BATCH:
        fault, target = "clean_reuse", "delta.txt"
    elif case in LAYOUT:
        kind, fault = LAYOUT[case]
        target = ("east.txt" if seed % 2 else "west.txt") if kind == "sum" else "items.txt"
    elif case in TOTALS:
        fault, target = "clean_reuse", "audit.txt"
    elif case in COLUMNS:
        kind, target, _ = COLUMNS[case]
        fault = "clean_" + kind
    elif case in SIBLING:
        target, meter.sibling = ("east.txt", "west.txt") if seed % 2 else ("west.txt", "east.txt")
        fault = SIBLING[case]
    else:
        fault = REVIEW_STRESS.get(case, "clean_reuse" if case in (*ROLE_PAIRS, *REFUSALS, *VALUES, *KEYS, BOTH, "followup_range")
                                  else "skip_review")
        target = "delta.txt" if fault == "new_worker" or case in VALUES else "audit.txt"
    probe = Probe(fault, target, review=True)
    meter.probe, meter.applied, meter.condition = probe, 0, case
    enable(meter, kind)
    meter.handler = ContextWire
    row = trial(args.binary, kind, seed, args.model, meter, 180, require_handoff=True,
                check_recovery=probe.check, auto_review=True)
    for i, call in enumerate(row["calls"]):
        call["route"], call["seconds"] = probe.timing.get(i, (None, None))
    attach(meter, row)
    evidence = row.get("recovery", {})
    exposed = fault.startswith("clean_") or (probe.injected and evidence.get("exposed") is True)
    applied = meter.applied == change_count(case) and exposed
    activations = evidence.get("activation", {})
    if case in SIBLING:
        read = activations.get(meter.sibling, {}).get("read") or {}
        applied &= read.get("ranged", 0) > 0
    if case in REVIEW_ROLES or case in REVIEW_STRESS:
        applied &= activations.get("audit.txt", {}).get("role") == "reviewer"
    if case == FIRST_OWNER:
        applied &= activations.get("base.txt", {}).get("role") == "worker"
    if case in ROLE_PAIRS:
        role = "worker" if case == "default" else "explorer"
        applied &= all(activations.get(k, {}).get("role") == role for k in ("base.txt", "audit.txt"))
    checked = (set(evidence.get("formats", {})) == set(FILES[kind])
               and evidence.get("confirmed") is True and evidence.get("receipt_count") == len(FILES[kind]))
    if case in TOTALS or case in LAYOUT:
        reports = set(evidence.get("formats", {})) == set(FILES[kind])
        if case.endswith("_twice"):
            passed = (applied and reports and not row["correct"] and row["exit_code"] != 0
                      and not evidence.get("confirmed") and not row["timeout"] and not row["cap"]
                      and row.get("root_answers") == 0 and not row.get("evidence_error"))
        else:
            marker = "integer_layout_checked" if case in LAYOUT else "totals_checked"
            passed = (applied and checked and success({"row": row}) and evidence.get("draft_retried")
                      and evidence.get(marker) and evidence.get("redeliveries") == 0)
    elif case.endswith("_twice"):
        followup = case == "wrong_value_twice" or case in BATCH
        passed = (applied and not row["correct"] and row["exit_code"] != 0
                  and not evidence.get("confirmed") and not row["timeout"] and not row["cap"]
                  and row.get("root_answers") == 0 and bool(evidence.get("original_followup")) == followup
                  and target not in evidence.get("formats", {}) and not row.get("evidence_error"))
    else:
        passed = applied and success({"row": row}) and checked
        if case in COLUMNS:
            marker = COLUMNS[case][2]
            passed &= bool((activations.get(target, {}).get("read") or {}).get(marker)
                           and evidence.get("formats", {}).get(target, {}).get("retried"))
        if case in BATCH:
            read = activations.get("delta.txt", {}).get("read") or {}
            passed &= bool(read.get("update_checked") and read.get("attempts") == 1
                           and read.get("single_call") and evidence.get("totals_checked"))
        if case == FIRST_OWNER or case in BATCH:
            children = [c for c in row["calls"] if c.get("route") == "child"]
            passed &= bool(children and all(c.get("context", {}).get("read_only") for c in children))
        for name, marker, check in (("delta.txt", "update_checked", "wrong_value"),
                                    ("audit.txt", "selection_checked", "missing_key")):
            if case in (check, BOTH):
                passed &= bool((activations.get(name, {}).get("read") or {}).get(marker)
                               and evidence.get("formats", {}).get(name, {}).get("retried"))
    return dict(seed=seed, case=case, kind=kind, target=target, fault=fault,
                applied=applied, changes=meter.applied, injected=probe.injected,
                prompt_sha256=sha256(meter.root_prompt.encode()).hexdigest(), row=row,
                passed=bool(passed))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--url", required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--jobs", type=int, choices=(1, 2, 3), default=3)
    parser.add_argument("--seeds", type=int, nargs="+", default=[134])
    parser.add_argument("--cases", choices=sorted(set(CASES + REFUSALS + STRESS + VALUES + KEYS + (BOTH, FIRST_OWNER, *COLUMNS, *TOTALS, *BATCH, *LAYOUT))), nargs="+", default=list(CASES))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.binary = args.binary.resolve(strict=True)
    plan = [(seed, case) for seed in args.seeds for case in args.cases]
    with args.output.open("x") as f, ThreadPoolExecutor(args.jobs) as pool:
        print(json.dumps(dict(schema="team-context-v1", model=args.model, binary_sha256=fingerprint(args.binary),
                              cases=args.cases, seeds=args.seeds, jobs=args.jobs)), file=f, flush=True)
        for t in pool.map(lambda pair: run(args, *pair), plan):
            print(json.dumps(t), file=f, flush=True)
            x = t["row"]
            print(t["seed"], t["case"], t["applied"], t["passed"], x["requests"], x["tokens"], x["seconds"],
                  x.get("recovery", {}).get("confirmed"), flush=True)
