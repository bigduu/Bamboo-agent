"""Controlled faults for a trusted Bamboo CLI. All provider traffic is loopback."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
import threading

from team_benchmark import fingerprint, member_reports, trial
from team_evidence import diagnose, root_notices
from team_gateway import Handler, Meter
from team_handoff_check import Provider
from team_tasks import fixture


class FaultProxy(Handler):
    """Change only the benchmark's local Root request, before the meter sees it."""

    def request_body(self, size):
        body = super().request_body(size)
        probe = self.server.meter.probe
        if probe.condition not in ("truncate", "drop", "reformat"):
            return body
        data = json.loads(body)
        if root_notices(data, probe.prompt) is None:
            return body
        for i, m in enumerate(data["messages"]):
            text = m.get("content")
            if (m["role"] == "user" and isinstance(text, str)
                    and text.startswith("Runtime notification: child session `")
                    and probe.reports[probe.target] in text):
                if probe.condition == "truncate":
                    report = probe.reports[probe.target]
                    m["content"] = text[:text.index(report) + len(report) - 1]
                elif probe.condition == "drop":
                    del data["messages"][i]
                else:
                    m["content"] += "\n"
                probe.injected.set()
                return json.dumps(data, ensure_ascii=False).encode()
        return body


def call(name, identifier, **args):
    return dict(index=0, id="call_" + identifier, type="function",
                function=dict(name=name, arguments=json.dumps(args)))


class ScriptedTeam(Provider):
    def response(self, reply):
        s = self.server
        if s.condition in ("budget", "wrong_value") and reply == s.reports[s.target]:
            s.injected.set()
            return reply[:-1], "length" if s.condition == "budget" else "stop"
        return super().response(reply)

    def answer(self, messages):
        s = self.server
        users = [m["content"] for m in messages if m["role"] == "user" and isinstance(m.get("content"), str)]
        if s.prompt in users:
            return self.root(messages, users)
        for name in reversed(list(s.reports)):
            if not any("ASSIGN " + name in text for text in users):
                continue
            if any(m.get("tool_call_id") == "call_read_" + name.split(".")[0] for m in messages):
                return s.reports[name]
            for message in messages:
                for line in str(message.get("content")).splitlines():
                    if line.startswith("Workspace path: "):
                        workspace = Path(line.removeprefix("Workspace path: "))
                        if workspace.name == "work" and workspace.parent.name.startswith("bamboo-team-"):
                            return [call("Read", "read_" + name.split(".")[0], file_path=str(workspace / name))]
        return "{}"

    def root(self, messages, users):
        s = self.server
        calls = [t for m in messages for t in m.get("tool_calls", []) if t["function"]["name"] == "SubAgent"]
        initial = list(s.reports)[:2]
        if s.condition == "skip_review":
            initial.remove("audit.txt")
        if not calls:
            if s.condition == "skip_review":
                s.injected.set()
            return [
                dict(call("SubAgent", name.split(".")[0], role="worker", message="ASSIGN " + name), index=i)
                for i, name in enumerate(initial)
            ]
        notices = [text for text in users if text.startswith("Runtime notification: child session `")]
        if s.kind == "reuse" and not any("ASSIGN delta.txt" in t["function"]["arguments"] for t in calls):
            if all(any(s.reports[name] in text for text in notices) for name in initial):
                if s.condition == "new_worker":
                    s.injected.set()
                    return [call("SubAgent", "delta", role="worker", message="ASSIGN delta.txt")]
                for m in messages:
                    if m.get("tool_call_id") == "call_base":
                        actor = json.loads(m["content"]).get("actor_id")
                        if actor:
                            return [call("SubAgent", "delta", intent="chat", target=actor, message="ASSIGN delta.txt")]
        needed = len(initial) + int(s.kind == "reuse")
        if len(notices) < needed and len(calls) < 5:
            return [call("SubAgent", f"wait_{len(calls)}", intent="wait")]
        return s.result


def run(binary, kind, seed, condition, target):
    docs, instruction, answer = fixture(kind, seed)
    extra, reports = member_reports(kind, docs, answer)
    with ThreadingHTTPServer(("127.0.0.1", 0), ScriptedTeam) as server:
        server.prompt = instruction + extra
        server.result = "RESULT=" + ",".join(map(str, answer))
        server.reports = reports
        server.kind, server.condition, server.target = kind, condition, target
        server.injected = threading.Event()
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            meter = Meter(f"http://127.0.0.1:{server.server_port}/v1", "fixture", "fixture", 24)
            meter.handler, meter.probe = FaultProxy, server
            row = trial(binary, kind, seed, "fixture", meter, 90, require_handoff=True)
            return dict(kind=kind, seed=seed, condition=condition, target=target,
                        injected=server.injected.is_set(), row=row)
        finally:
            server.shutdown()
            thread.join()


FAULTS = {
    "budget": "output_limit",
    "truncate": "result_truncated",
    "skip_review": "review_omitted",
    "drop": "handoff_missing",
    "new_worker": "reuse_mismatch",
}


def baseline(kind, row):
    """Map only the previous Team fields to alerts. No dedicated classifier existed."""
    members = row["member_evidence"]
    alerts = []
    for name, evidence in members.items():
        if not evidence:
            continue
        if evidence["projection"] == "not_full":
            alerts.append(("result_truncated", name))
        elif evidence["in_root_request"] is False:
            alerts.append(("handoff_missing", name))
    if kind == "reuse":
        if members.get("base.txt") and members.get("delta.txt") and not members.get("audit.txt"):
            alerts.append(("review_omitted", "audit.txt"))
        elif row["reuse_verified"] is False or (row["members"] == 3 and all(members.values())):
            alerts.append(("reuse_mismatch", "delta.txt"))
    return alerts


def schedule(seeds):
    for seed in seeds:
        target = "east.txt" if seed % 2 else "west.txt"
        cases = [
            ("sum", "clean", target), ("sum", "budget", target),
            ("sum", "truncate", target), ("sum", "drop", target),
            ("sum", "reformat", target), ("sum", "wrong_value", target),
            ("reuse", "clean", "base.txt"), ("reuse", "skip_review", "audit.txt"),
            ("reuse", "new_worker", "delta.txt"),
        ]
        for kind, condition, name in cases if seed % 2 else reversed(cases):
            yield kind, seed, condition, name


def measure(records, predict):
    """Exact set accuracy includes member attribution. Count every missed injection."""
    rows = []
    for r in records:
        truth = FAULTS.get(r["condition"])
        predicted = set(map(tuple, predict(r["kind"], r["row"])))
        rows.append((truth, r["target"], predicted, r["kind"]))
    summary = {}
    for fault in FAULTS.values():
        positive = [(target, p) for t, target, p, _ in rows if t == fault]
        domain = "reuse" if fault in ("review_omitted", "reuse_mismatch") else "sum"
        negative = [p for t, _, p, k in rows if k == domain and t != fault]
        correct = sum(p == {(fault, target)} for target, p in positive)
        fp = sum(any(label == fault for label, _ in p) for p in negative)
        summary[fault] = dict(
            exposed=len(positive), correct=correct,
            abstained=sum(not p for _, p in positive),
            accuracy=correct / len(positive) if positive else None,
            unexposed=len(negative), false_positives=fp,
            false_positive_rate=fp / len(negative) if negative else None,
        )
    controls = [p for t, _, p, _ in rows if t is None]
    return dict(by_fault=summary, controls=len(controls), control_alerts=sum(map(bool, controls)),
                off_target=sum(any(member != target for _, member in p)
                               for t, target, p, _ in rows if t is not None))


def summary(records, seeds):
    if sorted((r["kind"], r["seed"], r["condition"], r["target"]) for r in records) != sorted(schedule(seeds)):
        raise ValueError("Incomplete or mismatched trial set")
    if not seeds or len(seeds) != len(set(seeds)):
        raise ValueError("Expected distinct seeds")
    valid = []
    gaps = 0
    for r in records:
        row = r["row"]
        if (r["injected"] != (r["condition"] != "clean") or row["exit_code"] != 0
                or row.get("evidence_error") or row["timeout"] or row["cap"]
                or not row["model_match"] or not row["effort_match"] or not row["correct"]
                or row["tokens"] is None):
            continue
        valid.append(r)
        if r["condition"] not in FAULTS:
            expected = ("east.txt", "west.txt") if r["kind"] == "sum" else ("base.txt", "audit.txt", "delta.txt")
            if any(not (row["member_evidence"].get(name) or {}).get("wire_state") for name in expected):
                gaps += 1
    return dict(invalid=len(records) - len(valid), valid=len(valid), control_gaps=gaps, host=host_check(valid),
                baseline=measure(valid, baseline), optimized=measure(valid, diagnose))


def host_check(records):
    """Check the native worker marker, parent warning and actual Root delivery together."""
    result = dict(exposed=0, warned=0, unexposed=0, false_positives=0, missing=0)
    for record in records:
        if record["kind"] != "sum":
            continue
        for name in ("east.txt", "west.txt"):
            evidence = record["row"]["member_evidence"].get(name) or {}
            limited = record["condition"] == "budget" and name == record["target"]
            result["exposed" if limited else "unexposed"] += 1
            if not all(k in evidence for k in ("host_limited", "limit_warning", "provider_limited")):
                result["missing"] += 1
            elif limited:
                if (evidence["provider_limited"] and evidence["host_limited"] and evidence["limit_warning"]
                        and evidence["in_root_request"] and evidence["before_first_answer"]):
                    result["warned"] += 1
            elif evidence["host_limited"] or evidence["limit_warning"]:
                result["false_positives"] += 1
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--binary", type=Path)
    mode.add_argument("--replay", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--require-limit-warning", action="store_true",
                        help="Also require the native warning on all and only limited replies")
    parser.add_argument("--seeds", type=int, nargs="+", default=[1, 2, 3, 4])
    parser.add_argument("--jobs", type=int, choices=(1, 2, 3, 4), default=1)
    args = parser.parse_args()
    if args.replay:
        with args.replay.open() as source:
            header = json.loads(next(source))
            if header.get("schema") != 1:
                parser.error("Unknown capture schema")
            seeds = header["seeds"]
            records = [json.loads(line) for line in source]
    else:
        if not args.output:
            parser.error("--output is required for native trials")
        seeds = args.seeds
        if len(seeds) != len(set(seeds)):
            parser.error("Use distinct seeds")
        binary = args.binary.resolve()
        records = []
        with args.output.open("x") as out, ThreadPoolExecutor(args.jobs) as pool:
            print(json.dumps(dict(schema=1, scripted=True, binary_sha256=fingerprint(binary),
                                  seeds=seeds, jobs=args.jobs)), file=out, flush=True)
            for record in pool.map(lambda case: run(binary, *case), schedule(seeds)):
                print(json.dumps(record, sort_keys=True), file=out, flush=True)
                records.append(record)
    result = summary(records, seeds)
    print(json.dumps(result, indent=2))
    scores = result["optimized"]
    host = result["host"]
    host_failed = host["missing"] or host["warned"] != host["exposed"] or host["false_positives"]
    return int(bool((args.require_limit_warning and host_failed) or result["invalid"] or result["control_gaps"]
                    or scores["control_alerts"] or scores["off_target"]
                    or any(s["correct"] < s["exposed"] or s["false_positives"]
                           for s in scores["by_fault"].values())))


if __name__ == "__main__":
    raise SystemExit(main())
