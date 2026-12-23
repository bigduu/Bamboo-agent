#!/usr/bin/env python3
"""Compare two trusted Bamboo CLIs. Live provider calls require --live."""

import argparse
from collections import Counter
from datetime import datetime
import hashlib
from itertools import permutations
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import tempfile
import time

from team_gateway import Meter
from team_tasks import KINDS, fixture, schedule


def load(path):
    return json.loads(path.read_bytes())


def fingerprint(path):
    digest = hashlib.sha256()
    with path.open("rb") as binary:
        for chunk in iter(lambda: binary.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def transcript(folder):
    messages = load(folder / "session.json")["messages"]
    if isinstance(messages, list):
        return messages
    version = messages["_bamboo_jsonl_v1"]
    if not re.fullmatch("[a-fA-F0-9-]+", version):
        raise ValueError("Unknown message generation")
    content = (folder / f"session.messages-{version}.jsonl").read_bytes()
    if hashlib.sha256(content).hexdigest() != messages["sha256"]:
        raise ValueError("Incomplete session")
    return [json.loads(line) for line in content.splitlines()]


def evidence(folder, messages=None):
    """Only credit successful reads and board operations. Never export their bodies."""
    calls = {}
    reads = {}
    board = Counter()
    if messages is None:
        messages = transcript(folder)
    for m in messages:
        for c in m.get("tool_calls") or []:
            fn = c["function"]
            if fn["name"] not in ("Read", "team_board"):
                continue
            args = fn.get("arguments", {})
            try:
                args = json.loads(args) if isinstance(args, str) else args
            except ValueError:
                continue
            if isinstance(args, dict):
                calls[c["id"]] = fn["name"], args
        if m["role"] == "tool" and m.get("tool_success") and m["tool_call_id"] in calls:
            name, args = calls.pop(m["tool_call_id"])
            if name == "Read":
                file = Path(args.get("file_path") or args.get("path") or "").name
                reads[file] = datetime.fromisoformat(m["created_at"].replace("Z", "+00:00"))
            else:
                board[
                    (
                        "writes"
                        if args.get("action")
                        not in ("search", "receive", "members", "history", "recruit", "wait")
                        else "reads"
                    )
                ] += 1
    return reads, board


def follows(events, base, other, reads, child):
    completed = set()
    follow = set()
    for event in events:
        if event["type"] == "sub_agent_completed" and event.get("status") == "completed":
            completed.add(event["child_session_id"])
        if not {base, other}.issubset(completed):
            continue
        if event["type"] == "tool_start" and event["tool_name"] == "SubAgent":
            args = event["arguments"]
            if args.get("intent", "chat") == "chat" and args.get("target") == base:
                follow.add(event["tool_call_id"])
        if (
            event["type"] == "tool_complete"
            and event["tool_call_id"] in follow
            and event["result"].get("success")
        ):
            activation = load(child / "actor-authority.json")["activation"]
            return (
                activation["attempt"] >= 2
                and activation["status"] == "succeeded"
                and "delta.txt" in reads
                and reads["delta.txt"]
                >= datetime.fromisoformat(activation["started_at"].replace("Z", "+00:00"))
            )
    return False


def answer_diagnostics(result, expected):
    """Classify strict synthetic results without retaining model text or numbers."""
    if result is None:
        return {"answer_status": "missing_event"}
    if result.get("status") != "finished":
        return {"answer_status": "unfinished"}
    value = result.get("result")
    if not isinstance(value, str) or not value.strip():
        return {"answer_status": "missing_text"}
    text = value.strip()
    if text == expected:
        return {"answer_status": "exact"}
    if not re.fullmatch(r"RESULT=-?(?:0|[1-9][0-9]*)(?:,-?(?:0|[1-9][0-9]*))*", text):
        return {"answer_status": "format"}
    fields = text.removeprefix("RESULT=").split(",")
    target = expected.removeprefix("RESULT=").split(",")
    if len(fields) != len(target):
        return {"answer_status": "arity"}
    return {
        "answer_status": "values",
        "wrong_fields": [i for i, (a, b) in enumerate(zip(fields, target), 1) if a != b],
    }


def reply_diagnostics(messages, result, expected):
    """Headless emits the last Assistant, including a possible tool-call turn."""
    replies = [m for m in messages if m["role"] == "assistant"]
    last = replies[-1].get("content") if replies else None
    cli = result.get("result") if result else None
    return {
        "root_answers": sum(not m.get("tool_calls") for m in replies),
        "earlier_exact": any(
            not m.get("tool_calls")
            and isinstance(m.get("content"), str)
            and m["content"].strip() == expected
            for m in replies[:-1]
        ),
        "last_reply_matches_cli": (
            last == cli if isinstance(last, str) and isinstance(cli, str) else None
        ),
    }


def score(root, events, kind, files, answer, normal, meter):
    result = next((e for e in reversed(events) if e["type"] == "result"), None)
    expected = "RESULT=" + ",".join(map(str, answer))
    diagnosis = answer_diagnostics(result, expected)
    correct = normal and not meter.exhausted and diagnosis["answer_status"] == "exact"
    wire = [v for v in meter.calls if v is not None]
    complete = bool(wire and len(wire) == len(meter.calls))
    tools = [e for e in events if e["type"] == "tool_start"]
    intents = Counter(
        e["arguments"].get("intent", "chat") for e in tools if e["tool_name"] == "SubAgent"
    )
    row = dict(
        **diagnosis,
        correct=correct,
        passed=False,
        requests=len(meter.calls),
        reported=len(wire),
        cap=meter.exhausted,
        tokens=sum(v[2] for v in wire) if complete else None,
        wait=intents["wait"],
        inspect=intents["inspect"],
        members=0,
        board_reads=0,
        board_writes=0,
        condition_conflict=any(
            "Condition wait conflicted" in str(e.get("message", ""))
            for e in events
            if e["type"] == "error"
        ),
    )
    if not root:
        return row
    receipts = {}
    members = set()
    for p in root.glob("**/*-model-call-usage-*.json"):
        r = load(p)
        if r["root_session_id"] != root.name:
            raise ValueError("Unexpected team")
        if receipts.setdefault(r["call_id"], r) != r:
            raise ValueError("Conflicting receipt")
        if r.get("child_session_id") and r["status"] == "success":
            members.add(r["child_session_id"])
    counts = Counter()
    totals = Counter()
    for r in receipts.values():
        u = r["usage"]
        if u["kind"] == "confirmed" and u.get("total_tokens") is not None:
            counts[u.get("input_tokens"), u.get("output_tokens"), u["total_tokens"]] += 1
            totals["child" if "child_session_id" in r else "root"] += u["total_tokens"]
    row.update(
        members=len(members),
        receipts=len(receipts),
        matched=sum((counts & Counter(wire)).values()),
        confirmed=sum(counts.values()),
        confirmed_root=totals.get("root"),
        confirmed_child=totals.get("child"),
    )
    if counts - Counter(wire):
        row["tokens"] = None
    done = {
        e["child_session_id"]
        for e in events
        if e["type"] == "sub_agent_completed" and e.get("status") == "completed"
    }
    messages = transcript(root)
    row.update(reply_diagnostics(messages, result, expected))
    root_reads, board = evidence(root, messages)
    reads = {}
    for child in (root / "children").glob("*"):
        if child.name in members & done:
            reads[child.name], ops = evidence(child)
            board.update(ops)
    # Start notifications alone do not establish that a Child ran. Require
    # distinct completion events, model receipts and assigned-file evidence.
    launches = set()
    for e in events:
        if e["type"] == "sub_agent_started":
            launches.add(e["child_session_id"])
        if (
            e["type"] == "tool_start"
            and e["tool_name"] == "SubAgent"
            and e["arguments"].get("intent") == "wait"
        ):
            break
    delivered = len(members) == 2 and any(
        {a, b} <= launches
        and set(reads[a]).intersection(files) == set(files) - {files[1]}
        and set(reads[b]).intersection(files) == {files[1]}
        and (kind != "reuse" or follows(events, a, b, reads[a], root / "children" / a))
        for a, b in permutations(reads, 2)
    )
    row.update(
        delivered=delivered,
        root_read=bool(root_reads),
        passed=correct
        and delivered
        and not root_reads
        and all(e["tool_name"] not in ("Grep", "Glob", "exec_command", "Bash") for e in tools),
        board_reads=board["reads"],
        board_writes=board["writes"],
    )
    return row


def trial(exe, kind, seed, model, meter, timeout):
    docs, prompt, answer = fixture(kind, seed)
    with tempfile.TemporaryDirectory(prefix="bamboo-team-") as temp, meter.listen() as endpoint:
        home = Path(temp).resolve()
        work, data, tmp = home / "work", home / "data", home / "tmp"
        for d in [work, data, tmp]:
            d.mkdir()
        for name, body in docs.items():
            (work / name).write_text(body, encoding="utf8")
        config = {
            "provider": "openai",
            "features": {"provider_model_ref": True},
            "providers": {
                "openai": {
                    "base_url": endpoint,
                    "api_key": meter.token,
                    "model": model,
                    "runtime_models": [model],
                }
            },
            "defaults": {"chat": {"provider": "openai", "model": model, "reasoning_effort": "low"}},
            "tools": {
                "disabled": [
                    "Bash",
                    "Grep",
                    "Glob",
                    "exec_command",
                    "Edit",
                    "Write",
                    "write_stdin",
                    "WebSearch",
                    "WebFetch",
                    "ViewImage",
                ]
            },
            "subagents": {
                "max_spawn_depth": 1,
                "max_concurrent": 2,
                "max_admitted_per_root": 1 if kind == "limit" else 2,
            },
        }
        (data / "config.json").write_text(json.dumps(config))
        cmd = [
            exe,
            "-p",
            prompt,
            "--data-dir",
            data,
            "--workspace",
            work,
            "--provider",
            "openai",
            "--stream-json",
            "--permission-mode",
            "auto",
            "--reasoning-effort",
            "low",
            "--timeout",
            str(timeout),
            "--log-level",
            "warn",
        ]
        env = dict(
            HOME=str(home),
            TMPDIR=str(tmp),
            LANG="en_US.UTF-8",
            PATH=os.defpath,
            BAMBOO_DATA_DIR=str(data),
            BAMBOO_JIANDU_DATA_DIR=str(home / "jiandu"),
            RUST_MIN_STACK="8388608",
            TOKIO_WORKER_THREADS="4",
        )
        start = time.monotonic()
        with (home / "events").open("w+b") as out, (home / "log").open("w+b") as log:
            proc = subprocess.Popen(
                cmd,
                cwd=work,
                stdin=subprocess.DEVNULL,
                stdout=out,
                stderr=log,
                env=env,
                start_new_session=True,
            )
            try:
                code = proc.wait(timeout=timeout + 25)
            except subprocess.TimeoutExpired:
                code = 124
            finally:
                if proc.poll() is None:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait()
            seconds = round(time.monotonic() - start, 3)
            log.seek(0)
            refused = any(b"native Child admission limit" in line for line in log)
            out.seek(0)
            events = []
            for line in out:
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                if isinstance(event, dict) and "type" in event:
                    events.append(event)
        root = next((p.parent for p in (data / "sessions").glob("*/actor-authority.json")), None)
        snapshot = meter.snapshot()
        try:
            row = score(root, events, kind, list(docs), answer, code == 0, snapshot)
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            # Incomplete stores after a kill are failures, not missing samples.
            # Preserve the terminal condition even if the session store is incomplete.
            terminal = [e for e in events if e["type"] == "result"]
            row = score(None, terminal, kind, list(docs), answer, False, snapshot)
            row["evidence_error"] = True
        row.update(
            routes=snapshot.routes,
            seconds=seconds,
            exit_code=code,
            admission_refusal=refused,
            timeout=code == 124
            or any(e["type"] == "result" and "timed out" in str(e.get("error")) for e in events),
        )
        return row


def compare(pairs):
    valid = [p for p in pairs if all(r["tokens"] is not None for r in p.values())]
    passed = [p for p in pairs if all(r["passed"] for r in p.values())]

    def average(rows, arm, key):
        return round(sum(p[arm][key] for p in rows) / len(rows), 3) if rows else None

    return dict(
        pairs=len(pairs),
        complete_usage_pairs=len(valid),
        both_passed=len(passed),
        arms={
            arm: dict(
                passed=sum(p[arm]["passed"] for p in pairs),
                mean_seconds=average(pairs, arm, "seconds"),
                both_passed_seconds=average(passed, arm, "seconds"),
                mean_tokens=average(valid, arm, "tokens"),
            )
            for arm in ("old", "new")
        },
    )


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--live", action="store_true", required=True)
    cli.add_argument("--old", type=Path, required=True)
    cli.add_argument("--new", type=Path, required=True)
    cli.add_argument("--output", type=Path, required=True)
    cli.add_argument("--cases", choices=KINDS, nargs="+", default=KINDS)
    cli.add_argument("--pairs", type=int, default=1)
    cli.add_argument("--timeout", type=int, default=180)
    cli.add_argument("--max-requests", type=int, default=22)
    args = cli.parse_args()
    if os.name != "posix" or min(args.pairs, args.timeout, args.max_requests) < 1:
        cli.error("Requires POSIX and positive counts")
    env = [os.getenv("BAMBOO_OPENAI_" + k) for k in ("BASE_URL", "MODEL", "API_KEY")]
    if not all(env):
        cli.error("Set BAMBOO_OPENAI_BASE_URL, BAMBOO_OPENAI_MODEL and BAMBOO_OPENAI_API_KEY")
    url, model, key = env
    binaries = {"old": args.old.resolve(), "new": args.new.resolve()}
    if not all(p.is_file() and os.access(p, os.X_OK) for p in binaries.values()):
        cli.error("Both CLIs must be executable")
    cases = list(dict.fromkeys(args.cases))
    results = {k: [] for k in cases}
    with args.output.open("x", encoding="utf8") as out:

        def record(**record):
            print(json.dumps(record, sort_keys=True), file=out, flush=True)

        record(
            binaries={arm: fingerprint(p) for arm, p in binaries.items()},
            model=model,
            timeout=args.timeout,
            max_requests=args.max_requests,
            cases=cases,
            pairs=args.pairs,
        )
        for kind, seed, order in schedule(cases, args.pairs):
            pair = {}
            for arm in order:
                meter = Meter(url, model, key, args.max_requests)
                row = trial(binaries[arm], kind, seed, model, meter, args.timeout)
                record(kind=kind, seed=seed, arm=arm, **row)
                print(kind, seed, arm, row["passed"], row["seconds"], row["tokens"], flush=True)
                pair[arm] = row
            results[kind].append(pair)
        record(summary={k: compare(v) for k, v in results.items()})
    return int(
        any(
            not p["new"]["passed"]
            or not p["old"]["passed"]
            or any(r["tokens"] is None for r in p.values())
            for v in results.values()
            for p in v
        )
    )


if __name__ == "__main__":
    raise SystemExit(main())
