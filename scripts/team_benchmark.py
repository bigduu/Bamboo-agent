#!/usr/bin/env python3
"""Compare two trusted Bamboo CLIs. Live provider calls require --live."""

import argparse
import csv
from collections import Counter
from contextlib import contextmanager, nullcontext
from dataclasses import asdict
from datetime import datetime
import hashlib
from itertools import permutations
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit

from team_evidence import (
    activation_replies, all_observed, diagnose, digest, evidence_counts, handoff, report_status,
)
from team_gateway import Meter
from team_tasks import KINDS, fixture, schedule

EFFORT = "low"


def load(path):
    return json.loads(path.read_bytes())


def fingerprint(path):
    digest = hashlib.sha256()
    with path.open("rb") as binary:
        for chunk in iter(lambda: binary.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def transcript(folder, session=None):
    messages = (load(folder / "session.json") if session is None else session)["messages"]
    if isinstance(messages, list):
        return messages
    version = messages["_bamboo_jsonl_v1"]
    if not re.fullmatch("[a-fA-F0-9-]+", version):
        raise ValueError("Unknown message generation")
    content = (folder / f"session.messages-{version}.jsonl").read_bytes()
    if hashlib.sha256(content).hexdigest() != messages["sha256"]:
        raise ValueError("Incomplete session")
    return [json.loads(line) for line in content.splitlines()]


def member_reports(kind, docs, answer):
    """Build exact report keys from generated inputs without disclosing them in the prompt."""

    def rows(name):
        return csv.DictReader(docs[name + ".txt"].splitlines())

    def pairs(mapping):
        return ",".join(f"{k}={v}" for k, v in sorted(mapping.items()))

    if kind in ("sum", "limit"):
        spec = "冒号后只写自己账单的 paid 总额。"
        values = {"east": answer[0], "west": answer[1]}
    elif kind == "join":
        spec = "items 只列出入选商品和数量，rates 列出所有商品和单价。"
        values = {
            "items": pairs({r["item"]: r["quantity"] for r in rows("items") if r["include"] == "Y"}),
            "rates": pairs({r["item"]: r["unit_price"] for r in rows("rates")}),
        }
    elif kind == "reuse":
        spec = "base 列出所有原库存，delta 列出所有调整后库存，audit 只列出排除的商品字母。"
        base = {r["item"]: int(r["stock"]) for r in rows("base")}
        values = {
            "base": pairs(base),
            "audit": ",".join(sorted(r["item"] for r in rows("audit") if r["exclude"] == "Y")),
            "delta": pairs({r["item"]: base[r["item"]] + int(r["change"]) for r in rows("delta")}),
        }
    else:
        raise ValueError(kind)
    if kind in ("join", "reuse"):
        spec += "商品和数值写作字母=整数，列表按字母升序，以英文逗号分隔，不加空格。"
    instruction = (
        "请告知每名成员，每次完成任务时只回复一行 EVIDENCE=文件名.txt:结果，使用实际文件名。"
        + spec
        + " 你自己的最终回复仍使用 RESULT 格式。"
    )
    return instruction, {f"{k}.txt": f"EVIDENCE={k}.txt:{v}" for k, v in values.items()}


class OutsideWorkspace(ValueError):
    """A successful read did not resolve to a directly assigned fixture file."""

    reason = "outside_workspace"


class FixtureDirectory(OutsideWorkspace):
    """A directory listing must not count as the required file proof."""

    reason = "workspace_directory"


def evidence(folder, messages=None, workspace=None, *, root=False):
    """Only credit successful reads and board operations. Never export their bodies."""
    calls = {}
    reads = {}
    successful_read = False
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
                successful_read = True
                value = args.get("file_path") or args.get("path")
                if not isinstance(value, str) or not value:
                    raise ValueError("Missing Read path")
                path = Path(value)
                if workspace is not None:
                    resolved = (workspace / path).resolve()
                    # A Root listing counts against delegation but proves no file read.
                    # A member must supply the assigned file, never the directory.
                    if resolved == workspace:
                        if root:
                            continue
                        raise FixtureDirectory("Read the fixture directory instead of an assigned file")
                    # A file with the same basename elsewhere is not fixture evidence.
                    if resolved.parent != workspace:
                        raise OutsideWorkspace("Read outside the assigned fixture directory")
                    path = resolved
                elif path.is_absolute() or path.parent != Path("."):
                    path = Path("__unassigned__")
                file = path.name
                reads.setdefault(file, datetime.fromisoformat(m["created_at"].replace("Z", "+00:00")))
            else:
                board[
                    (
                        "writes"
                        if args.get("action")
                        not in ("search", "receive", "members", "history", "recruit", "wait")
                        else "reads"
                    )
                ] += 1
    return reads, board, successful_read


def member_evidence(child, session, messages, reads, parent_messages, wire, expected, limited=()):
    restart = None
    if len(reads) != 1:
        if set(reads) != {"base.txt", "delta.txt"}:
            return {}
        activation = load(child / "actor-authority.json")["activation"]
        restart = datetime.fromisoformat(activation["started_at"].replace("Z", "+00:00"))
    root_id = child.parent.parent.name
    identity = session if session.get("id") == child.name and session.get("parent_session_id") == root_id else {}
    reports = {}
    for name, replies in activation_replies(messages, reads, restart).items():
        if name not in expected:
            continue
        final = replies[-1] if replies else None
        capped = False
        if limited and final and isinstance(final.get("content"), str):
            for i, message in enumerate(messages):
                if message is final and i:
                    receipt = messages[i - 1]
                    if receipt.get("role") == "tool" and receipt.get("tool_success") and receipt.get("tool_call_id"):
                        capped = (digest(receipt["tool_call_id"]), digest(final["content"])) in limited
                    break
        marked = bool(final and (final.get("metadata") or {}).get("output_truncated") is True)
        reports[name] = dict(
            output_limited=capped or marked,
            provider_limited=capped,
            host_limited=marked,
            first=report_status(name, replies[0] if replies else None, expected[name]),
            final=report_status(name, final, expected[name]),
            **handoff(root_id, identity, final, parent_messages, wire),
        )
    return reports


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
            started = datetime.fromisoformat(activation["started_at"].replace("Z", "+00:00"))
            return (
                activation["attempt"] >= 2
                and activation["status"] == "succeeded"
                and "delta.txt" in reads
                and "base.txt" in reads
                and reads["base.txt"] < started <= reads["delta.txt"]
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


def dispatch(events, members):
    """Compare the first observed activation of each member, ignoring later reuses."""
    if len(members) != 2:
        return False, False
    starts, ends = {}, {}
    wait = len(events)
    for i, e in enumerate(events):
        if (
            e["type"] == "tool_start"
            and e["tool_name"] == "SubAgent"
            and e["arguments"].get("intent") == "wait"
        ):
            wait = min(wait, i)
        child = e.get("child_session_id")
        if child in members:
            if e["type"] == "sub_agent_started":
                starts.setdefault(child, i)
            elif e["type"] == "sub_agent_completed" and child not in ends:
                if child not in starts or e.get("status") != "completed":
                    return False, False
                ends[child] = i
    if ends.keys() != members:
        return False, False
    return max(starts.values()) < wait, max(starts.values()) < min(ends.values())


def score(root, events, kind, files, answer, normal, meter, expected_reports=None, workspace=None):
    result = next((e for e in reversed(events) if e["type"] == "result"), None)
    expected = "RESULT=" + ",".join(map(str, answer))
    diagnosis = answer_diagnostics(result, expected)
    correct = normal and not meter.exhausted and diagnosis["answer_status"] == "exact"
    wire = [v for v in meter.calls if v is not None]
    complete = bool(wire and len(wire) == len(meter.calls))
    calls = meter.observations
    model_match = bool(calls) and all(c.models == (meter.model,) for c in calls)
    effort_match = bool(calls) and all(c.effort == EFFORT for c in calls)
    known_tokens = sum(v[2] for v in wire) if wire else None
    cached = [c.cached_tokens for c in calls if c.cached_tokens is not None]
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
        calls=[asdict(c) for c in calls],
        model_match=model_match,
        effort_match=effort_match,
        reports_verified=None,
        first_reports_verified=None,
        known_tokens=known_tokens,
        cached_tokens=sum(cached) if complete and len(cached) == len(calls) else None,
        tokens=known_tokens if complete else None,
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
    row.update(
        member_evidence={},
        dispatched_before_wait=None,
        ownership=None,
        reuse_verified=None,
        handoff_verified=None,
        ready_before_first_answer=None,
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
    root_reads, board, root_read = evidence(root, messages, workspace=workspace, root=True)
    row["root_inputs"] = sorted(set(root_reads).intersection(files))
    reads = {}
    reports = {}
    targets = expected_reports if expected_reports is not None else dict.fromkeys(files)
    for child in (root / "children").glob("*"):
        if child.name in members & done:
            session = load(child / "session.json")
            child_messages = transcript(child, session)
            reads[child.name], ops, _ = evidence(child, child_messages, workspace=workspace)
            member = member_evidence(
                child, session, child_messages, reads[child.name], messages, meter.root_notices, targets,
                meter.limited,
            )
            for name, evidence_row in member.items():
                # Conflicting ownership cannot be resolved by filesystem order.
                reports[name] = evidence_row if name not in reports else None
            board.update(ops)
    # Start notifications alone do not establish that a Child ran. Require
    # distinct completion events, model receipts and assigned-file evidence.
    before_wait, overlap = dispatch(events, members)
    owners = next((
        (a, b) for a, b in permutations(reads, 2)
        if set(reads[a]) == set(files) - {files[1]} and set(reads[b]) == {files[1]}
    ), None) if len(members) == 2 else None
    ownership = owners is not None
    reuse = None
    if kind == "reuse" and owners is not None:
        a, b = owners
        reuse = follows(events, a, b, reads[a], root / "children" / a)
    if kind == "reuse":
        bases = [member for member in reads if "base.txt" in reads[member]]
        deltas = [member for member in reads if "delta.txt" in reads[member]]
        row["delta_same_worker"] = bases == deltas if len(bases) == len(deltas) == 1 else None
        row["new_assignments"] = sum(
            e["tool_name"] == "SubAgent" and e["arguments"].get("intent", "chat") == "chat"
            and not e["arguments"].get("target") for e in tools
        )
    assignment_ok = ownership and (kind != "reuse" or reuse is True)
    delivered = before_wait and assignment_ok
    row.update(
        member_evidence={name: reports.get(name) for name in targets},
        dispatched_before_wait=before_wait if len(members) == 2 and members <= done else None,
        ownership=ownership,
        reuse_verified=reuse,
    )
    if expected_reports is not None:
        for field, key in (("first_reports_verified", "first"), ("reports_verified", "final")):
            row[field] = assignment_ok and all(
                reports.get(name) is not None and reports[name][key] == "exact" for name in targets
            )
    if ownership and all(reports.get(name) is not None for name in targets):
        observations = [reports[name] for name in targets]
        row["handoff_verified"] = all_observed(
            value for r in observations
            for value in ({"full": True, "not_full": False}.get(r["projection"]), r["in_root_request"])
        )
        row["ready_before_first_answer"] = all_observed(r["before_first_answer"] for r in observations)
    row.update(
        delivered=delivered,
        overlap=overlap,
        root_read=root_read,
        passed=correct
        and model_match
        and effort_match
        and delivered
        and (kind == "limit" or overlap)
        and row["reports_verified"] is not False
        and not root_read
        and all(e["tool_name"] not in ("Grep", "Glob", "exec_command", "Bash") for e in tools),
        board_reads=board["reads"],
        board_writes=board["writes"],
    )
    return row


def plugin_cache_dir(override=None):
    """Resolve the runner's cache before assigning a fresh HOME to the CLI."""
    if override is None:
        override = os.getenv("BAMBOO_PLUGIN_CACHE_DIR")
    if override is not None:
        return os.fspath(override) if os.path.isabs(override) else ""
    base = os.getenv("XDG_CACHE_HOME", "")
    if sys.platform == "darwin" or not os.path.isabs(base):
        # expanduser("~/...") can turn an explicitly empty HOME into a root path.
        home = os.getenv("HOME", os.path.expanduser("~"))
        if not os.path.isabs(home):
            return ""
        suffix = "Library/Caches" if sys.platform == "darwin" else ".cache"
        base = os.path.join(home, suffix)
    return os.path.join(base, "bamboo", "benchmarks")


def plugin_environment(*, background=False, plugins=False, cache_dir=None, eager=False):
    if not (plugins or background):
        return {"BAMBOO_PLUGIN_OFFLINE": "1"}
    # Reusing archives must not move an on-demand install onto the startup path.
    env = {"BAMBOO_PLUGIN_CACHE_DIR": plugin_cache_dir(cache_dir)}
    if background:
        env["BAMBOO_PLUGIN_STARTUP"] = "background"
    elif eager:
        env["BAMBOO_PLUGIN_STARTUP"] = "eager"
    mirror = os.getenv("BAMBOO_PLUGIN_NPM_MIRROR")
    if mirror in ("tencent", "npmmirror"):
        env["BAMBOO_PLUGIN_NPM_MIRROR"] = mirror
    return env


def plugin_metadata(plugins):
    """Report requested transport settings without recording local paths."""
    env = plugin_environment(plugins=plugins)
    return {
        "shared_plugin_cache": bool(env.get("BAMBOO_PLUGIN_CACHE_DIR")),
        "plugin_mirror": env.get("BAMBOO_PLUGIN_NPM_MIRROR"),
    }


def natural_team_prompt(prompt, kind, seed):
    """Plain human tasks. No Bamboo header, dispatch labels or answer information."""
    if kind == "reuse":
        request = (
            "请安排两名成员进行独立审核，初始库存和排除清单分别由不同成员负责，追加任务交回原成员。",
            "请让两位成员分工，一人负责库存，另一人独立复核排除清单，后续调整由原成员完成。",
            "Use two agents for an independent review. Send the follow-up to the original worker.",
        )[seed % 3]
    else:
        request = "只分工汇总，不要独立审核。" if seed % 2 == 0 else ""
    return request + prompt


class TrialHistory:
    """Own one disposable data directory across successive native CLI processes."""

    def __init__(self):
        self.home = None

    def __enter__(self):
        self.directory = tempfile.TemporaryDirectory(prefix="bamboo-team-history-")
        self.home = self.directory.__enter__()
        self.port = 0
        self.token = None
        self.config_digest = None
        self.attempts = 0
        return self

    def __exit__(self, *info):
        self.home = self.token = self.config_digest = None
        self.port = 0
        return self.directory.__exit__(*info)

    def reopen(self):
        if not self.home:
            raise RuntimeError("Trial history is closed")
        return nullcontext(self.home)

    def next_workspace(self, config):
        if not self.home:
            raise RuntimeError("Trial history is closed")
        # A restart uses the migrated settings from the first process.
        signature = digest(json.dumps(config, sort_keys=True))
        if self.config_digest is not None and signature != self.config_digest:
            raise ValueError("Cannot change configuration within one trial history")
        self.config_digest = signature
        # Even a process that never saves a root has consumed its workspace.
        work = Path(self.home).resolve() / f"work-{self.attempts}"
        self.attempts += 1
        return work

    @contextmanager
    def listen(self, meter):
        # Native startup migrates providers and credentials out of config.json.
        # Keep that provider intact across restarts. Fail before launching the
        # CLI if another listener claimed the port between two processes.
        if not self.home:
            raise RuntimeError("Trial history is closed")
        if self.token is not None:
            meter.token = self.token
        with meter.listen(port=self.port) as endpoint:
            self.port = urlsplit(endpoint).port
            self.token = meter.token
            yield endpoint


def trial(
    exe, kind, seed, model, meter, timeout, require_reports=False, *, mode=None, background=False,
    require_handoff=False, check_recovery=None, review_contract=False, auto_review=False, history=None,
    plugins=False, cache_dir=None, eager=False,
):
    docs, prompt, answer = fixture(kind, seed)
    expected = None
    if mode is not None:
        from team_tasks import paired_prompt

        prompt = paired_prompt(kind, mode)
        if (require_reports or require_handoff) and mode == "solo":
            raise ValueError("Member reports require a team")
    if require_reports or require_handoff:
        instruction, expected = member_reports(kind, docs, answer)
        prompt += instruction
    if auto_review:
        if review_contract or not require_handoff:
            raise ValueError("Use unmarked handoff prompts for automatic review")
        prompt = natural_team_prompt(prompt, kind, seed)
    if review_contract:
        if kind != "reuse" or not require_handoff:
            raise ValueError("Expected a reuse task with handoff checks")
        # No answer information. The same explicit task declaration goes to
        # both binaries. Assignment identifiers vary independently of values.
        owner, review, follow = (("inventory", "exclusions", "adjust") if seed % 2
                                 else ("first", "second", "next"))
        plan = dict(owner=owner, review=review, followup=follow)
        prompt = ("Bamboo-Team-Review: " + json.dumps(plan, separators=(",", ":")) + "\n" + prompt
                  + f" 每个 SubAgent chat 的 message 必须以任务标签加空格开头。"
                    f"base.txt 用 [{owner}]，audit.txt 用 [{review}]，delta.txt 用 [{follow}]。"
                    "标签只写在任务开头，不写入回执。审核员的回执冒号后只写逗号分隔的字母，不带等号或数值。")
    meter.root_prompt = prompt
    directory = history.reopen() if history is not None else tempfile.TemporaryDirectory(prefix="bamboo-team-")
    listener = history.listen(meter) if history is not None else meter.listen()
    with directory as temp, listener as endpoint:
        home = Path(temp).resolve()
        data, tmp = home / "data", home / "tmp"
        previous = set()
        if history is not None:
            previous = set((data / "sessions").glob("*/actor-authority.json"))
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
            "defaults": {"chat": {"provider": "openai", "model": model, "reasoning_effort": EFFORT}},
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
        work = history.next_workspace(config) if history is not None else home / "work"
        work.mkdir()
        for d in [data, tmp]:
            d.mkdir(exist_ok=history is not None)
        for name, body in docs.items():
            (work / name).write_text(body, encoding="utf8")
        if history is None or not (data / "config.json").exists():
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
            EFFORT,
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
        env.update(plugin_environment(
            background=background, plugins=plugins, cache_dir=cache_dir, eager=eager
        ))
        meter.prepare_trial(exe, work, data, env)
        with (home / "events").open("w+b") as out, (home / "log").open("w+b") as log:
            meter.cli_started_at = time.time()
            start = time.monotonic()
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
        created = set((data / "sessions").glob("*/actor-authority.json")) - previous
        root = next(iter(created)).parent if len(created) == 1 else None
        snapshot = meter.snapshot(drain_seconds=20 if code == 0 else 0)
        try:
            row = score(root, events, kind, list(docs), answer, code == 0, snapshot, expected, work)
            if check_recovery and root:
                row["recovery"] = check_recovery(root, events, work, expected)
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
            # Score the CLI answer independently. A missing proof always fails the trial.
            # Preserve the terminal condition even if the session store is incomplete.
            terminal = [e for e in events if e["type"] == "result"]
            row = score(None, terminal, kind, list(docs), answer, code == 0, snapshot)
            row["evidence_failure"] = (
                error.reason if isinstance(error, OutsideWorkspace) else "incomplete_store"
            )
            row["evidence_error"] = True
        row.update(
            first_request_s=(
                round(meter.first_request_at - start, 3) if meter.first_request_at is not None else None
            ),
            routes=snapshot.routes,
            seconds=seconds,
            exit_code=code,
            admission_refusal=refused,
            timeout=code == 124
            or any(e["type"] == "result" and "timed out" in str(e.get("error")) for e in events),
        )
        if history is not None:
            row.update(previous_roots=len(previous), created_roots=len(created))
        if mode != "solo":
            row["diagnoses"] = diagnose(kind, row)
        if require_handoff:
            row["passed"] = (
                row["passed"] and row["handoff_verified"] is True
                and row["ready_before_first_answer"] is True
            )
        row.update(meter.trial_metrics(start))
        if mode == "solo":
            row["passed"] = (
                row["correct"]
                and row["model_match"]
                and row["effort_match"]
                and not row.get("evidence_error")
                and row["members"] == 0
                and row.get("root_inputs") == sorted(docs)
                and all(e["tool_name"] == "Read" for e in events if e["type"] == "tool_start")
            )
        return row


def compare(pairs):
    valid = [
        p for p in pairs
        if all(r["model_match"] and r["effort_match"] and r["tokens"] is not None for r in p.values())
    ]
    passed = [p for p in pairs if all(r["passed"] for r in p.values())]

    def average(rows, arm, key):
        return round(sum(p[arm][key] for p in rows) / len(rows), 3) if rows else None

    return dict(
        pairs=len(pairs),
        complete_usage_pairs=len(valid),
        both_passed=len(passed),
        evidence={arm: evidence_counts([p[arm] for p in pairs]) for arm in ("old", "new")},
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
    cli.add_argument(
        "--with-plugins", action="store_true",
        help="Install Jiandu and Nova eagerly in fresh homes and reuse verified archives",
    )
    cli.add_argument(
        "--require-reports",
        action="store_true",
        help="Request and check exact member reports in addition to the final answer",
    )
    cli.add_argument(
        "--require-handoff",
        action="store_true",
        help="Require exact reports, notices before the first Root answer and full notices in the last Root request",
    )
    args = cli.parse_args()
    args.require_reports = args.require_reports or args.require_handoff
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
            reasoning_effort=EFFORT,
            require_reports=args.require_reports,
            require_handoff=args.require_handoff,
            plugins=args.with_plugins,
            **plugin_metadata(args.with_plugins),
            timeout=args.timeout,
            max_requests=args.max_requests,
            cases=cases,
            pairs=args.pairs,
        )
        for kind, seed, order in schedule(cases, args.pairs):
            pair = {}
            for arm in order:
                meter = Meter(url, model, key, args.max_requests)
                row = trial(
                    binaries[arm], kind, seed, model, meter, args.timeout,
                    args.require_reports, plugins=args.with_plugins, eager=args.with_plugins,
                    require_handoff=args.require_handoff,
                )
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
