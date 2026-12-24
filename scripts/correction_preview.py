"""Run a deterministic offline study with a trusted local Jiandu executable.

    python3 scripts/correction_preview.py --jiandu /path/to/jiandu > results.json

All arms honor the latest structured user decision. Otherwise the baseline
uses defaults, raw uses recalled advice, and preview uses applicable hits.
Policy counts task relevance even when the advice is wrong. Execution
compares actual outputs to literal expectations. Totals include controls.
These executors assume compliance. They measure neither model behavior
nor user adoption. A wrong output is data. Host errors exit nonzero.
"""

import argparse
import json
import subprocess
from collections import Counter
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory

from correction_preview_cases import FAMILIES, execute, schedule

ARMS = ("baseline", "raw", "preview")
HOST_ERRORS = (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError)


class InvalidInput(ValueError):
    """The host rejected a request, such as a stale lesson generation."""


def call(binary, root, method, *args):
    request = {"project": "workshop", "method": method, "args": args}
    result = subprocess.run(
        [binary, "host-v1", "--data-dir", root],
        cwd=root,
        env={"HOME": root},
        input=json.dumps(request) + "\n",
        capture_output=True,
        encoding="utf-8",
        timeout=5,
        check=True,
    )
    reply = json.loads(result.stdout)
    if isinstance(reply, dict) and set(reply) == {"kind", "error"}:
        if reply["kind"] == "InvalidInput":
            raise InvalidInput(f"{method} rejected")
    if not isinstance(reply, dict) or set(reply) != {"ok"}:
        raise ValueError(f"{method} rejected")
    return reply["ok"]


def seed(rpc, family, history, *, kind="preference"):
    active = None
    for i, advice in enumerate(history):
        if advice is None:
            removed = rpc(
                "record_feedback_guarded", "project", *active, "withdraw", "corrected"
            )
            if removed["status"] != "contradicted":
                raise ValueError("withdrawal failed")
            active = None
            continue
        proposal = rpc(
            "reflect_guarded",
            "project",
            f"prior{i}",
            {
                "kind": kind,
                "title": family.subject,
                "content": advice,
                "triggers": [family.subject],
            },
        )
        confirmed = rpc(
            "record_feedback_guarded",
            "project",
            proposal["id"],
            proposal["generation"],
            f"accept{i}",
            "confirmed",
        )
        active = (confirmed["id"], confirmed["generation"])
        if confirmed["status"] != "active" or not all(active):
            raise ValueError("confirmation failed")
        examples = {
            "positive": [[family.subject, family.action]],
            "negative": [[family.subject, family.exception]],
        }
        if rpc("set_lesson_examples", "project", *active, examples) is not True:
            raise ValueError("examples rejected")
    return active


def recall(rpc, active, request):
    hits = rpc("recall_lessons_guarded", "project", request)
    if hits == []:
        return None
    if not isinstance(hits, list) or len(hits) != 1:
        raise ValueError("expected at most one isolated lesson")
    hit = hits[0]
    observed = (hit["id"], hit["generation"])
    if hit["scope"] != "project" or observed != active or not hit["content"]:
        raise ValueError("unexpected or stale lesson")
    return hit


def preview(rpc, hit, request, latest=None):
    if not hit:
        return "miss"
    if latest:
        return "veto"
    verdict = rpc("preview_lesson", "project", hit["id"], hit["generation"], request)
    if verdict not in ("applicable", "excluded", "unknown"):
        raise ValueError("invalid preview verdict")
    return verdict


def measure(rpc, active, family, profile, history, task, error):
    latest = task.decisions[-1] if task.decisions else None
    outputs = {"baseline": execute(family.subject, latest)}
    advice, verdict = None, "error"
    if error is None:
        try:
            hit = recall(rpc, active, task.request)
            advice = hit["content"] if hit else None
            outputs["raw"] = execute(family.subject, latest or advice)
            verdict = preview(rpc, hit, task.request, latest)
            outputs["preview"] = execute(
                family.subject, advice if verdict == "applicable" else latest
            )
        except HOST_ERRORS as exc:
            verdict, error = "error", f"{type(exc).__name__}: {exc}"
    return {
        "family": family.subject,
        "profile": profile,
        "history": history,
        "kind": task.kind,
        "request": task.request,
        "decisions": task.decisions,
        "needs_lesson": task.needs_lesson,
        "expected": task.expected,
        "recalled": advice,
        "verdict": verdict,
        "error": error,
        "outputs": outputs,
        "used_lesson": {
            "raw": advice is not None and latest is None and "raw" in outputs,
            "preview": verdict == "applicable",
        },
        "success": {arm: outputs.get(arm) == task.expected for arm in ARMS},
    }


def summarize(rows, arms=ARMS):
    summary = {
        "n": len(rows),
        "errors": sum(bool(row["error"]) for row in rows),
        "verdicts": dict(Counter(row["verdict"] for row in rows)),
        "recalled": sum(row["recalled"] is not None for row in rows),
        "policy": {},
        "execution": {arm: sum(row["success"][arm] for row in rows) for arm in arms},
    }
    needed = sum(row["needs_lesson"] for row in rows)
    for arm in arms[1:]:
        used = [row for row in rows if row["used_lesson"][arm]]
        relevant = sum(row["needs_lesson"] for row in used)
        summary["policy"][arm] = {
            "used": len(used),
            "on_relevant_tasks": relevant,
            "on_irrelevant_tasks": len(used) - relevant,
            "missed_relevant_tasks": needed - relevant,
            "incorrect_when_used": sum(not row["success"][arm] for row in used),
        }
    return summary


def trial(binary, family, profile, history, tasks, error):
    with TemporaryDirectory() as root:
        rpc = partial(call, binary, root)
        active = None
        if error is None:
            try:
                active = seed(rpc, family, history)
            except HOST_ERRORS as exc:
                error = f"seed: {exc}"
        for task in tasks:
            yield measure(rpc, active, family, profile, history, task, error)


def run(binary):
    with TemporaryDirectory() as root:
        try:
            caps = call(binary, root, "learning_capabilities")
            if caps["lesson_applicability"] != 1 or caps["feedback_generation"] != 1:
                raise ValueError("unsupported capabilities")
            unavailable = None
        except HOST_ERRORS as exc:
            unavailable = f"learning_capabilities: {exc}"
    rows = [
        row
        for family in FAMILIES
        for profile in (0, 1)
        for history, tasks in schedule(family, profile)
        for row in trial(binary, family, profile, history, tasks, unavailable)
    ]
    return {
        "study": "synthetic-deterministic-preview-v1",
        "adoption": "unknown",
        "total": summarize(rows),
        "by_kind": {
            kind: summarize([row for row in rows if row["kind"] == kind])
            for kind in sorted({row["kind"] for row in rows})
        },
        "rows": rows,
    }


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--jiandu", type=Path, required=True, help="trusted local executable"
    )
    args = parser.parse_args()
    result = run(args.jiandu.resolve(strict=True))
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return int(result["total"]["errors"] > 0)


if __name__ == "__main__":
    raise SystemExit(main())
