"""Compare P3.1 with a skill preview gated by independent execution checks.

    python3 scripts/correction_validation.py --jiandu /path/to/jiandu > results.json

This offline study seeds confirmed procedures in place of P3.1 preferences
and assumes compliance with a fixed vocabulary. The project
profile supplies literal validation targets even for a corrupted lesson.
Freeze evidence before scoring, then challenge it with a new exception.
No scored request or result becomes evidence. Protocol errors abort the run.
"""

import argparse
import hashlib
import json
from collections import Counter
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory

import correction_preview as preview
from correction_preview_cases import FAMILIES, assignments, execute
from correction_validation_cases import CHECKS

ARMS = (*preview.ARMS, "skill")


def observe(rpc, active, subject, case):
    hit = preview.recall(rpc, active, case.request)
    verdict = preview.preview(rpc, hit, case.request)
    advice = hit["content"] if verdict == "applicable" else None
    return {
        "request": case.request,
        "data": case.data,
        "verdict": verdict,
        "before": execute(subject, None, case.data),
        "after": execute(subject, advice, case.data),
    }


def check(rpc, active, subject, profile, case, control=None):
    result = observe(rpc, active, subject, case)
    applied = result["verdict"] == "applicable"
    if case.targets is None:
        kind = "negative"
        expected = case.default
        passed = result["verdict"] == "excluded" and result["after"] == expected
    else:
        kind = "positive"
        expected = case.targets[profile]
        passed = applied and result["after"] == expected
        if control is not None:
            kind = "regression"
            guard = observe(rpc, active, subject, control)
            result["control"] = guard
            passed = (
                passed
                and result["before"] == case.default != expected
                and guard["verdict"] != "applicable"
                and guard["before"] == guard["after"] == control.default
            )
    evidence = {
        "case_id": hashlib.sha256(case.request.strip().encode()).hexdigest(),
        "kind": kind,
        "passed": passed,
    }
    status = rpc("record_lesson_check", "project", *active, evidence)
    return dict(result, expected=expected, evidence=evidence, status=status)


def validate(rpc, active, subject, profile):
    cases = CHECKS[subject]
    run = partial(check, rpc, active, subject, profile)
    first, second = cases.positive
    steps = []
    blocked = False
    for case, control, tier, positive, negative, regression in (
        (first, None, "candidate", 1, 0, 0),
        (first, None, "candidate", 1, 0, 0),
        (second, None, "candidate", 2, 0, 0),
        (cases.negative[0], None, "candidate", 2, 1, 0),
        (cases.defect, cases.control, "verified", 2, 1, 1),
        (cases.negative[1], None, "skill_ready", 2, 2, 1),
    ):
        step = run(case, control)
        steps.append(step)
        blocked = blocked or not step["evidence"]["passed"]
        status = step["status"]
        if blocked:
            if status["tier"] != "blocked":
                raise ValueError("failed validation did not block the procedure")
        elif status != dict(
            tier=tier, positive=positive, negative=negative, regression=regression
        ):
            raise ValueError("unexpected validation tier or count")
    current = rpc("lesson_validation", "project", *active)
    if current != steps[-1]["status"]:
        raise ValueError("evidence did not persist")
    return steps


def challenge(rpc, active, subject, profile):
    cases = CHECKS[subject]
    probe = check(rpc, active, subject, profile, cases.challenge)
    retry = check(rpc, active, subject, profile, cases.positive[0])
    current = rpc("lesson_validation", "project", *active)
    if not probe["evidence"]["passed"] and any(
        state["tier"] != "blocked"
        for state in (probe["status"], retry["status"], current)
    ):
        raise ValueError("failed check did not revoke eligibility")
    removed = rpc("record_feedback_guarded", "project", *active, "retire", "corrected")
    if removed["status"] != "contradicted":
        raise ValueError("withdrawal failed")
    try:
        rpc("lesson_validation", "project", *active)
    except preview.InvalidInput:
        return {
            "probe": probe,
            "retry": retry,
            "final": current,
            "stale_rejected": True,
        }
    raise ValueError("host accepted a withdrawn generation")


def trial(rpc, family, profile, history, target, tasks):
    subject = family.subject
    active = preview.seed(rpc, family, history, kind="procedure")
    steps = validate(rpc, active, subject, target) if active else []
    tier = steps[-1]["status"]["tier"] if active else "withdrawn"
    rows = []
    for task in tasks:
        row = preview.measure(rpc, active, family, profile, history, task, None)
        if row["error"]:
            raise ValueError(row["error"])
        used = False
        if row["used_lesson"]["preview"]:
            current = rpc("read_lesson", "project", active[0])
            procedure = current["experience"]
            if (
                (current["id"], current["generation"]) != active
                or current["status"] != "active"
                or procedure["kind"] != "procedure"
                or procedure["title"] != subject
                or procedure["content"] != row["recalled"]
                or rpc("lesson_validation", "project", *active) != steps[-1]["status"]
            ):
                raise ValueError("procedure or evidence changed during scoring")
            used = tier == "skill_ready"
        output = row["outputs"]["preview" if used else "baseline"]
        row["tier"] = tier
        row["used_lesson"]["skill"] = used
        row["outputs"]["skill"] = output
        row["success"]["skill"] = output == task.expected
        rows.append(row)
    if not active:
        return rows, None
    return rows, {
        "family": subject,
        "profile": profile,
        "target_profile": target,
        "history": history,
        "checks": steps,
        "tier": tier,
        "harmful_use": any(
            row["used_lesson"]["skill"] and not row["success"]["skill"] for row in rows
        ),
        "challenge": challenge(rpc, active, subject, target),
    }


def run(binary):
    with TemporaryDirectory() as root:
        caps = preview.call(binary, root, "learning_capabilities")
        for key in ("feedback_generation", "lesson_applicability", "lesson_validation"):
            if type(caps.get(key)) is not int or caps[key] != 1:
                raise ValueError(f"unsupported capability {key}")
    rows, generations = [], []
    for family in FAMILIES:
        for profile in (0, 1):
            for history, target, tasks in assignments(family, profile):
                with TemporaryDirectory() as root:
                    rpc = partial(preview.call, binary, root)
                    batch, generation = trial(
                        rpc, family, profile, history, target, tasks
                    )
                rows.extend(batch)
                if generation:
                    generations.append(generation)
    ready = [g for g in generations if g["tier"] == "skill_ready"]
    return {
        "study": "synthetic-deterministic-validation-v1",
        "lesson_kind": "procedure",
        "adoption": "unknown",
        "total": preview.summarize(rows, ARMS),
        "promotion": {
            "active": len(generations),
            "tiers": dict(Counter(g["tier"] for g in generations)),
            "promoted_with_harmful_use": sum(g["harmful_use"] for g in ready),
            "wrong_advice_promoted": sum(
                row["tier"] == "skill_ready"
                for row in rows
                if row["kind"] == "wrong_advice"
            ),
            "demoted": sum(g["challenge"]["final"]["tier"] == "blocked" for g in ready),
            "stale_rejected": sum(
                g["challenge"]["stale_rejected"] for g in generations
            ),
        },
        "by_kind": {
            kind: preview.summarize([row for row in rows if row["kind"] == kind], ARMS)
            for kind in sorted({row["kind"] for row in rows})
        },
        "generations": generations,
        "rows": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--jiandu", type=Path, required=True, help="trusted local executable"
    )
    args = parser.parse_args()
    print(
        json.dumps(run(args.jiandu.resolve(strict=True)), indent=2, ensure_ascii=False)
    )
