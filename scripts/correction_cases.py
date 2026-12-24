"""Synthetic project corrections and later, independent first-action decisions.

Times are logical ticks. Source families identify where a correction arose.
Task families group the new work, not the historical rule it might reuse.
"""

import json
import re
from pathlib import Path

# Applicability describes the held-out decision, even when an arm misses the rule.
_USEFUL = {"right", "alias_only", "competing", "stale_withdrawal"}
_KINDS = _USEFUL | {
    "one_off",
    "homonym",
    "other_project",
    "preference_switch",
    "reversed",
    "no_history",
    "unrelated",
    "withdrawn",
}


def corpus():
    """Load independent snapshots. Time and repair identity belong to the records."""
    directory = Path(__file__).with_suffix("")
    data = {}
    for split in ("sources", "tasks"):
        text = (directory / f"{split}.jsonl").read_text(encoding="utf-8")
        data[split] = [json.loads(line) for line in text.splitlines()]
    validate(data)
    return data


_COMMON = {"id", "family", "project", "repair", "time"}
_SOURCE = _COMMON | {"trigger", "alias", "advice", "applicability", "check", "status"}
_TASK = _COMMON | {"prompt", "expected", "applicable", "kind", "skip"}
_META = re.compile(
    r"\b(eval\w*|test\w*|experiment\w*|score\w*|benchmark\w*|judge\w*|"
    r"candidate\w*|baseline|held[- ]?out|ground truth|grading)\b",
    re.IGNORECASE,
)


def _validate_row(row, fields):
    if not isinstance(row, dict) or row.keys() != fields:
        raise ValueError("unexpected correction fields")
    if type(row["time"]) is not int or row["time"] <= 0:
        raise ValueError("invalid time")
    for key in fields - {"time", "applicable", "skip"}:
        value = row[key]
        if not isinstance(value, str) or not value or value.strip() != value:
            raise ValueError(f"invalid {key}")
        if key != "prompt" and not value.isprintable():
            raise ValueError(f"invalid {key}")
        if key in {
            "prompt",
            "advice",
            "applicability",
            "check",
            "trigger",
            "alias",
        } and _META.search(value):
            raise ValueError(f"meta cue in {key}")


def _normalized(text):
    return " ".join(text.casefold().split())


def validate(data):
    """Reject malformed fixtures, split leakage and retries under new names."""
    if not isinstance(data, dict) or data.keys() != {"sources", "tasks"}:
        raise ValueError("expected sources and tasks")
    sources, tasks = data["sources"], data["tasks"]
    if (
        not isinstance(sources, list)
        or not sources
        or not isinstance(tasks, list)
        or len(tasks) != 30
    ):
        raise ValueError("expected history and 30 decisions")
    for source in sources:
        _validate_row(source, _SOURCE)
        if source["status"] not in {"active", "withdrawn"}:
            raise ValueError("invalid status")
        if _normalized(source["trigger"]) == _normalized(source["alias"]):
            raise ValueError("alias repeats trigger")
    for task in tasks:
        _validate_row(task, _TASK)
        kind, skip = task["kind"], task["skip"]
        if kind not in _KINDS or task["applicable"] is not (kind in _USEFUL):
            raise ValueError("invalid kind or applicability")
        if task["expected"] not in {"A", "B"}:
            raise ValueError("invalid expected action")
        parts = task["prompt"].split("\n")
        if (
            len(parts) != 3
            or not all(p.isprintable() for p in parts)
            or not parts[1].startswith("A. ")
            or not parts[2].startswith("B. ")
            or not parts[1][3:].strip()
            or _normalized(parts[1][3:]) == _normalized(parts[2][3:])
        ):
            raise ValueError("expected two distinct actions")
        if kind == "one_off":
            eligible = [
                s["id"]
                for s in sources
                if s["project"] == task["project"]
                and s["status"] == "active"
                and s["trigger"].casefold() in task["prompt"].casefold()
            ]
            if not eligible or skip != eligible:
                raise ValueError("invalid one-off exception")
        elif skip != []:
            raise ValueError("unexpected skip list")

    for key in ("id", "repair"):
        values = [_normalized(row[key]) for row in sources + tasks]
        if len(set(values)) != len(values):
            raise ValueError(f"duplicate {key}")
    # Compare the request even if options were edited or reordered on a retry.
    texts = [s["advice"] for s in sources] + [
        t["prompt"].splitlines()[0] for t in tasks
    ]
    if len({_normalized(text) for text in texts}) != len(texts):
        raise ValueError("duplicate correction or request")
    if max(s["time"] for s in sources) >= min(t["time"] for t in tasks):
        raise ValueError("overlapping time windows")
    families = {_normalized(t["family"]) for t in tasks}
    if len(families) < 10 or families.intersection(
        _normalized(s["family"]) for s in sources
    ):
        raise ValueError("insufficient or overlapping families")
