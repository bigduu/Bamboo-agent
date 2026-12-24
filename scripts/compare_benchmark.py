"""Compare verifier results and normal exits on matched benchmark tasks."""

import argparse
import csv
import json
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Optional


FIELDS = ("outcome", "reward", "normal_exit", "agent_exception", "agent_seconds")
REWARDS = {"pass": "1", "fail": "0", "infra": ""}


@dataclass(frozen=True, order=True)
class Trial:
    task: str
    repeat: Optional[str]


def identifiers(trials):
    return [
        t.task if t.repeat is None else {"task": t.task, "repeat": t.repeat}
        for t in sorted(trials)
    ]


def population(trials):
    if next(iter(trials)).repeat is None:
        return {"tasks": len(trials)}
    return {"tasks": len({t.task for t in trials}), "trials": len(trials)}


@dataclass(frozen=True)
class Measurement:
    outcome: str
    normal: bool
    timeout: bool
    retried: Optional[bool]

    @property
    def graded(self):
        return self.outcome in ("pass", "fail")

    @property
    def passed(self):
        return self.outcome == "pass"

    @property
    def normal_pass(self):
        return self.passed and self.normal


def boolean(value, field):
    if value not in ("true", "false"):
        raise ValueError(f"expected true or false for {field}")
    return value == "true"


def measurement(row, prefix):
    outcome, reward, normal, exception, seconds = (row[f"{prefix}_{key}"] for key in FIELDS)
    if outcome not in REWARDS or reward != REWARDS[outcome]:
        raise ValueError(f"inconsistent {prefix} outcome and reward")
    normal = boolean(normal, f"{prefix}_normal_exit")
    if any(ch.isspace() for ch in exception):
        raise ValueError(f"invalid {prefix} exception name")
    # An infrastructure error may be recorded after a successful agent exit.
    if outcome != "infra" and normal and exception:
        raise ValueError(f"{prefix} normal exit with an agent exception")
    if seconds or outcome != "infra":
        duration = float(seconds)
        if not math.isfinite(duration) or duration < 0:
            raise ValueError(f"invalid {prefix} duration")
    key = f"{prefix}_infrastructure_retry"
    retried = boolean(row[key], key) if key in row else None
    key = f"{prefix}_reward_valid"
    if key in row:
        valid = boolean(row[key], key)
        if outcome == "infra" and valid:
            raise ValueError(f"{prefix} infrastructure exclusion cannot have a valid reward")
        if not valid and outcome != "infra":
            outcome = "invalid"
    return Measurement(outcome, normal, exception == "AgentTimeoutError", retried)


def load(stream, baseline, candidate):
    if not baseline.strip() or not candidate.strip() or baseline == candidate:
        raise ValueError("expected distinct, nonempty run prefixes")
    reader = csv.reader(stream, strict=True)
    header = next(reader, [])
    if len(set(header)) != len(header) or any(not key.strip() for key in header):
        raise ValueError("duplicate or blank column name")
    required = {"task"} | {f"{p}_{key}" for p in (baseline, candidate) for key in FIELDS}
    if not required.issubset(header):
        raise ValueError(f"missing columns: {sorted(required.difference(header))}")
    tasks = {}
    for values in reader:
        if len(values) != len(header):
            raise ValueError(f"line {reader.line_num}: wrong column count")
        row = dict(zip(header, values))
        task = Trial(row["task"].strip(), row["repeat"].strip() if "repeat" in row else None)
        if not task.task or task.repeat == "" or task in tasks:
            raise ValueError(f"line {reader.line_num}: missing or duplicate task/repeat")
        try:
            tasks[task] = measurement(row, baseline), measurement(row, candidate)
        except ValueError as exc:
            raise ValueError(f"line {reader.line_num}: {exc}") from exc
    if not tasks:
        raise ValueError("no task measurements")
    return tasks


def summarize(runs):
    graded = [m for m in runs.values() if m.graded]
    passes = sum(m.passed for m in graded)
    normal_passes = sum(m.normal_pass for m in graded)
    retries = None
    if any(m.retried is not None for m in runs.values()):
        retries = identifiers(task for task, m in runs.items() if m.retried)
    return {
        "graded": len(graded),
        "infra_tasks": identifiers(task for task, m in runs.items() if m.outcome == "infra"),
        "invalid_reward_tasks": identifiers(task for task, m in runs.items() if m.outcome == "invalid"),
        "retried_tasks": retries,
        "passes": passes,
        "pass_rate": passes / len(graded) if graded else None,
        "normal_passes": normal_passes,
        "normal_pass_rate": normal_passes / len(graded) if graded else None,
        "normal_exits": sum(m.normal for m in graded),
        "timeouts": sum(m.timeout for m in graded),
        "passing_timeouts": sum(m.timeout and m.passed for m in graded),
        "other_abnormal_passes": sum(m.passed and not m.normal and not m.timeout for m in graded),
        "other_abnormal_exits": sum(not m.normal and not m.timeout for m in graded),
    }


def cohorts(tasks):
    return {
        "baseline": summarize({task: a for task, (a, _) in tasks.items()}),
        "candidate": summarize({task: b for task, (_, b) in tasks.items()}),
    }


def changes(pairs, metric):
    gains, losses = [], []
    for task, (a, b) in pairs.items():
        if metric(a) != metric(b):
            (gains if metric(b) else losses).append(task)
    return {
        "delta": len(gains) - len(losses),
        "gains": identifiers(gains),
        "losses": identifiers(losses),
    }


def compare(tasks, baseline, candidate):
    pairs = {
        task: (a, b) for task, (a, b) in tasks.items()
        if a.graded and b.graded
    }
    paired = None
    if pairs:
        paired = {
            **population(pairs),
            **cohorts(pairs),
            "passes": changes(pairs, lambda m: m.passed),
            "normal_passes": changes(pairs, lambda m: m.normal_pass),
            "normal_pass_to_passing_timeout": identifiers(
                task for task, (a, b) in pairs.items() if a.normal_pass and b.passed and b.timeout
            ),
        }
    counts = population(tasks)
    return {
        "schema_version": 2 if "trials" in counts else 1,
        "prefixes": {"baseline": baseline, "candidate": candidate},
        **counts,
        "full": cohorts(tasks),
        "paired": paired,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path, help="CSV with one row per task or task/repeat")
    parser.add_argument("--baseline", default="bash", help="baseline column prefix (default: bash)")
    parser.add_argument("--candidate", default="dev", help="candidate column prefix (default: dev)")
    args = parser.parse_args()
    try:
        with args.results.open(encoding="utf-8-sig", newline="") as stream:
            tasks = load(stream, args.baseline, args.candidate)
    except (OSError, csv.Error, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(compare(tasks, args.baseline, args.candidate), indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
