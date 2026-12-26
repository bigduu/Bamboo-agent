"""Check the fresh-default comparison. No live model calls."""

import csv
from collections import Counter
from decimal import Decimal
from math import comb
from pathlib import Path
from statistics import median

JIANDU = "jiandu@0.10.2"
BOTH = JIANDU + " nova@0.3.9"


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def read_pairs():
    with Path(__file__).with_name("comparison.csv").open(encoding="utf8") as f:
        rows = list(csv.DictReader(f))
    require(len(rows) == 24, "12 pairs required")
    pairs = []
    for i in range(12):
        block = rows[2 * i : 2 * i + 2]
        before, after = block[::-1] if i % 2 else block
        seed = 11 + i
        for arm, r in [("previous", before), ("default", after)]:
            tag = f"{seed} {arm}"
            require(r["arm"] == arm and int(r["seed"]) == seed, tag)
            require(
                not r["setup_s"]
                and not r["plugins_before"]
                and r["plugin_observation_error"] == "False",
                f"{tag} profile",
            )
            require(
                r["members"] == "0"
                and not r["evidence_failure"]
                and r["plugins_after"] in ("", JIANDU, BOTH)
                and r["plugins_at_task"] in ("", JIANDU, BOTH)
                and set(r["plugins_at_task"].split())
                <= set(r["plugins_after"].split()),
                f"{tag} evidence",
            )
            timed_out = seed in (12, 18)
            no_task = seed == 18 or (seed == 12 and arm == "previous")
            require(r["timeout"] == str(timed_out), f"{tag} recorded outcome")
            require(bool(r["task_request_s"]) != no_task, f"{tag} observed task")
            require(
                r["plugins_at_task"]
                == (
                    ""
                    if no_task
                    else BOTH
                    if seed == 11 and arm == "default"
                    else JIANDU
                ),
                f"{tag} task registration",
            )
            if no_task:
                require(
                    r["exit_code"] == "124"
                    and r["timeout"] == "True"
                    and r["passed"]
                    == r["correct"]
                    == r["model_match"]
                    == r["effort_match"]
                    == "False"
                    and r["requests"] == r["reported"] == r["matched_receipts"] == "0"
                    and not any(
                        r[k]
                        for k in (
                            "tokens",
                            "first_request_s",
                            "plugins_at_task",
                            "root_inputs",
                        )
                    )
                    and Decimal(r["seconds"]) >= 205,
                    f"{tag} timeout before task",
                )
                continue
            require(
                0
                < Decimal(r["first_request_s"])
                <= Decimal(r["task_request_s"])
                <= Decimal(r["seconds"]),
                f"{tag} timing",
            )
            require(
                r["model_match"] == r["effort_match"] == "True"
                and r["requests"] == r["reported"] == r["matched_receipts"]
                and 0 < int(r["requests"]) <= 22
                and int(r["tokens"]) > 0,
                f"{tag} receipts",
            )
            require(r["root_inputs"] == "east.txt west.txt", f"{tag} files")
            if r["timeout"] == "True":
                require(
                    r["passed"] == r["correct"] == "False"
                    and r["exit_code"] == "124"
                    and Decimal(r["seconds"]) >= 205,
                    f"{tag} timeout after task",
                )
            else:
                require(
                    r["passed"] == r["correct"] == "True"
                    and r["exit_code"] == "0"
                    and r["timeout"] == "False",
                    f"{tag} completion",
                )
        pairs.append((before, after))
    return pairs


def compare(pairs, metric):
    pairs = [(a, b) for a, b in pairs if a[metric] and b[metric]]
    if not pairs:
        print(metric, "no comparable pairs")
        return
    diffs = [Decimal(a[metric]) - Decimal(b[metric]) for a, b in pairs]
    wins = sum(d > 0 for d in diffs)
    losses = sum(d < 0 for d in diffs)
    n = wins + losses
    p = min(1, 2 * sum(comb(n, k) for k in range(min(wins, losses) + 1)) / (2**n))
    print(
        metric,
        "median paired savings",
        median(diffs),
        "wins",
        wins,
        "of",
        len(pairs),
        "ties",
        len(diffs) - n,
        "two-sided sign p",
        round(p, 4),
    )


def summarize(pairs):
    complete = [p for p in pairs if all(r["task_request_s"] for r in p)]
    for rows in zip(*pairs):
        print(
            rows[0]["arm"],
            "timeouts",
            [int(r["seed"]) for r in rows if r["timeout"] == "True"],
            "exact",
            sum(r["correct"] == "True" for r in rows),
            "strict",
            sum(r["passed"] == "True" for r in rows),
            "requests",
            sum(int(r["requests"]) for r in rows),
            "tokens",
            sum(int(r["tokens"] or "0") for r in rows),
        )
        for metric in ("first_request_s", "task_request_s", "seconds"):
            times = [Decimal(r[metric]) for r in rows if r[metric]]
            print(metric, median(times), "range", min(times), max(times))
        for col in ("plugins_at_task", "plugins_after"):
            print(col, dict(Counter(r[col] for r in rows)))
    print("both requests observed", len(complete))
    for rows in zip(*complete):
        print(
            rows[0]["arm"],
            "comparable first request median",
            median(Decimal(r["first_request_s"]) for r in rows),
            "comparable task range",
            min(Decimal(r["task_request_s"]) for r in rows),
            max(Decimal(r["task_request_s"]) for r in rows),
            "comparable task median",
            median(Decimal(r["task_request_s"]) for r in rows),
        )
    compare(pairs, "task_request_s")
    finished = [
        pair
        for pair in pairs
        if all(r["exit_code"] == "0" and r["timeout"] == "False" for r in pair)
    ]
    for rows in zip(*finished):
        print(
            rows[0]["arm"],
            "comparable exit median",
            median(Decimal(r["seconds"]) for r in rows),
        )
    compare(finished, "seconds")
    for label, part in [
        ("before host checks", pairs[:2]),
        ("host checks", pairs[2:7]),
        ("bounded host checks", pairs[7:]),
    ]:
        print(label)
        compare(part, "task_request_s")
    valid = [pair for pair in pairs if all(r["passed"] == "True" for r in pair)]
    print("joint strict pairs", len(valid))
    compare(valid, "task_request_s")
    for arms, subset in (
        ("previous first", pairs[::2]),
        ("candidate first", pairs[1::2]),
    ):
        print(arms)
        compare(subset, "task_request_s")


if __name__ == "__main__":
    summarize(read_pairs())
