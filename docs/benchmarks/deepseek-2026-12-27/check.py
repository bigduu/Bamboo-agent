"""Recompute the paired startup and CLI exit times from the published rows."""

import csv
from decimal import Decimal
from pathlib import Path
from statistics import median


def check(ok, detail):
    if not ok:
        raise ValueError(detail)


def pairs_from(path):
    with path.open(encoding="utf-8") as stream:
        rows = list(csv.DictReader(stream))
    check(len(rows) == 24, "expected 24 launches")
    pairs = []
    for i in range(12):
        block = rows[2 * i : 2 * i + 2]
        pair = block[::-1] if i % 2 else block
        for arm, row in zip(("previous", "default"), pair):
            label = (i + 11, arm)
            check((int(row["seed"]), row["arm"]) == label, label)
            check(row["plugin_observation_error"] == "False", label)
            check(not row["setup_s"] and not row["plugins_before"], label)
            check(not row["evidence_failure"] and row["members"] == "0", label)
            check(row["requests"] == row["reported"] == row["matched_receipts"], label)
            check(row["effort_match"] == row["model_match"] == "True", label)
            check(row["timeout"] == "False" and row["exit_code"] == "0", label)
            check(0 < float(row["task_request_s"]) <= float(row["seconds"]), label)
            if row["passed"] == "True":
                check(row["correct"] == "True", label)
                check(
                    set(row["root_inputs"].split()) == {"east.txt", "west.txt"}, label
                )
            if arm == "default":
                check(not row["plugins_at_task"] and not row["plugins_after"], label)
        pairs.append(pair)
    return pairs


def report(pairs):
    for rows in zip(*pairs):
        print(
            rows[0]["arm"],
            "correct",
            sum(r["correct"] == "True" for r in rows),
            "passed",
            sum(r["passed"] == "True" for r in rows),
            "receipts",
            sum(int(r["matched_receipts"]) for r in rows),
        )
    for key in ("task_request_s", "seconds"):
        old, new = zip(*((Decimal(a[key]), Decimal(b[key])) for a, b in pairs))
        diff = [a - b for a, b in zip(old, new)]
        print(
            key,
            "medians",
            median(old),
            median(new),
            "reduction (%)",
            round(100 * (1 - median(new) / median(old)), 2),
            "median paired saving",
            median(diff),
            "wins",
            sum(d > 0 for d in diff),
            "median saving by order",
            median(diff[::2]),
            median(diff[1::2]),
        )


if __name__ == "__main__":
    report(pairs_from(Path(__file__).with_name("comparison.csv")))
