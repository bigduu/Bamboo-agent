"""Recompute the release CLI startup table offline from sanitized trial rows."""

import csv
from decimal import Decimal
from itertools import permutations
from pathlib import Path
from statistics import median

ARMS = ("default", "installed", "background")
SEEDS = range(11, 17)
JIANDU = "jiandu@0.10.2"
BOTH = JIANDU + " nova@0.3.9"


def require(value, context):
    if not value:
        raise ValueError(context)


def check(rows):
    require(len(rows) == 18, "expected six three-way blocks")
    orders = []
    runs = {arm: {} for arm in ARMS}
    for index, seed in enumerate(SEEDS):
        block = rows[3 * index : 3 * index + 3]
        orders.append(tuple(r["arm"] for r in block))
        for r in block:
            arm = r["arm"]
            tag = f"{seed} {arm}"
            require(int(r["seed"]) == seed and arm in runs, tag)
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
                and int(r["requests"]) > 0
                and int(r["tokens"]) > 0,
                f"{tag} receipts",
            )
            require(r["plugin_observation_error"] == "False", f"{tag} registry")
            if arm == "installed":
                require(Decimal(r["setup_s"]) > 0, f"{tag} setup")
                require(
                    r["plugins_before"]
                    == r["plugins_at_task"]
                    == r["plugins_after"]
                    == BOTH,
                    f"{tag} installed versions",
                )
            else:
                require(
                    not r["setup_s"] and not r["plugins_before"], f"{tag} fresh home"
                )
                require(
                    r["plugins_at_task"] == (JIANDU if arm == "default" else "")
                    and r["plugins_after"] in (JIANDU, BOTH),
                    f"{tag} first install",
                )
            require(
                r["correct"] == "True"
                and r["exit_code"] == "0"
                and r["timeout"] == "False"
                and r["members"] == "0",
                f"{tag} answer",
            )
            if arm == "default" and seed == 14:
                require(
                    r["passed"] == "False"
                    and r["evidence_failure"] == "outside_workspace"
                    and not r["root_inputs"],
                    f"{tag} read violation",
                )
            else:
                require(
                    r["passed"] == "True"
                    and r["root_inputs"] == "east.txt west.txt"
                    and not r["evidence_failure"],
                    f"{tag} strict pass",
                )
            runs[arm][seed] = r
    require(sum(int(r["matched_receipts"]) for r in rows) == 52, "receipt count")
    require(set(orders) == set(permutations(ARMS)), "unbalanced trial order")
    return runs


def summarize(runs):
    for arm, samples in runs.items():
        rows = list(samples.values())
        print(
            arm,
            "correct",
            sum(r["correct"] == "True" for r in rows),
            "strict",
            sum(r["passed"] == "True" for r in rows),
            "requests",
            sum(int(r["requests"]) for r in rows),
        )
        for metric in ("setup_s", "first_request_s", "task_request_s", "seconds"):
            values = [Decimal(r[metric]) for r in rows if r[metric]]
            if values:
                print(metric, median(values), "range", min(values), max(values))
        if arm == "installed":
            for metric in ("task_request_s", "seconds"):
                print(
                    metric,
                    "including setup",
                    median(Decimal(r["setup_s"]) + Decimal(r[metric]) for r in rows),
                )
    valid = [s for s in SEEDS if all(runs[a][s]["passed"] == "True" for a in ARMS)]
    for seeds in [list(SEEDS)] + ([valid] if valid and len(valid) < len(SEEDS) else []):
        print("paired savings vs fresh default on", seeds)
        for arm in ARMS[1:]:
            for metric in ("task_request_s", "seconds"):
                diffs = [
                    Decimal(runs["default"][s][metric]) - Decimal(runs[arm][s][metric])
                    for s in seeds
                ]
                print(arm, metric, median(diffs), "wins", sum(d > 0 for d in diffs))


if __name__ == "__main__":
    with Path(__file__).with_name("startup.csv").open(encoding="utf8") as stream:
        summarize(check(list(csv.DictReader(stream))))
