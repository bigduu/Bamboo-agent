"""Compare two preassigned sets of six-turn autonomous investigations offline."""

import json
import sys

ARMS = ("base", "candidate")
TURNS = range(1, 7)
FIELDS = {"arm", "seed", "turn", "kind", "status", "useful", "calls", "billed_calls", "usd_micro"}


def _index(seeds, rows):
    if (not isinstance(seeds, list) or not seeds or any(type(s) is not int for s in seeds)
            or len(set(seeds)) != len(seeds) or not isinstance(rows, list)):
        raise ValueError("expected distinct integer seeds and a list of observations")
    expected = {(a, s, t) for a in ARMS for s in seeds for t in TURNS}
    index = {}
    for row in rows:
        if not isinstance(row, dict) or row.keys() != FIELDS:
            raise ValueError("unexpected observation fields")
        key = row["arm"], row["seed"], row["turn"]
        if (row["kind"] != "open" or row["arm"] not in ARMS
                or type(row["seed"]) is not int or type(row["turn"]) is not int
                or key not in expected):
            raise ValueError("duplicate, unknown or non-autonomous observation")
        expected.remove(key)
        if (row["status"] not in ("ok", "failed", "missing")
                or type(row["useful"]) is not bool
                or (row["useful"] and row["status"] != "ok")):
            raise ValueError("invalid outcome or participation")
        if (any(type(row[k]) is not int or not 0 <= row[k] < 2**63
                for k in ("calls", "billed_calls", "usd_micro"))
                or row["billed_calls"] > row["calls"]
                or (not row["billed_calls"] and row["usd_micro"])
                or (row["status"] == "missing" and row["calls"])
                or (row["status"] == "ok" and not row["calls"])):
            raise ValueError("inconsistent metering")
        index[key] = row
    if expected:
        raise ValueError("include all assigned turns, including unstarted turns")
    return index


def _summary(index, arm, seeds):
    rows = []
    complete = []
    for seed in seeds:
        series = [index[arm, seed, t] for t in TURNS]
        if any(a["status"] == "missing" and b["status"] != "missing"
               for a, b in zip(series, series[1:])):
            raise ValueError("cannot resume after an unstarted turn")
        complete.append(all(r["status"] == "ok" for r in series))
        rows.extend(series)
    correct = [r["status"] == "ok" for r in rows]
    totals = {k: sum(r[k] for r in rows) for k in ("useful", "calls", "billed_calls", "usd_micro")}
    totals.update(
        ok=sum(correct), whole=sum(complete),
        missing=sum(r["status"] == "missing" for r in rows),
        unmetered=sum(r["calls"] == 0 and r["status"] == "failed" for r in rows),
    )
    totals["micro_per_success"] = (
        round(totals["usd_micro"] / totals["ok"], 3)
        if totals["ok"] and totals["billed_calls"] == totals["calls"] else None
    )
    return totals, correct, complete


def _paired(base, candidate):
    return dict(gains=sum(b > a for a, b in zip(base, candidate)),
                losses=sum(b < a for a, b in zip(base, candidate)))


def evaluate(seeds, rows):
    """Consume trusted, paired evaluator outcomes. A pass is descriptive only."""
    index = _index(seeds, rows)
    a, first, old = _summary(index, "base", seeds)
    b, second, new = _summary(index, "candidate", seeds)
    priced = all(r["calls"] == r["billed_calls"] for r in (a, b))
    checks = dict(
        all_started=all(not (r["missing"] or r["unmetered"]) for r in (a, b)),
        complete_billing=priced,
        turn_success=b["ok"] >= a["ok"],
        session_success=b["whole"] >= a["whole"],
        more_useful=b["useful"] > a["useful"],
        lower_spend=priced and b["usd_micro"] < a["usd_micro"],
        lower_unit_cost=(priced and a["ok"] > 0 and b["ok"] > 0
                         and b["usd_micro"] * a["ok"] < a["usd_micro"] * b["ok"]),
    )
    return dict(assigned_turns=len(first), assigned_sessions=len(old),
                base=a, candidate=b, turns=_paired(first, second), sessions=_paired(old, new),
                checks=checks, passed=all(checks.values()))


def main():
    try:
        experiment = json.load(sys.stdin)
        if not isinstance(experiment, dict) or experiment.keys() != {"seeds", "rows"}:
            raise ValueError("expected seeds and rows")
        result = evaluate(experiment["seeds"], experiment["rows"])
    except ValueError as exc:
        print(exc, file=sys.stderr)
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
