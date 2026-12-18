"""Measure repeatable, authorized workloads under a caller-supplied correctness check.

In an ordinary headless exec_command with Python 3.8+, use this pattern:

    import os, runpy, json
    compare = runpy.run_path(os.environ["BAMBOO_COMPARE_PY"])["compare"]
    report = compare({"a": run_a, "b": run_b}, lambda result: result == expected)
    print(json.dumps(report))

Each callable takes no arguments. Materialize all output before returning.
Use fixed inputs, fresh state per call and an independently established check.
Bound each workload separately, because budget_s only stops *between* calls.
This measures elapsed time for this workload, not general performance.
"""

import math
import statistics
import time


def compare(candidates, valid, *, rounds=3, budget_s=None):
    """Warm each variant once, then interleave timed calls and check every result."""
    if not isinstance(candidates, dict) or not 2 <= len(candidates) <= 8:
        raise ValueError("provide 2 to 8 named candidates")
    for name, run in candidates.items():
        if not isinstance(name, str) or not name.strip() or len(name) > 64 or not callable(run):
            raise ValueError("use short, nonempty string names and zero-argument callables")
    if not callable(valid):
        raise ValueError("provide a correctness check that returns True or False")
    if type(rounds) is not int or rounds not in (3, 5, 7, 9):
        raise ValueError("use 3, 5, 7 or 9 timed rounds")
    deadline = None
    if budget_s is not None:
        if type(budget_s) not in (float, int) or not math.isfinite(budget_s) or budget_s <= 0:
            raise ValueError("budget_s must be finite and positive")
        deadline = time.monotonic() + budget_s

    workload = list(candidates.items())
    rows = {name: {"status": "incomplete", "samples_ns": []} for name, _ in workload}
    report = {"status": "incomplete", "rounds": rounds, "winner": None, "candidates": rows}
    for turn in range(rounds + 1):
        # Rotate the leading position so one variant does not always run first.
        offset = turn % len(workload)
        for name, run in workload[offset:] + workload[:offset]:
            row = rows[name]
            if row["status"] != "incomplete":
                continue
            if deadline is not None and time.monotonic() >= deadline:
                report["reason"] = "budget_exhausted"
                return report
            try:
                start = time.perf_counter_ns()
                result = run()
                elapsed = time.perf_counter_ns() - start
                correct = valid(result)
                del result
                if type(correct) is not bool:
                    raise TypeError("correctness check must return a boolean")
            except Exception as exc:
                row.update(status="error", error=type(exc).__name__)
                continue
            if not correct:
                row["status"] = "incorrect"
            elif turn:
                row["samples_ns"].append(elapsed)
                if turn == rounds:
                    row.update(status="valid", median_ns=statistics.median(row["samples_ns"]))

    if any(row["status"] == "error" for row in rows.values()):
        report["reason"] = "candidate_or_check_error"
        return report
    ranked = sorted((r["median_ns"], n) for n, r in rows.items() if r["status"] == "valid")
    if len(ranked) < 2:
        report["status"] = "insufficient_valid_candidates"
    elif ranked[0][0] == ranked[1][0]:
        report["status"] = "tie"
    else:
        report.update(status="complete", winner=ranked[0][1])
    return report


if __name__ == "__main__":
    print(__doc__)
