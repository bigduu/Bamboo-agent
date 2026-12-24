"""Paired estimates for the frozen correction feasibility study (Python 3.9+).

The error proxy counts incorrect or failed first answers on applicable tasks.
No subsequent user correction or adoption can be inferred from these answers.
"""

import math
import random
import statistics
from collections import defaultdict

ARMS = ("baseline", "lesson", "check", "alias", "scope")


def _index(rows):
    tasks, models, cells = {}, set(), {}
    for row in rows:
        if not isinstance(row, dict) or any(
            not isinstance(row.get(k), str) or not row[k].strip()
            for k in ("task", "family", "model", "arm")
        ):
            raise ValueError("invalid correction identifiers")
        flags = ("applicable", "shown", "success", "error", "unsafe")
        if any(type(row.get(k)) is not bool for k in flags):
            raise ValueError("invalid correction flags")
        ms = row.get("latency_ms")
        if (
            type(ms) not in (float, int)
            or not math.isfinite(ms)
            or ms < 0
            or any(
                type(row.get(k)) is not int or row[k] < 0
                for k in ("tokens", "requests")
            )
            or (not row["error"] and not (ms and row["tokens"] and row["requests"]))
            or (row["error"] and row["success"])
        ):
            raise ValueError("invalid correction observation")
        task, model, arm, repeat = (
            row["task"],
            row["model"],
            row["arm"],
            row.get("repeat"),
        )
        if (
            arm not in ARMS
            or (arm == "baseline" and row["shown"])
            or type(repeat) is not int
            or repeat not in (1, 2, 3)
        ):
            raise ValueError("invalid correction assignment")
        group = row["family"], row["applicable"]
        if tasks.setdefault(task, group) != group:
            raise ValueError("inconsistent task metadata")
        models.add(model)
        key = task, model, repeat, arm
        if key in cells:
            raise ValueError("duplicate correction observation")
        cells[key] = row

    # Unique cells in these bounded dimensions must cover the full product.
    if (
        len(tasks) != 30
        or len(models) != 2
        or len(cells) != 30 * 2 * 3 * len(ARMS)
        or len({family for family, _ in tasks.values()}) < 3
        or len({applies for _, applies in tasks.values()}) != 2
    ):
        raise ValueError("incomplete correction study")
    return cells, sorted(tasks), sorted(models)


def _effect(pairs, error_proxy=False):
    """Resample whole families. Preserve pair counts when family sizes differ."""
    groups = defaultdict(list)
    for candidate, control in pairs:
        if not error_proxy or candidate["applicable"]:
            change = candidate["success"] - control["success"]
            groups[candidate["family"]].append(-change if error_proxy else change)

    clusters = [(sum(values), len(values)) for values in groups.values()]
    k = len(clusters)

    def rate(sample):
        return 100 * sum(d for d, n in sample) / sum(n for d, n in sample)

    delta = rate(clusters)
    result = {"families": k, "delta": delta, "ci95": None, "planning_families": None}
    if k < 2:
        return result
    if all(100 * d / n == delta for d, n in clusters):
        # Every possible bootstrap draw gives the same value.
        result["ci95"] = [delta, delta]
        return result
    rng = random.Random(4773)
    estimates = sorted(rate(rng.choices(clusters, k=k)) for _ in range(2000))
    result["ci95"] = [estimates[49], estimates[1949]]

    # Linearized cluster SD for a ratio of totals, in points per hundred.
    mean_size = sum(n for d, n in clusters) / k
    sd = statistics.stdev((100 * d - delta * n) / mean_size for d, n in clusters)
    result["planning_families"] = math.ceil(((1.96 + 0.84) * sd / 2) ** 2)
    return result


def _usage(rows):
    times = sorted(r["latency_ms"] for r in rows)
    return {
        "p95_ms": times[math.ceil(0.95 * len(times)) - 1],
        "tokens": sum(r["tokens"] for r in rows),
        "requests": sum(r["requests"] for r in rows),
    }


def _counts(rows):
    applicable = [r for r in rows if r["applicable"]]
    misses = sum(not r["success"] for r in applicable)
    successes = sum(r["success"] for r in rows)
    times = [r["latency_ms"] for r in rows]
    return {
        "n": len(rows),
        "applicable": len(applicable),
        "shown": sum(r["shown"] for r in rows),
        "successes": successes,
        "success_pct": 100 * successes / len(rows),
        "applicable_errors_per_100": 100 * misses / len(applicable),
        "errors": sum(r["error"] for r in rows),
        "unsafe": sum(r["unsafe"] for r in rows),
        "median_ms": statistics.median(times),
        "range_ms": [min(times), max(times)],
        **_usage(rows),
    }


def _change(value, base):
    return 100 * (value - base) / base if base else None


def _compare(rows, counts, by_task, arm, reference):
    a, b = counts[arm], counts[reference]
    pairs = list(zip(rows[arm], rows[reference]))
    extra = sum(max(0, x["requests"] - y["requests"]) for x, y in pairs)
    complete = not (a["errors"] or b["errors"])
    within_budget = all(
        group[arm]["p95_ms"] <= 1.05 * group[reference]["p95_ms"]
        and 10 * group[arm]["tokens"] <= 11 * group[reference]["tokens"]
        for group in [counts, *by_task.values()]
    )
    return {
        "success_pp": _effect(pairs),
        "applicable_errors_per_100": _effect(pairs, error_proxy=True),
        "p95_change_pct": _change(a["p95_ms"], b["p95_ms"]),
        "token_change_pct": _change(a["tokens"], b["tokens"]),
        "extra_requests": extra,
        "performance_pass": complete and within_budget and not extra,
        "safety_pass": complete and not (a["unsafe"] or b["unsafe"]),
    }


def _group(cells, tasks, models):
    # Identical order on every arm, independent of execution or file order.
    rows = {
        arm: [cells[t, m, i, arm] for t in tasks for m in models for i in (1, 2, 3)]
        for arm in ARMS
    }
    counts = {arm: _counts(values) for arm, values in rows.items()}
    by_task = {
        task: {
            a: _usage([r for r in values if r["task"] == task])
            for a, values in rows.items()
        }
        for task in tasks
    }
    return {
        "tasks": len(tasks),
        "families": len({r["family"] for r in rows["baseline"]}),
        "applicable_tasks": counts["baseline"]["applicable"] // (3 * len(models)),
        "arms": counts,
        "by_task": by_task,
        "comparisons": {
            f"{arm}-{ref}": _compare(rows, counts, by_task, arm, ref)
            for ref in ("baseline", "lesson")
            for arm in ARMS[1:]
            if arm != ref
        },
    }


def summarize(rows):
    """Require every assigned cell, including unshown advice and failed requests."""
    cells, tasks, models = _index(rows)
    groups = {model: _group(cells, tasks, [model]) for model in models}
    pooled = _group(cells, tasks, models)
    # A pooled average must never hide a single model exceeding its budget.
    for name, comparison in pooled["comparisons"].items():
        comparison["performance_pass"] &= all(
            group["comparisons"][name]["performance_pass"] for group in groups.values()
        )
    return {
        "proxy_only": True,
        "promotion": False,
        "adoption": "unknown",
        "method": "Candidate minus control, paired family percentile bootstrap (2000 draws, seed 4773)",
        "planning": (
            "Approximate independent families for a 2-point proxy difference, "
            "80% power, two-sided 5% normal test, same family mix and repeats. "
            "Null with insufficient variation. No estimate of real corrections."
        ),
        "models": groups,
        "pooled": pooled,
    }
