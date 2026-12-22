"""Test competing assumptions or measure repeatable, authorized workloads.

In an ordinary headless exec_command with Python 3.8+, use this pattern:

    import os, runpy, json
    helpers = runpy.run_path(os.environ["BAMBOO_COMPARE_PY"])
    # Emit a tagged integer or boolean for a consumer of this format.
    helpers["emit_observation"]("count", measure_count)
    check = helpers["check_assumption"]
    print(check("metric", {"metric": 1000, "binary": 1024}, probe, source="measured bytes"))
    compare = helpers["compare"]
    report = compare({"a": run_a, "b": run_b}, lambda result: result == expected)
    print(json.dumps(report))

Use an independent observation for probe. Never derive it from the candidate.
Each workload takes no arguments. Materialize all output before returning.
Use fixed inputs, fresh state per call and an independently established check.
Bound each workload separately, because budget_s only stops *between* calls.
This measures elapsed time for this workload, not general performance.
"""

import math
import statistics
import time


def emit_observation(name, observe):
    """Run a zero-argument measurement once and emit one host-readable line.

    For exec_command.assumption predict the complete line, including the
    BAMBOO_OBSERVATION prefix and field name. Additional output makes that
    check inconclusive. A tag alone establishes no independent evidence.
    """
    if (type(name) is not str or len(name) > 64 or not name.isascii()
            or not name.isidentifier() or "BAMBOO_OBSERVATION" in name
            or "BAMBOO_ACCEPTANCE" in name or not callable(observe)):
        raise ValueError("provide a short field name and a zero-argument measurement")
    value = observe()
    if type(value) is not bool and not (type(value) is int and -(1 << 63) <= value < (1 << 63)):
        raise ValueError("measure a signed 64-bit integer or boolean")
    print("BAMBOO_OBSERVATION " + name + "=" + str(value).lower())


def _text(value, limit):
    return type(value) is str and len(value) <= limit and bool(value.strip())


def _scalar(value):
    # Use plain immutable values so the observation cannot change a prediction
    # in place or supply custom equality. Keep printed evidence small.
    return (type(value) is bool
            or (type(value) is int and value.bit_length() <= 512)
            or (type(value) is float and math.isfinite(value))
            or _text(value, 128))


def check_assumption(claim, predictions, observe, *, source):
    """Test a named interpretation on one independent, discriminating observation.

    Declare a scalar prediction for each interpretation. The caller supplies
    the evidence and must check its independence and relevance to the task.
    Support only distinguishes the supplied alternatives on this observation.
    """
    if type(predictions) is not dict or not 2 <= len(predictions) <= 8:
        raise ValueError("provide 2 to 8 named predictions")
    if not _text(claim, 64) or claim not in predictions:
        raise ValueError("claim must name one of the predictions")
    if not _text(source, 160) or not callable(observe):
        raise ValueError("provide a short source label and a zero-argument observation")
    expected = predictions.copy()
    kind = type(expected[claim])
    for label, value in expected.items():
        if not _text(label, 64) or type(value) is not kind or not _scalar(value):
            raise ValueError("use short labels and finite, same-type scalar predictions")
    report = {"claim": claim, "source": source, "predictions": expected,
              "observed": None, "matches": [], "status": "incomplete"}
    try:
        observed = observe()
    except Exception:
        report["reason"] = "observation_failed"
        return report
    if type(observed) is not kind or not _scalar(observed):
        report["reason"] = "invalid_observation"
        return report

    matches = [label for label, value in expected.items() if value == observed]
    if claim not in matches:
        status = "contradicted"
    elif len(matches) > 1:
        status = "ambiguous"
    else:
        status = "supported"
    report.update(observed=observed, matches=matches, status=status)
    return report


def _evidence_status(rule, proof):
    if proof is None:
        return "missing"
    if (type(proof) is not dict or not _text(proof.get("claim"), 64)
            or proof["claim"] != rule or not _text(proof.get("status"), 16)
            or type(proof.get("matches")) is not list
            or not all(_text(label, 64) for label in proof["matches"])):
        return "invalid"
    fields = {"claim", "source", "predictions", "observed", "matches", "status"}
    if proof["status"] == "incomplete":
        fields.add("reason")
    if proof.keys() != fields:
        return "invalid"
    # Recompute the conclusion from the recorded observation. A bare status,
    # a mismatched claim or a non-discriminating observation cannot close a gap.
    try:
        result = check_assumption(rule, proof["predictions"], lambda: proof["observed"],
                                  source=proof["source"])
    except ValueError:
        return "invalid"
    if (result["status"] != proof.get("status")
            or result["matches"] != proof.get("matches")):
        return "invalid"
    return result["status"]


def _valid_id(key):
    return type(key) is int or (type(key) is str and bool(key.strip()))


def _validate_population(rows):
    if type(rows) is not dict:
        raise ValueError("provide ID-to-value dictionaries")
    for key, value in rows.items():
        if not _valid_id(key):
            raise ValueError("use integer or nonblank string IDs")
        if value is not None and type(value) is not str and not _scalar(value):
            raise ValueError("use finite scalar values or stable fingerprints")


def _same_value(left, right):
    return type(left) is type(right) and left == right


def _differences(reference, actual):
    missing = reference.keys() - actual.keys()
    added = actual.keys() - reference.keys()
    changed = {k for k in reference.keys() & actual.keys()
               if not _same_value(reference[k], actual[k])}
    return missing, added, changed


def compare_revision(reference, current, proposed, *, source, proxy=False):
    """Prefer a revision only when every edit corrects an independently checked ID.

    Supply separate ID-to-scalar snapshots for the same inputs. The caller
    establishes independence and marks incomplete or substitute checks as
    proxy=True. This read-only recommendation never certifies the whole task.
    """
    for rows in (reference, current, proposed):
        _validate_population(rows)
    if not _text(source, 160) or type(proxy) is not bool:
        raise ValueError("provide a short source label and boolean proxy flag")

    def counts(missing, outside, conflicts):
        return {"correct": len(reference) - len(missing) - len(conflicts),
                "missing": len(missing), "conflicts": len(conflicts), "outside": len(outside)}

    old_missing, old_extra, old_wrong = _differences(reference, current)
    new_missing, new_extra, new_wrong = _differences(reference, proposed)
    old_gaps = old_missing | old_wrong
    new_gaps = new_missing | new_wrong
    # Net scores can hide a regression. Even a change from one unsupported
    # answer to another on the same ID needs evidence before replacement.
    gained = len(old_gaps - new_gaps)
    lost = len(new_gaps - old_gaps)
    introduced = len(new_wrong - old_wrong)
    dropped = len(new_missing - old_missing)
    unresolved_edits = sum(not _same_value(current[k], proposed[k])
                           for k in old_wrong & new_wrong)
    if proxy or not reference or reference is current or reference is proposed:
        reason = "insufficient_reference"
    elif old_extra or new_extra:
        reason = "outside_reference"
    elif lost or introduced or dropped or unresolved_edits:
        reason = "unproven_changes"
    elif not gained:
        reason = "no_improvement"
    else:
        reason = "strict_improvement"
    return {"status": "prefer_proposed" if reason == "strict_improvement" else "keep",
            "reason": reason, "source": source, "proxy": proxy, "population": len(reference),
            "current": counts(old_missing, old_extra, old_wrong),
            "proposed": counts(new_missing, new_extra, new_wrong),
            "gained_correct": gained, "lost_correct": lost, "new_conflicts": introduced,
            "new_missing": dropped, "changed_conflicts": unresolved_edits}


def audit_assumptions(reference, actual, rules, *, source, evidence=None, proxy=False):
    """Discover omissions, changes and additions on a fixed independent population.

    Pass two ID-to-value dicts, rule name to affected IDs, and optional evidence
    mapping each rule to its check_assumption receipt. Use proxy=True for a
    substitute population. Accounting for effects does not prove acceptance.
    """
    _validate_population(reference)
    _validate_population(actual)
    if not _text(source, 160) or type(proxy) is not bool:
        raise ValueError("provide a short source label and boolean proxy flag")
    if type(rules) is not dict or len(rules) > 32:
        raise ValueError("provide up to 32 named rules")
    if evidence is None:
        evidence = {}
    if type(evidence) is not dict or not evidence.keys() <= rules.keys():
        raise ValueError("key the evidence by rule name")

    # Always derive these groups before attributing any differences. Even an
    # incomplete rule list cannot shrink the denominator or erase a loss.
    missing, added, changed = _differences(reference, actual)
    effects = missing | added | changed
    claimed, overlap = set(), set()
    rows = []
    for name, ids in rules.items():
        if (not _text(name, 64) or type(ids) not in (list, tuple, set, frozenset)
                or not all(_valid_id(k) for k in ids)):
            raise ValueError("map short rule names to collections of affected IDs")
        group = set(ids)
        outside = sum(k not in reference and k not in actual for k in group)
        affected = group & effects
        overlap.update(claimed & affected)
        claimed.update(affected)
        rows.append({"rule": name, "outside": outside,
                     "affected": len(affected), "missing": len(group & missing),
                     "changed": len(group & changed), "added": len(group & added),
                     "evidence": _evidence_status(name, evidence.get(name))})

    for row in rows:
        row["overlap"] = len(overlap.intersection(rules[row["rule"]]))
        row["review"] = (row["evidence"] != "supported" or row["outside"] > 0
                         or row["affected"] == 0)
    rows.sort(key=lambda row: (not row["review"], -row["affected"], row["rule"]))
    unexplained = len(effects - claimed)
    review = (proxy or not reference or not rows or unexplained > 0
              or any(row["review"] for row in rows))
    return {"status": "review" if review else "accounted", "source": source,
            "proxy": proxy, "population": len(reference), "missing": len(missing),
            "changed": len(changed), "added": len(added), "unexplained": unexplained,
            "overlap": len(overlap), "rules": rows}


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
