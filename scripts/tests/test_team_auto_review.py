"""Offline checks for the automatic review schedule, blind prompts and matched costs."""

import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from team_auto_review import pairs
from team_benchmark import fixture, natural_team_prompt
from team_recovery_benchmark import CASES, auto_schedule
from team_recovery_probe import Probe
from team_recovery_score import auto_outcomes, compare, read
sys.path.pop(0)


def record(seed, case, tokens=15, first="exact", valid=True):
    kind = CASES[case]
    fields = {"sum": ["east", "west"], "join": ["items", "rates"], "reuse": ["base", "audit", "delta"]}
    reports = {name + ".txt": dict(first=first, final="exact") for name in fields[kind]}
    data = dict(verified=valid, exposed=True, review_seen=kind == "reuse", guard_errors=0)
    row = dict(correct=True, exit_code=0, root_read=False, timeout=False, cap=False,
               last_reply_matches_cli=True, tokens=tokens, known_tokens=tokens or 0, routes=["model"],
               effort_match=True, model_match=True, seconds=7, first_request_s=1, requests=1,
               calls=[dict(status=200, route="root", counts=[tokens-1, 1, tokens] if tokens else None)],
               recovery=data, member_evidence=reports)
    return dict(seed=seed, case=case, kind=kind, target="file", row=row,
                injected=not case.startswith("clean_"), prompt_sha256=kind)


class AutoReviewTests(unittest.TestCase):
    def test_unmarked_tasks_and_counterbalanced_schedule(self):
        seeds = [41, 42, 43, 44, 45, 46]
        design = list(pairs(seeds))
        self.assertEqual(len(design), 48)
        self.assertEqual(len(set(design)), 48)
        for i, key in enumerate(auto_schedule(seeds)):
            left, right = design[2*i:2*i+2]
            self.assertEqual(left[1:], key)
            self.assertEqual(right[1:], key)
            self.assertNotEqual(left[0], right[0])
            self.assertEqual(left[0], "before" if key[0] % 2 else "after")
            kind = CASES[key[1]]
            _, text, _ = fixture(kind, key[0])
            request = natural_team_prompt(text, kind, key[0])
            self.assertNotIn("Bamboo-Team-Review", request)
            self.assertNotIn("[owner]", request)
            self.assertNotIn("[review]", request)
            self.assertIn(text, request)
            if kind == "join":
                self.assertIn("不要独立审核", request)

    def test_timed_transfer_faults_share_a_clean_control_and_do_not_pool_with_dispatch(self):
        pairs_to_run = list(pairs([101, 102], transfers=True))
        self.assertEqual(len(pairs_to_run), 16)
        self.assertEqual({p[2] for p in pairs_to_run}, {"clean_sum", "budget", "truncate", "drop"})
        with tempfile.TemporaryDirectory() as temp:
            a, b = Path(temp) / "before", Path(temp) / "after"
            data = [dict(schema="team-transfer-v1", model="model", latency=True, seeds=[101, 102])]
            data += [record(seed, case) for seed, case in auto_schedule([101, 102], True)]
            for f in (a, b):
                f.write_text("\n".join(map(json.dumps, data)))
            report = compare([a], [b])
            self.assertEqual(set(report["after"]["paired"]), {"budget", "truncate", "drop"})
            self.assertEqual(report["after"]["automatic"]["all_clean"]["trials"], 2)
            self.assertEqual(report["after"]["latency"]["fault"]["root"]["n"], 6)
            data[-1]["prompt_sha256"] = "mismatch"
            for f in (a, b):
                f.write_text("\n".join(map(json.dumps, data)))
            with self.assertRaisesRegex(ValueError, "Different fault"):
                compare([a], [b])

    def test_activation_is_seen_even_when_the_final_round_has_no_hint(self):
        probe = Probe("clean_reuse", "unused", review=True)
        probe.root_turn([dict(role="assistant", content="Team review status")])
        self.assertFalse(probe.review_seen)
        probe.root_turn([dict(role="user", content="Team review status — dispatch")])
        probe.root_turn([dict(role="user", content="all done")])
        self.assertTrue(probe.review_seen)

    def test_count_format_values_and_missing_separately_and_keep_failures(self):
        control = record(1, "clean_reuse", first="format", valid=False)
        control["row"]["member_evidence"]["delta.txt"] = None
        trial = record(1, "clean_sum", tokens=None, first="values")
        trial["row"]["recovery"]["guard_errors"] = 1
        out = auto_outcomes({(1, "clean_sum"): trial, (1, "clean_reuse"): control})
        self.assertEqual(out["ordinary"]["rejected"], 1)
        self.assertEqual(out["ordinary"]["activated"], 0)
        self.assertEqual(out["review_control"]["activated"], 1)
        self.assertEqual(out["all_clean"]["strict_success"], 1)
        self.assertEqual(out["all_clean"]["first_reports"], dict(format=2, values=2, missing=1))
        self.assertEqual(out["all_clean"]["tokens"]["measured"], 1)
        self.assertEqual(out["all_clean"]["active_seconds"]["mean"], 6)

    def test_scorer_rejects_missing_cases_and_prompt_drift(self):
        with tempfile.TemporaryDirectory() as temp:
            a, b = Path(temp) / "a", Path(temp) / "b"
            lines = [dict(schema="team-auto-review-v1", seeds=[1, 2], model="model")]
            lines.extend(record(seed, case) for seed, case in auto_schedule([1, 2]))
            a.write_text("\n".join(map(json.dumps, lines)))
            b.write_text(a.read_text())
            report = compare([a], [b])
            self.assertEqual(report["after"]["automatic"]["all_clean"]["trials"], 4)
            lines[-1]["prompt_sha256"] = "different"
            b.write_text("\n".join(map(json.dumps, lines)))
            with self.assertRaisesRegex(ValueError, "prompt"):
                compare([a], [b])
            b.write_text("\n".join(map(json.dumps, lines[:-1])))
            with self.assertRaisesRegex(ValueError, "Incomplete"):
                read([b])


if __name__ == "__main__":
    unittest.main()
