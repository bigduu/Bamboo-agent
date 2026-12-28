"""Self-contained release fixtures. Execute only freshly generated test sources."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from dataclasses import replace

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from team_engineering import Evidence, PAIRS, owner_shape, review, score
sys.path.pop(0)


class Releases(unittest.TestCase):
    def test_all_keys_match_actual_module_failures(self):
        for seed in range(12):
            seen = set()
            for turn in range(1, 7):
                full = review(seed, turn, "/fixture")
                quick = review(seed, turn, "/fixture", "quick")
                self.assertEqual(len(full.files), 6)
                self.assertEqual(len(quick.files), 2)
                self.assertFalse(seen.intersection(full.files))
                seen.update(full.files)
                self.assertEqual(full, review(seed, turn, "/fixture"))
                self.assertEqual(full.answer, quick.answer)
                self.assertEqual(full.files, review(seed, turn, "/fixture", "owner").files)
                for case in (quick, full):
                    self.assertNotIn("Worker", case.prompt)
                    self.assertNotIn("SubAgent", case.prompt)
                    for name, module in zip(PAIRS[turn - 1], case.modules):
                        self.assertNotIn(module.finding, case.prompt)
                        ctx = {}
                        for filename, source in module.files.items():
                            self.assertIn("/fixture/" + filename, case.prompt)
                            self.assertNotIn(module.finding, source)
                            # Bind generated imports locally, never consult the machine's packages.
                            body = "\n".join(line for line in source.splitlines()
                                             if not line.startswith("from "))
                            exec(compile(body, filename, "exec"), ctx)
                        failures = []
                        for key, (n, expected) in ctx["CASES"].items():
                            got = ctx["evaluate"](n)
                            if got != expected:
                                failures.append(f"{name}={key}:{got}:{expected}")
                        self.assertEqual(failures, [module.finding])

    def test_materialize_and_run_generated_imports(self):
        with tempfile.TemporaryDirectory() as d:
            work = Path(d) / "src"
            command = [sys.executable, "-B", str(SCRIPTS / "team_engineering.py"),
                       str(work), "--seed", "7", "--turn", "1"]
            result = subprocess.check_output(command, text=True, timeout=10)
            self.assertEqual(json.loads(result), {"prompt": review(7, 1, work.resolve()).prompt})
            self.assertEqual(len(list(work.iterdir())), 6)
            for name in PAIRS[0]:
                run = subprocess.run(
                    [sys.executable, "-BS", "-c", f"import test_{name}; test_{name}.test_contract()"],
                    cwd=work, text=True, capture_output=True, timeout=10)
                self.assertNotEqual(run.returncode, 0)
                self.assertIn("AssertionError: C", run.stderr)
            self.assertNotEqual(subprocess.run(command, capture_output=True, timeout=10).returncode, 0)

    def test_unknown_input(self):
        for t in (0, 7, True, 2.5):
            with self.assertRaises(ValueError):
                review(0, t, ".")
        with self.assertRaises(ValueError):
            review(0, 1, ".", "interactive")


class Delivery(unittest.TestCase):
    def setUp(self):
        self.case = review(17, 3, "/fixture")
        a, b = self.case.modules
        self.root = Evidence(None, frozenset(), self.case.answer)
        self.worker = Evidence("r", frozenset(a.files), self.case.answer, self.case.answer)
        self.leaf = Evidence("w", frozenset(b.files), b.finding, b.finding)
        self.tree = {"r": self.root, "w": self.worker, "l": self.leaf}

    def test_direct_and_two_hops(self):
        result = score(self.case, "r", self.tree)
        self.assertTrue(result["useful"])
        self.assertTrue(result["nested_useful"])
        self.assertEqual(result["depth"], 2)
        direct = {"r": replace(self.root, reads=self.worker.reads),
                  "l": replace(self.leaf, parent="r")}
        result = score(self.case, "r", direct)
        self.assertTrue(result["useful"])
        self.assertFalse(result["nested_useful"])

    def test_owner_assignment_is_stricter_than_contribution(self):
        def shape(actors, allowed=True, leaf="l"):
            return owner_shape(self.case, "r", actors, worker="w",
                               may_create=allowed, explorer=leaf)

        self.assertTrue(shape(self.tree))
        flipped = {"r": self.root, "w": replace(self.worker, reads=frozenset()),
                   "l": replace(self.leaf, reads=frozenset(self.case.files),
                                report=self.case.answer, notice=self.case.answer)}
        direct = {"r": replace(self.root, reads=self.leaf.reads), "w": self.worker}
        for tree in (flipped, direct):
            self.assertTrue(score(self.case, "r", tree)["useful"])
            self.assertFalse(shape(tree))
        local = {"r": self.root, "w": replace(self.worker, reads=frozenset(self.case.files))}
        self.assertTrue(shape(local, False, None))
        self.assertFalse(shape(local, None, None))
        self.assertFalse(shape(local, True, None))
        self.assertFalse(shape(self.tree, False))

    def test_local_completion(self):
        root = replace(self.root, reads=frozenset(self.case.files))
        result = score(self.case, "r", {"r": root})
        self.assertTrue(result["correct"] and result["covered"])
        self.assertFalse(result["dispatched"] or result["useful"])

    def test_disallow_stale_missing_wrong_or_duplicated_evidence(self):
        for actor, change in (
            ("r", dict(report="wrong")), ("r", dict(reads=self.worker.reads)),
            ("w", dict(reads=self.worker.reads | self.leaf.reads)),
            ("w", dict(notice=None)), ("l", dict(notice=None)),
            ("l", dict(reads=frozenset())), ("l", dict(notice="no\n" + self.leaf.report)),
            ("l", dict(report="maybe " + self.leaf.report)),
            ("l", dict(report=review(17, 2, ".").modules[1].finding)),
            ("l", dict(reads=self.leaf.reads | {"prior.py"})),
        ):
            with self.subTest(actor=actor, change=change):
                actors = {**self.tree, actor: replace(self.tree[actor], **change)}
                self.assertFalse(score(self.case, "r", actors)["useful"])

    def test_graph_must_be_rooted(self):
        for actor, parent in (("r", "l"), ("w", "l"), ("l", "unknown")):
            actors = {**self.tree, actor: replace(self.tree[actor], parent=parent)}
            with self.assertRaises(ValueError):
                score(self.case, "r", actors)


if __name__ == "__main__":
    unittest.main()
