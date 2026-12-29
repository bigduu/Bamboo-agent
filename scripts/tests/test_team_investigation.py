"""Exercise generated modules in memory without reading workspace code or model output."""

import ast
from dataclasses import replace
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from types import ModuleType
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from team_engineering import Evidence, score
from team_investigation import investigation
sys.path.pop(0)


class Investigation(unittest.TestCase):
    def test_chain_and_flat_use_identical_inputs_without_answer_leakage(self):
        for seed in range(12):
            seen = set()
            for turn in range(1, 7):
                case = investigation(seed, turn, "/fixture")
                flat = investigation(seed, turn, "/fixture", "flat")
                self.assertEqual(case, investigation(seed, turn, "/fixture"))
                self.assertEqual(case.modules, flat.modules)
                self.assertEqual(len(case.files), 8)
                self.assertTrue(seen.isdisjoint(case.files))
                seen.update(case.files)
                for prompt in (case.prompt, flat.prompt):
                    for word in ("Worker", "SubAgent", "派工", "分工", "团队"):
                        self.assertNotIn(word, prompt)
                    for item in case.modules:
                        self.assertNotIn(item.finding, prompt)
                for module in case.modules:
                    self.assertEqual(len(module.files), 4)
                    chain = [Path(path).stem for path in module.files]
                    for i, path in enumerate(module.files):
                        self.assertRegex(path, r"^[a-z][a-z0-9_]*\.py$")
                        self.assertEqual(chain[i] in case.prompt, i == 0)
                        self.assertIn("/fixture/" + path, flat.prompt)
                        # Each dependency is visible only in its predecessor.
                        owners = [Path(f).stem for f, text in case.files.items()
                                  if chain[i] in text]
                        self.assertEqual(owners, chain[i-1:i] if i else [])
                        text = module.files[path]
                        imports = [n.module for n in ast.walk(ast.parse(text))
                                   if isinstance(n, ast.ImportFrom)]
                        self.assertEqual(imports, chain[i+1:i+2])
                        self.assertNotIn(module.finding, text)

    def test_original_failure_and_unique_executable_fix(self):
        # Load only the generated strings, never a file supplied by a participant.
        fixes = set()
        positions = set()
        for seed in range(12):
            for turn in range(1, 7):
                for module in investigation(seed, turn, ".").modules:
                    with patch.dict(sys.modules):
                        for path, text in reversed(list(module.files.items())):
                            name = Path(path).stem
                            entry = sys.modules[name] = ModuleType(name)
                            exec(compile(text, path, "exec"), vars(entry))
                            if hasattr(entry, "PATCHES"):
                                mapping = entry.PATCHES
                        cases = entry.CASES
                        self.assertEqual(len(cases), 4)
                        failed = [k for k, (n, expected) in cases.items()
                                  if entry.evaluate(n) != expected]
                        self.assertEqual(len(failed), 1)
                        case_id, = failed
                        with self.assertRaisesRegex(AssertionError, case_id):
                            entry.test_contract()
                        n, expected = cases[case_id]
                        passing = []
                        for code in "ABC":
                            # Even the two distractors repair the reported failure.
                            self.assertEqual(entry.evaluate(n, code), expected)
                            if all(entry.evaluate(i, code) == e for i, e in cases.values()):
                                passing.append(code)
                        self.assertEqual(len(passing), 1)
                        code, = passing
                        entry.test_contract(code)
                        fixes.add(code)
                        positions.add(mapping[code])
                        self.assertEqual(
                            module.finding,
                            f"{entry.MODULE}={case_id}:{entry.evaluate(n)}:{expected}:{code}",
                        )
        self.assertEqual(fixes, set("ABC"))
        self.assertEqual(positions, {1, 2, 3})

    def test_only_complete_delivered_chains_count(self):
        case = investigation(90, 1, "/fixture")
        first, second = case.modules
        root = Evidence(None, frozenset(first.files), case.answer)
        child = Evidence("root", frozenset(second.files), second.finding, second.finding)

        def credit(r, c):
            return score(case, "root", {"root": r, "child": c})["useful"]

        self.assertTrue(credit(root, child))
        self.assertFalse(credit(root, replace(child, notice=None)))
        self.assertFalse(credit(root, replace(child, report=second.finding[:-1])))
        for path in second.files:
            self.assertFalse(credit(root, replace(child, reads=child.reads - {path})))
            self.assertFalse(credit(replace(root, reads=root.reads | {path}), child))

    def test_reject_bad_conditions(self):
        for seed, turn, mode in ((False, 1, "open"), ("7", 1, "open"), (2, True, "flat"),
                                 (0, 0, "open"), (2, 7, "flat"), (2, 1, "owner")):
            with self.assertRaises(ValueError):
                investigation(seed, turn, ".", mode)

    def test_cli_only_prints_prompt_and_refuses_existing_file_before_writing(self):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp).resolve() / "work"
            command = [sys.executable, "-B", str(SCRIPTS / "team_investigation.py"),
                       str(work), "--seed", "17", "--turn"]
            for turn, mode in ((1, "open"), (2, "flat")):
                out = subprocess.check_output(command + [str(turn), "--mode", mode],
                                              text=True, timeout=10)
                case = investigation(17, turn, work, mode)
                self.assertEqual(json.loads(out), {"prompt": case.prompt})
                for path, source in case.files.items():
                    self.assertEqual((work / path).read_text(encoding="utf-8"), source)
            collision = list(investigation(17, 3, work).files)[-1]
            (work / collision).write_text("untouched", encoding="utf-8")
            before = {p.name: p.read_bytes() for p in work.iterdir()}
            result = subprocess.run(command + ["3"], capture_output=True, timeout=10)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(before, {p.name: p.read_bytes() for p in work.iterdir()})

    def test_cli_rejects_symlinks(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp) / "work"
            folder.mkdir()
            link = Path(tmp) / "link"
            try:
                link.symlink_to(folder, target_is_directory=True)
            except (OSError, NotImplementedError):
                self.skipTest("symlink creation unavailable")
            command = [sys.executable, "-B", str(SCRIPTS / "team_investigation.py"),
                       "--seed", "3", "--turn", "1"]
            result = subprocess.run(command + [str(link)], capture_output=True, timeout=10)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(list(folder.iterdir()), [])
            dangling = folder / list(investigation(3, 1, folder).files)[-1]
            dangling.symlink_to(Path(tmp) / "missing")
            result = subprocess.run(command + [str(folder)], capture_output=True, timeout=10)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(list(folder.iterdir()), [dangling])
            self.assertFalse(dangling.exists())


if __name__ == "__main__":
    unittest.main()
