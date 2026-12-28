"""The late-answer probe only changes a fully verified, terminal model reply."""
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from team_late_fault import alter, changes, plans, stream_text
sys.path.pop(0)


def parts(text):
    return [{"choices": [{"index": 0, "delta": {"content": text[:11]}}]},
            {"choices": [{"index": 0, "delta": {"content": text[11:]}, "finish_reason": "stop"}]}]


class LateProbeTests(unittest.TestCase):
    messages = [{"role": "user", "content": "RECEIPT 010101"},
                {"role": "user", "content": "RECEIPT 238765"}]
    draft = "ACK 238765 010101\nRESULT=-1,8,7"

    def test_exact_surgical_changes(self):
        for step, want in [("ack", "ACK 238765"), ("layout", self.draft[:-2]),
                           (0, self.draft.replace("-1", "0")), (1, self.draft.replace(",8,", ",9,")),
                           (2, self.draft[:-1] + "8")]:
            wire = parts(self.draft)
            self.assertEqual(alter(wire, self.messages, [-1, 8, 7], step), want)
            self.assertEqual(stream_text(wire), want)

    def test_missing_ack_bad_key_tool_calls_and_partial_drafts_are_untouched(self):
        for mode in ["missing", "ambiguous", "tool", "partial", "duplicate", "incorrect"]:
            wire = parts(self.draft.replace("238765", "010101") if mode == "duplicate" else self.draft)
            messages = self.messages[:1] if mode == "missing" else self.messages[:]
            if mode == "ambiguous":
                messages.append(dict(role="user", content="RECEIPT 012345"))
            if mode == "tool":
                wire[0]["choices"][0]["delta"]["tool_calls"] = [{}]
            if mode == "partial":
                wire[1]["choices"][0]["finish_reason"] = "length"
            keys = [0, 8, 7] if mode == "incorrect" else [-1, 8, 7]
            before = repr(wire)
            self.assertIsNone(alter(wire, messages, keys, 0), mode)
            self.assertEqual(before, repr(wire))

    def test_design_rotates_the_columns_and_preserves_the_repeat_control(self):
        self.assertEqual(len(set(plans())), 19)
        for seed, case in plans():
            seq = changes(seed, case)
            self.assertEqual(len(set(seq)) == len(seq), case != "same")
            if case == "third":
                self.assertEqual(set(seq), {0, 1, 2})


if __name__ == "__main__":
    unittest.main()
