"""A timed pause must not be triggered by a public answer or a tool."""
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from team_parent_pause import private_prefix
sys.path.pop(0)


def event(**fields):
    return b"data: " + json.dumps({"choices": [{"delta": fields}]}).encode() + b"\n\n"


class ParentPauseTests(unittest.TestCase):
    def test_only_first_private_event_is_forwarded(self):
        prefix = event(role="assistant") + event(reasoning_content="private")
        body = prefix + event(content="public")
        cut = private_prefix(body)
        self.assertEqual(body[:cut].rstrip(), prefix.rstrip())
        self.assertNotIn(b"public", body[:cut])

    def test_never_interrupt_after_a_visible_delta_or_a_tool(self):
        for first in (event(content="text"), event(tool_calls=[{}]),
                      event(reasoning="text", content="mixed"), b"data: [DONE]\n", b"data: []\n"):
            self.assertIsNone(private_prefix(first + event(reasoning="late")))
        self.assertIsNone(private_prefix(event(role="assistant")))


if __name__ == "__main__":
    unittest.main()
