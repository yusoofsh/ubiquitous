import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services" / "issue_worker"))

import inbound_notifier as nf  # noqa: E402


class SubjectTest(unittest.TestCase):
    def test_subject_from_text(self):
        event = {"channel": "wacli", "text": "prod is down\nurgent", "source_id": "x"}
        self.assertEqual(nf.subject(event), "wacli: prod is down")

    def test_subject_falls_back_to_source_id(self):
        event = {"channel": "m365-teams", "text": "", "source_id": "abc123"}
        self.assertEqual(nf.subject(event), "m365-teams: abc123")

    def test_subject_conversation_uses_last_line(self):
        event = {
            "channel": "wacli",
            "text": "mas\nminta tolong cek\nkapan jadwal maintenance electgo ya",
            "metadata": {"conversation": True},
        }
        self.assertEqual(nf.subject(event), "wacli: kapan jadwal maintenance electgo ya")


class WorkPromptTest(unittest.TestCase):
    def test_prompt_carries_request_and_boundaries(self):
        event = {
            "channel": "himalaya",
            "sender": "client@example.com",
            "text": "tolong cek invoice kami",
            "received_at": "2026-08-10T10:00:00Z",
        }
        prompt = nf.work_prompt(event)
        self.assertIn("client@example.com", prompt)
        self.assertIn("tolong cek invoice kami", prompt)
        self.assertIn("SAFETY BOUNDARY", prompt)
        self.assertIn("draft reply", prompt)
        self.assertIn("operator's", prompt)


if __name__ == "__main__":
    unittest.main()
