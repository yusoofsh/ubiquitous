import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services" / "issue_worker"))

import inbound_notifier as nf  # noqa: E402


class NotifierFormatTest(unittest.TestCase):
    def test_subject_from_text(self):
        event = {"channel": "wacli", "text": "prod is down\nurgent", "source_id": "x"}
        self.assertEqual(nf.subject(event), "wacli: prod is down")

    def test_subject_falls_back_to_source_id(self):
        event = {"channel": "m365-teams", "text": "", "source_id": "abc123"}
        self.assertEqual(nf.subject(event), "m365-teams: abc123")


class WorkResultTest(unittest.TestCase):
    def test_extract_session_and_response(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "evt.out"
            p.write_text(
                "reasoning box noise\n\n"
                "session_id: 20260810_123456_abc\n"
                "The deliverable is done and verified.\n"
            )
            result = nf.extract_work_result(p)
        self.assertIn("session 20260810_123456_abc", result)
        self.assertIn("The deliverable is done", result)

    def test_extract_partial_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "evt.out"
            p.write_text("partial reasoning only")
            self.assertEqual(nf.extract_work_result(p), "partial reasoning only")

    def test_format_title_status(self):
        event = {
            "channel": "wacli",
            "text": "check the deploy",
            "source_id": "x",
            "verdict": {"outcome": "urgent", "reason": "outage"},
        }
        line = nf.format_event(event, "urgent")
        self.assertTrue(line.startswith("wacli: check the deploy [urgent]"))
        self.assertIn("outage", line)

    def test_outcomes_split(self):
        self.assertIn("urgent", nf.IMMEDIATE)
        self.assertIn("notify", nf.IMMEDIATE)
        self.assertIn("needs-triage", nf.IMMEDIATE)
        self.assertIn("advise", nf.DIGESTED)


if __name__ == "__main__":
    unittest.main()
