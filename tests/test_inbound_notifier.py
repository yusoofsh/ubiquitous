import sys
from pathlib import Path
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services" / "issue_worker"))

import inbound_notifier as nf  # noqa: E402


class NotifierFormatTest(unittest.TestCase):
    def test_subject_from_text(self):
        event = {"channel": "wacli", "text": "prod is down\nurgent", "source_id": "x"}
        self.assertEqual(nf.subject(event), "wacli: prod is down")

    def test_subject_falls_back_to_source_id(self):
        event = {"channel": "m365-teams", "text": "", "source_id": "abc123"}
        self.assertEqual(nf.subject(event), "m365-teams: abc123")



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
