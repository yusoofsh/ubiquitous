import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services" / "issue_worker"))

from issue_worker import parse_approval_reply  # noqa: E402


class ApprovalReplyTest(unittest.TestCase):
    def test_plain_approve(self):
        self.assertTrue(parse_approval_reply("approve 23", 23))

    def test_hash_approve(self):
        self.assertTrue(parse_approval_reply("approve #23", 23))

    def test_wrong_issue(self):
        self.assertFalse(parse_approval_reply("approve 24", 23))

    def test_steering_not_approval(self):
        self.assertFalse(parse_approval_reply("steer: try the other approach", 23))
        self.assertFalse(parse_approval_reply("don't close yet", 23))

    def test_case_insensitive(self):
        self.assertTrue(parse_approval_reply("Approve #23", 23))


if __name__ == "__main__":
    unittest.main()
