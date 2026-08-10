import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services" / "issue_worker"))

from issue_worker import parse_approval_reply, parse_steer_reply  # noqa: E402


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


class SteerReplyTest(unittest.TestCase):
    def test_steer_with_instruction(self):
        action, payload = parse_steer_reply("steer #29: focus on the BE 403s first", 29)
        self.assertEqual(action, "steer")
        self.assertEqual(payload, "focus on the BE 403s first")

    def test_steer_without_hash(self):
        action, payload = parse_steer_reply("steer 29: check the cloudflare path", 29)
        self.assertEqual(action, "steer")
        self.assertEqual(payload, "check the cloudflare path")

    def test_steer_without_instruction_ignored(self):
        action, payload = parse_steer_reply("steer #29", 29)
        self.assertEqual((action, payload), ("", ""))

    def test_stop(self):
        action, payload = parse_steer_reply("stop #29", 29)
        self.assertEqual((action, payload), ("stop", ""))

    def test_stop_without_hash(self):
        action, payload = parse_steer_reply("abort 29", 29)
        self.assertEqual((action, payload), ("stop", ""))

    def test_approval_is_not_steer(self):
        action, payload = parse_steer_reply("approve #29", 29)
        self.assertEqual((action, payload), ("", ""))

    def test_other_issue_ignored(self):
        action, payload = parse_steer_reply("stop #28", 29)
        self.assertEqual((action, payload), ("", ""))


if __name__ == "__main__":
    unittest.main()
