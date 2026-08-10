import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services" / "classifier"))

from gate import forced_outcome, gate  # noqa: E402


class GateTest(unittest.TestCase):
    def test_keeps_work_request(self):
        keep, reason = gate({
            "channel": "wacli", "text": "please check the deploy for electgo",
            "sender": "6281111@s.whatsapp.net",
            "metadata": {"chat": "6281111@s.whatsapp.net"},
        })
        self.assertTrue(keep)
        self.assertEqual(reason, "")

    def test_drops_system_event(self):
        keep, _ = gate({"channel": "m365-teams", "text": "<systemEventMessage/>", "metadata": {}})
        self.assertFalse(keep)

    def test_drops_group_non_mention(self):
        keep, _ = gate({
            "channel": "wacli", "text": "hello all",
            "metadata": {"chat": "120363000000000000@g.us"},
        })
        self.assertFalse(keep)

    def test_keeps_group_mention(self):
        keep, _ = gate({
            "channel": "wacli", "text": "please check @6281234578072",
            "metadata": {"chat": "120363000000000000@g.us"},
        })
        self.assertTrue(keep)

    def test_drops_noise_content(self):
        keep, _ = gate({"channel": "himalaya", "text": "Your OTP code is 123456", "metadata": {}})
        self.assertFalse(keep)
        keep, _ = gate({"channel": "himalaya", "text": "Newsletter digest issue #42", "metadata": {}})
        self.assertFalse(keep)

    def test_drops_no_reply_sender(self):
        keep, _ = gate({"channel": "himalaya", "text": "hi", "sender": "noreply@example.com", "metadata": {}})
        self.assertFalse(keep)

    def test_drops_media_only(self):
        keep, _ = gate({
            "channel": "wacli", "text": "",
            "metadata": {"has_media": True, "chat": "628@s.whatsapp.net"},
        })
        self.assertFalse(keep)

    def test_drops_self_authored_teams(self):
        keep, _ = gate({
            "channel": "m365-teams", "text": "status update", "sender": "yusoof.sh@dsg.id",
            "metadata": {},
        })
        self.assertFalse(keep)

    def test_drops_status_broadcast(self):
        keep, _ = gate({
            "channel": "wacli", "text": "some status text",
            "metadata": {"chat": "status@broadcast"},
        })
        self.assertFalse(keep)

    def test_drops_newsletter_chat(self):
        keep, _ = gate({
            "channel": "wacli", "text": "INFO LIBUR KAJIAN",
            "metadata": {"chat": "120363305988561128@newsletter"},
        })
        self.assertFalse(keep)

    def test_drops_self_authored_teams_by_display_name(self):
        keep, _ = gate({
            "channel": "m365-teams", "text": "di followup lagi ae mas",
            "sender": "Yusoof Moh",
            "metadata": {},
        })
        self.assertFalse(keep)

    def test_forced_outcome_degrades_to_investigate(self):
        event = {
            "channel": "wacli",
            "text": "mas minta tolong cek etools-chatbot status degraded",
            "metadata": {},
        }
        self.assertEqual(forced_outcome(event), "investigate")

    def test_forced_outcome_none_for_plain_check(self):
        event = {
            "channel": "wacli",
            "text": "please check the electgo deploy status today",
            "metadata": {},
        }
        self.assertIsNone(forced_outcome(event))


if __name__ == "__main__":
    unittest.main()
