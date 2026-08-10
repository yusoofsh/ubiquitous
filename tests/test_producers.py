import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services" / "producers"))

from wacli_receiver import is_group, mentions_me  # noqa: E402
from himalaya_producer import is_noise  # noqa: E402


class GateTest(unittest.TestCase):
    def test_group_detection(self):
        self.assertTrue(is_group("120363000000000000@g.us"))
        self.assertFalse(is_group("15551234567@s.whatsapp.net"))

    def test_mentions(self):
        self.assertTrue(mentions_me("please check @6281234578072 now"))
        self.assertFalse(mentions_me("hello everyone"))

    def test_noise_subjects(self):
        self.assertTrue(is_noise({"subject": "Your OTP code is 123456"}))
        self.assertTrue(is_noise({"subject": "Newsletter: this week's digest"}))
        self.assertFalse(is_noise({"subject": "Request to install AWS Connector"}))


if __name__ == "__main__":
    unittest.main()
