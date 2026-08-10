import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services" / "classifier"))

import classifier as clf  # noqa: E402
from conv_buf import ConvBuf, conv_key  # noqa: E402


class FlushTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.buf = ConvBuf(Path(self.tmp.name) / "conv_buf.json")
        self.calls = []
        self._orig_request = clf._request
        self._orig_audit = clf.audit
        self._orig_pi = clf.classify_with_pi
        clf._request = self._fake_request
        clf.audit = lambda *a, **k: None

    def tearDown(self):
        clf._request = self._orig_request
        clf.audit = self._orig_audit
        clf.classify_with_pi = self._orig_pi
        self.tmp.cleanup()

    def _fake_request(self, method, path, payload=None):
        self.calls.append((method, path, payload))
        if path == "/enqueue":
            return 201, {"id": "flushed-id"}
        return 200, {"ok": True}

    def _event(self, eid, text, chat="628@s.whatsapp.net"):
        return {
            "id": eid,
            "channel": "wacli",
            "source_id": eid,
            "sender": "628@s.whatsapp.net",
            "received_at": "2026-08-10T10:00:00Z",
            "text": text,
            "metadata": {"chat": chat, "push_name": "Client"},
        }

    def _buffer_conv(self, texts):
        key = None
        for i, text in enumerate(texts):
            ev = self._event(f"e{i}", text)
            key = conv_key(ev)
            self.buf.add(ev, key)
        return key

    def test_flush_enqueues_single_classified_event(self):
        clf.classify_with_pi = lambda text, metadata=None: {
            "outcome": "draft-issue", "reason": "clear task", "confidence": 0.9,
        }
        key = self._buffer_conv(["mas", "tolong buatkan", "script backup postgres"])
        result = clf.flush_conversation(self.buf, key, dry_run=False)

        self.assertEqual(result["outcome"], "draft-issue")
        self.assertEqual(self.buf.keys(), [])
        enqueues = [c for c in self.calls if c[0] == "POST" and c[1] == "/enqueue"]
        consumes = [c for c in self.calls if c[0] == "POST" and c[1] == "/consume"]
        self.assertEqual(len(enqueues), 1)
        self.assertEqual(len(consumes), 3)
        payload = enqueues[0][2]
        self.assertIn("mas", payload["text"])
        self.assertIn("script backup postgres", payload["text"])
        self.assertEqual(payload["verdict"]["outcome"], "draft-issue")
        self.assertEqual(payload["metadata"]["message_count"], 3)
        self.assertTrue(payload["metadata"]["conversation"])
        self.assertEqual(payload["metadata"]["conv_key"], key)
        self.assertEqual(sorted(c[2]["id"] for c in consumes), ["e0", "e1", "e2"])

    def test_flush_ignore_consumes_without_enqueue(self):
        clf.classify_with_pi = lambda text, metadata=None: {
            "outcome": "ignore", "reason": "casual chat", "confidence": 0.9,
        }
        key = self._buffer_conv(["hai", "gimana kabar"])
        result = clf.flush_conversation(self.buf, key, dry_run=False)
        self.assertEqual(result["outcome"], "ignore")
        enqueues = [c for c in self.calls if c[1] == "/enqueue"]
        consumes = [c for c in self.calls if c[1] == "/consume"]
        self.assertEqual(enqueues, [])
        self.assertEqual(len(consumes), 2)

    def test_flush_forced_escalation_skips_pi(self):
        clf.classify_with_pi = lambda text, metadata=None: (
            self.fail("pi must not run for forced escalation")
        )
        key = self._buffer_conv(["mas", "minta tolong cek", "etools status degraded"])
        result = clf.flush_conversation(self.buf, key, dry_run=False)
        self.assertEqual(result["outcome"], "investigate")
        enqueues = [c for c in self.calls if c[1] == "/enqueue"]
        self.assertEqual(len(enqueues), 1)
        self.assertEqual(enqueues[0][2]["verdict"]["outcome"], "investigate")

    def test_flush_409_dedupe_still_consumes(self):
        clf.classify_with_pi = lambda text, metadata=None: {
            "outcome": "notify", "reason": "r", "confidence": 0.9,
        }

        def fake_409(method, path, payload=None):
            self.calls.append((method, path, payload))
            return (409, {"error": "duplicate"}) if path == "/enqueue" else (200, {"ok": True})

        clf._request = fake_409
        key = self._buffer_conv(["cek dong"])
        clf.flush_conversation(self.buf, key, dry_run=False)
        consumes = [c for c in self.calls if c[1] == "/consume"]
        self.assertEqual(len(consumes), 1)

    def test_dry_run_flush_writes_nothing(self):
        clf.classify_with_pi = lambda text, metadata=None: {
            "outcome": "draft-issue", "reason": "task", "confidence": 0.9,
        }
        key = self._buffer_conv(["mas", "tolong buat script"])
        clf.flush_conversation(self.buf, key, dry_run=True)
        self.assertEqual(self.calls, [])


if __name__ == "__main__":
    unittest.main()
