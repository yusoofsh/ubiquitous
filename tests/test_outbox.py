import json
import os
import tempfile
import unittest
import time
from pathlib import Path

from cryptography.fernet import Fernet

import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services" / "outbox"))

from outbox import Outbox, MAX_ATTEMPTS, STATUS_QUEUED, STATUS_PULLED, STATUS_ACKED, STATUS_CLASSIFIED, STATUS_DEAD  # noqa: E402


class OutboxTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Path(self.tmp.name) / "outbox.db"
        self.outbox = Outbox(self.db, Fernet.generate_key())

    def tearDown(self):
        self.tmp.cleanup()

    def _update(self, query, params):
        with self.outbox._session() as conn:
            conn.execute(query, params)

    def _query_one(self, query, params):
        with self.outbox._session() as conn:
            return conn.execute(query, params).fetchone()

    def test_enqueue_pull_ack_round_trip(self):
        event_id = self.outbox.enqueue("wacli", "wa-1", "sender", "2026-08-10T00:00:00Z", "hello", {"kind": "dm"})
        event = self.outbox.next()
        self.assertEqual(event["id"], event_id)
        self.assertEqual(event["text"], "hello")
        self.assertEqual(event["metadata"], {"kind": "dm"})
        self.assertTrue(self.outbox.ack(event_id))
        self.assertEqual(self.outbox.stats()[STATUS_ACKED], 1)

    def test_duplicate_source_id_rejected(self):
        self.outbox.enqueue("wacli", "wa-dup", None, None, "a", {})
        with self.assertRaises(ValueError):
            self.outbox.enqueue("wacli", "wa-dup", None, None, "b", {})

    def test_lease_expiry_returns_to_queued(self):
        self.outbox.enqueue("m365", "m1", None, None, "x", {})
        self.outbox.next(lease_seconds=1)
        time.sleep(1.1)
        self.outbox.sweep()
        self.assertEqual(self.outbox.stats()[STATUS_QUEUED], 1)
        self.assertEqual(self.outbox.stats()[STATUS_PULLED], 0)

    def test_ack_requires_pulled(self):
        event_id = self.outbox.enqueue("himalaya", "h1", None, None, "x", {})
        self.assertFalse(self.outbox.ack(event_id))

    def test_consume_from_queued(self):
        event_id = self.outbox.enqueue("wacli", "c1", None, None, "x", {})
        self.assertTrue(self.outbox.consume(event_id))
        self.assertEqual(self.outbox.stats()[STATUS_ACKED], 1)
        self.assertEqual(self.outbox.stats()[STATUS_QUEUED], 0)

    def test_consume_from_pulled(self):
        event_id = self.outbox.enqueue("wacli", "c2", None, None, "x", {})
        self.outbox.next()
        self.assertTrue(self.outbox.consume(event_id))
        self.assertEqual(self.outbox.stats()[STATUS_ACKED], 1)

    def test_consume_never_touches_classified(self):
        event_id = self.outbox.enqueue(
            "wacli", "c3", None, None, "x", {},
            verdict={"outcome": "notify", "reason": "r", "confidence": 0.9},
        )
        self.assertFalse(self.outbox.consume(event_id))
        self.assertEqual(self.outbox.stats()[STATUS_CLASSIFIED], 1)

    def test_hold_then_next_classified(self):
        event_id = self.outbox.enqueue("wacli", "wa-hold", None, None, "work", {})
        self.outbox.next()
        self.assertTrue(self.outbox.hold(event_id, {"outcome": "investigate", "confidence": 0.9}))
        self.assertEqual(self.outbox.stats()[STATUS_CLASSIFIED], 1)
        event = self.outbox.next_classified()
        self.assertEqual(event["id"], event_id)
        self.assertEqual(event["text"], "work")
        self.assertEqual(event["verdict"]["outcome"], "investigate")

    def test_hold_requires_pulled(self):
        event_id = self.outbox.enqueue("wacli", "wa-hold2", None, None, "x", {})
        self.assertFalse(self.outbox.hold(event_id))

    def test_classified_not_served_by_next(self):
        event_id = self.outbox.enqueue("wacli", "wa-hold3", None, None, "x", {})
        self.outbox.next()
        self.outbox.hold(event_id)
        self.assertIsNone(self.outbox.next())

    def test_lease_expiry_returns_classified_to_classified(self):
        event_id = self.outbox.enqueue("wacli", "wa-hold4", None, None, "x", {})
        self.outbox.next()
        self.outbox.hold(event_id, {"outcome": "notify"})
        self.outbox.next_classified(lease_seconds=1)
        time.sleep(1.1)
        self.outbox.sweep()
        self.assertEqual(self.outbox.stats()[STATUS_CLASSIFIED], 1)
        self.assertEqual(self.outbox.stats()[STATUS_QUEUED], 0)

    def test_five_failures_dead_letter(self):
        event_id = self.outbox.enqueue("wacli", "wa-fail", None, None, "x", {})
        for _ in range(MAX_ATTEMPTS - 1):
            self.outbox.next()
            self.assertEqual(self.outbox.fail(event_id), STATUS_QUEUED)
        self.outbox.next()
        status = self.outbox.fail(event_id)
        self.assertEqual(status, STATUS_DEAD)
        self.assertEqual(self.outbox.stats()[STATUS_DEAD], 1)

    def test_retention_dead_letter_after_7_days(self):
        event_id = self.outbox.enqueue("m365", "m-old", None, None, "x", {})
        self._update(
            "UPDATE events SET created_at=? WHERE id=?",
            (time.time() - 8 * 24 * 3600, event_id),
        )
        self.outbox.sweep()
        self.assertEqual(self.outbox.stats()[STATUS_DEAD], 1)

    def test_ack_text_purged_after_24h(self):
        event_id = self.outbox.enqueue("wacli", "wa-purge", None, None, "secret", {})
        self.outbox.next()
        self.outbox.ack(event_id)
        self._update(
            "UPDATE events SET acked_at=? WHERE id=?",
            (time.time() - 25 * 3600, event_id),
        )
        self.outbox.sweep()
        row = self._query_one(
            "SELECT text_enc FROM events WHERE id=?", (event_id,)
        )
        self.assertIsNone(row[0])

    def test_audit_purged_after_90_days(self):
        event_id = self.outbox.enqueue("wacli", "wa-audit", None, None, "x", {})
        self._update(
            "UPDATE events SET status=?, dead_at=? WHERE id=?",
            (STATUS_DEAD, time.time() - 91 * 24 * 3600, event_id),
        )
        self.outbox.sweep()
        row = self._query_one(
            "SELECT COUNT(*) FROM events WHERE id=?", (event_id,)
        )
        self.assertEqual(row[0], 0)

    def test_acked_audit_purged_after_90_days(self):
        event_id = self.outbox.enqueue("wacli", "wa-ack-audit", None, None, "x", {})
        self.outbox.next()
        self.outbox.ack(event_id)
        self._update(
            "UPDATE events SET acked_at=? WHERE id=?",
            (time.time() - 91 * 24 * 3600, event_id),
        )
        self.outbox.sweep()
        row = self._query_one(
            "SELECT COUNT(*) FROM events WHERE id=?", (event_id,)
        )
        self.assertEqual(row[0], 0)

    def test_text_encrypted_at_rest(self):
        event_id = self.outbox.enqueue("wacli", "wa-enc", None, None, "topsecret", {})
        row = self._query_one(
            "SELECT text_enc FROM events WHERE id=?", (event_id,)
        )
        self.assertNotIn("topsecret", row[0])

    def test_enqueue_with_verdict_lands_classified(self):
        event_id = self.outbox.enqueue(
            "wacli", "conv-abc", "sender", None, "full context",
            {"chat": "628@s.whatsapp.net"},
            verdict={"outcome": "investigate", "reason": "degraded", "confidence": 0.9},
        )
        self.assertEqual(self.outbox.stats()[STATUS_CLASSIFIED], 1)
        self.assertEqual(self.outbox.stats()[STATUS_QUEUED], 0)
        event = self.outbox.next_classified()
        self.assertEqual(event["id"], event_id)
        self.assertEqual(event["verdict"]["outcome"], "investigate")


if __name__ == "__main__":
    unittest.main()
