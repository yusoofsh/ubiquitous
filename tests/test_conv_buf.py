import sys
import tempfile
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services" / "classifier"))

from conv_buf import ConvBuf, conv_key, joined_text, stable_source_id  # noqa: E402


def event(eid, text, chat="628@s.whatsapp.net", sender="628@s.whatsapp.net",
          push_name=""):
    return {
        "id": eid,
        "channel": "wacli",
        "source_id": eid,
        "sender": sender,
        "received_at": "2026-08-10T10:00:00Z",
        "text": text,
        "metadata": {"chat": chat, "push_name": push_name},
    }


class ConvKeyTest(unittest.TestCase):
    def test_wacli_chat_key(self):
        self.assertEqual(
            conv_key(event("e1", "hi")),
            "wacli:628@s.whatsapp.net",
        )

    def test_m365_chat_id_key(self):
        ev = event("e1", "hi", chat="")
        ev["channel"] = "m365-teams"
        ev["metadata"] = {"chat_id": "19:abc@thread.v2"}
        self.assertEqual(conv_key(ev), "m365-teams:19:abc@thread.v2")

    def test_no_chat_returns_none(self):
        ev = event("e1", "hi", chat="")
        ev["metadata"] = {"from_name": "x"}
        self.assertIsNone(conv_key(ev))


class ConvBufTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "conv_buf.json"
        self.buf = ConvBuf(self.path, idle=60, max_messages=10, max_age=1800,
                           escalation_grace=15)

    def tearDown(self):
        self.tmp.cleanup()

    def test_add_dedupe_and_join(self):
        self.buf.add(event("e1", "mas", push_name="Client"), "wacli:628@s.whatsapp.net")
        self.assertFalse(self.buf.add(event("e1", "mas", push_name="Client"), "wacli:628@s.whatsapp.net"))
        self.buf.add(event("e2", "cek statusnya", push_name="Client"), "wacli:628@s.whatsapp.net")
        entry = self.buf._convs["wacli:628@s.whatsapp.net"]
        self.assertEqual(len(entry["messages"]), 2)
        self.assertEqual(
            joined_text(entry),
            "Client: mas\nClient: cek statusnya",
        )

    def test_escalating_marker_sets_flag(self):
        key = "wacli:628@s.whatsapp.net"
        self.buf.add(event("e1", "mas"), key)
        self.buf.add(event("e2", "etools degraded", push_name="Client"), key)
        self.assertTrue(self.buf._convs[key]["escalating"])
        self.assertEqual(self.buf.due(now=time.time() + 10), [])  # inside grace
        self.assertEqual(self.buf.due(now=time.time() + 20), [key])  # past grace

    def test_idle_flush_due(self):
        key = "wacli:628@s.whatsapp.net"
        self.buf.add(event("e1", "mas"), key)
        self.assertEqual(self.buf.due(now=time.time() + 30), [])
        self.assertEqual(self.buf.due(now=time.time() + 61), [key])

    def test_size_flush_due(self):
        key = "wacli:628@s.whatsapp.net"
        for i in range(10):
            self.buf.add(event(f"e{i}", f"msg {i}"), key)
        self.assertEqual(self.buf.due(), [key])

    def test_age_flush_due(self):
        key = "wacli:628@s.whatsapp.net"
        self.buf.add(event("e1", "mas"), key)
        self.assertEqual(self.buf.due(now=time.time() + 1801), [key])

    def test_flush_removes_entry(self):
        key = "wacli:628@s.whatsapp.net"
        self.buf.add(event("e1", "mas"), key)
        entry = self.buf.flush(key)
        self.assertIsNotNone(entry)
        self.assertIsNone(self.buf.flush(key))
        self.assertEqual(self.buf.keys(), [])

    def test_persistence_round_trip(self):
        key = "wacli:628@s.whatsapp.net"
        self.buf.add(event("e1", "mas"), key)
        self.buf.save()
        buf2 = ConvBuf(self.path)
        buf2.load()
        self.assertEqual(len(buf2._convs[key]["messages"]), 1)

    def test_stable_source_id(self):
        first = 1786361000.5
        self.assertEqual(
            stable_source_id("wacli:628@s.whatsapp.net", first),
            stable_source_id("wacli:628@s.whatsapp.net", first),
        )
        self.assertNotEqual(
            stable_source_id("wacli:628@s.whatsapp.net", first),
            stable_source_id("wacli:629@s.whatsapp.net", first),
        )


if __name__ == "__main__":
    unittest.main()
