import hashlib
import hmac
import json
import subprocess as sp
import sys
import tempfile
import time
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
            "id": "h1",
        }
        prompt = nf.work_prompt(event)
        self.assertIn("client@example.com", prompt)
        self.assertIn("tolong cek invoice kami", prompt)
        self.assertIn("SAFETY BOUNDARY", prompt)
        self.assertIn("DRAFT REPLY", prompt)
        self.assertIn("APPROVAL CHAT:", prompt)

    def test_prompt_injects_send_target_and_approval_code(self):
        event = {
            "channel": "wacli",
            "sender": "+628123",
            "source_id": "evt-9",
            "text": "tolong cek invoice kami",
            "metadata": {"chat": "628123@s.whatsapp.net"},
        }
        prompt = nf.work_prompt(event, code="abc123")
        self.assertIn("Send target: 628123@s.whatsapp.net", prompt)
        self.assertIn("SEND CODE: abc123", prompt)


class ReportParseTest(unittest.TestCase):
    def test_report_field_and_draft(self):
        report = (
            "REPORT\nfound the issue\n"
            "DRAFT REPLY\nBalasan untuk klien.\n"
            "APPROVAL ASK\nTeman-teman, mohon approve request ini.\n"
            "APPROVAL CHAT: 19:abc@thread.v2\n"
        )
        self.assertEqual(nf.report_field(report, "APPROVAL CHAT"),
                         "19:abc@thread.v2")
        self.assertEqual(nf.extract_section(report, "APPROVAL ASK"),
                         "Teman-teman, mohon approve request ini.")
        self.assertEqual(nf.extract_draft(report), "Balasan untuk klien.")

    def test_report_field_missing(self):
        self.assertIsNone(nf.report_field("nothing here", "APPROVAL CHAT"))
        self.assertIsNone(nf.extract_draft("no draft section"))


class ApprovalCodeTest(unittest.TestCase):
    def test_code_derivation_is_deterministic(self):
        secret, source = "outbox-secret", "src-42"
        expected = hmac.new(
            secret.encode(), source.encode(), hashlib.sha256
        ).hexdigest()[:6]
        self.assertEqual(nf.approval_code(secret, source), expected)
        self.assertEqual(len(nf.approval_code(secret, source)), 6)

    def test_code_differs_per_source_id(self):
        self.assertNotEqual(
            nf.approval_code("secret", "a"), nf.approval_code("secret", "b")
        )


class SendTargetTest(unittest.TestCase):
    def test_wacli_uses_chat(self):
        event = {"channel": "wacli", "metadata": {"chat": "628@s.whatsapp.net"}}
        self.assertEqual(nf.send_target(event), "628@s.whatsapp.net")

    def test_teams_uses_chat_id(self):
        event = {"channel": "m365-teams", "metadata": {"chat_id": "19:abc@thread.v2"}}
        self.assertEqual(nf.send_target(event), "19:abc@thread.v2")

    def test_mail_uses_sender_email(self):
        for channel in ("himalaya", "m365-mail"):
            event = {"channel": channel, "sender": "client@example.com"}
            self.assertEqual(nf.send_target(event), "client@example.com")

    def test_unknown_channel_falls_back(self):
        event = {"channel": "smoke", "metadata": {"chat": "smoke@test"}}
        self.assertEqual(nf.send_target(event), "smoke@test")


class WorkJobNameTest(unittest.TestCase):
    def test_retry_naming(self):
        event = {"id": "abc12345xyz"}
        self.assertEqual(nf.work_job_name(event), "work-abc12345")
        self.assertEqual(nf.work_job_name(event, 1), "work-abc12345-r1")
        self.assertEqual(nf.work_job_name(event, 2), "work-abc12345-r2")


class StartPostTest(unittest.TestCase):
    def test_post_carries_source_and_target(self):
        event = {
            "id": "abc12345xyz",
            "source_id": "src-7",
            "channel": "wacli",
            "text": "help",
            "metadata": {"chat": "628@s.whatsapp.net"},
        }
        post = nf.start_post(event)
        self.assertIn("[work started]", post)
        self.assertIn("source src-7", post)
        self.assertIn("target 628@s.whatsapp.net", post)
        self.assertIn("wacli", post)


class QueueTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self._saved = {
            "QUEUE_FILE": nf.QUEUE_FILE,
            "WORK_JOBS_FILE": nf.WORK_JOBS_FILE,
            "JOBS_JSON": nf.JOBS_JSON,
            "MAX_CONCURRENT_WORK": nf.MAX_CONCURRENT_WORK,
            "MAX_WORK_ATTEMPTS": nf.MAX_WORK_ATTEMPTS,
        }
        nf.QUEUE_FILE = str(Path(self.tmp.name) / "queue.json")
        nf.WORK_JOBS_FILE = str(Path(self.tmp.name) / "registry.json")
        nf.JOBS_JSON = str(Path(self.tmp.name) / "cron.json")

    def tearDown(self):
        for key, value in self._saved.items():
            setattr(nf, key, value)
        self.tmp.cleanup()

    def _seed_cron(self, jobs: dict):
        records = [{"name": name, **meta} for name, meta in jobs.items()]
        Path(nf.JOBS_JSON).write_text(json.dumps({"jobs": records}))

    def _seed_registry(self, entries: dict):
        Path(nf.WORK_JOBS_FILE).write_text(json.dumps({"jobs": entries}))

    def test_enqueue_appends_and_roundtrips(self):
        event = {"id": "e1", "channel": "wacli"}
        nf.enqueue_event(event)
        nf.enqueue_event({"id": "e2"})
        self.assertEqual(nf.load_queue(), {"events": [event, {"id": "e2"}]})

    def test_fire_queued_events_respects_cap_and_order(self):
        # Two in-flight jobs fill the cap of 3 -> exactly one queued event
        # fires, oldest first; the rest stay queued.
        self._seed_cron({"work-aaa": {}, "work-bbb": {}})
        now = time.time()
        self._seed_registry({
            "work-aaa": {"job_name": "work-aaa", "created_at": now, "attempts": 0},
            "work-bbb": {"job_name": "work-bbb", "created_at": now, "attempts": 0},
        })
        nf.MAX_CONCURRENT_WORK = 3
        events = [
            {"id": f"ev{100 + i}", "source_id": f"s{i}", "channel": "wacli"}
            for i in range(3)
        ]
        nf.save_queue({"events": list(events)})
        spawned = []

        def fake_spawn(event, code, retry=0):
            spawned.append((event, code))
            name = nf.work_job_name(event, retry)
            # Mirror production: a spawned job exists in cron and occupies
            # a work slot.
            cron = json.loads(Path(nf.JOBS_JSON).read_text())
            cron.setdefault("jobs", []).append({"name": name, "id": f"job-{name}"})
            Path(nf.JOBS_JSON).write_text(json.dumps(cron))
            registry = json.loads(Path(nf.WORK_JOBS_FILE).read_text())
            registry.setdefault("jobs", {})[name] = {
                "job_name": name,
                "created_at": time.time(),
                "attempts": retry,
            }
            Path(nf.WORK_JOBS_FILE).write_text(json.dumps(registry))
            return name

        original = nf.spawn_work_job
        nf.spawn_work_job = fake_spawn
        try:
            posts = nf.fire_queued_events("tok")
        finally:
            nf.spawn_work_job = original
        self.assertEqual(len(spawned), 1)
        self.assertEqual(spawned[0][0]["id"], "ev100")  # oldest first
        self.assertEqual(spawned[0][1], nf.approval_code("tok", "s0"))
        remaining = [e["id"] for e in nf.load_queue()["events"]]
        self.assertEqual(remaining, ["ev101", "ev102"])
        self.assertEqual(len(posts), 1)
        self.assertIn("[work started]", posts[0])

    def test_stall_retry_uses_r2_name_and_updates_registry(self):
        event = {
            "id": "abc12345xyz",
            "channel": "wacli",
            "source_id": "src-1",
            "text": "hung request",
            "metadata": {"chat": "628@s.whatsapp.net"},
        }
        old_created = time.time() - nf.WORK_STALL_SECONDS - 60
        self._seed_cron({"work-abc12345": {"id": "job-1"}})
        self._seed_registry({
            "work-abc12345": {
                "job_id": "job-1",
                "job_name": "work-abc12345",
                "created_at": old_created,
                "attempts": 1,
                "event": event,
            }
        })
        nf.MAX_WORK_ATTEMPTS = 2
        fired = []

        def fake_fire(name, prompt):
            fired.append((name, prompt))
            return f"job-{name}"

        orig_fire, orig_kill = nf._fire_job, nf.kill_job_session
        nf._fire_job = fake_fire
        nf.kill_job_session = lambda job_id: None
        try:
            notes = nf.cleanup_finished_jobs("tok")
        finally:
            nf._fire_job, nf.kill_job_session = orig_fire, orig_kill
        self.assertEqual([name for name, _ in fired], ["work-abc12345-r2"])
        self.assertIn("SEND CODE:", fired[0][1])
        self.assertIn("628@s.whatsapp.net", fired[0][1])  # prompt rebuilt from stored event
        self.assertEqual(len(notes), 1)
        self.assertIn("auto-retrying (attempt 2/2)", notes[0])
        meta = json.loads(Path(nf.WORK_JOBS_FILE).read_text())["jobs"]["work-abc12345"]
        self.assertEqual(meta["attempts"], 2)
        self.assertEqual(meta["job_name"], "work-abc12345-r2")
        self.assertGreater(meta["created_at"], old_created)

    def test_stall_exhausted_removes_entry_and_posts_failure(self):
        event = {
            "id": "abc12345xyz",
            "channel": "wacli",
            "text": "hung request",
        }
        old_created = time.time() - nf.WORK_STALL_SECONDS - 60
        self._seed_cron({"work-abc12345": {"id": "job-1"}})
        self._seed_registry({
            "work-abc12345": {
                "job_id": "job-1",
                "job_name": "work-abc12345",
                "created_at": old_created,
                "attempts": 2,
                "event": event,
            }
        })
        nf.MAX_WORK_ATTEMPTS = 2
        removed = []

        def fake_run(cmd, *args, **kwargs):
            if cmd and cmd[0] == "hermes" and len(cmd) >= 4 and cmd[2] == "remove":
                removed.append(cmd[3])
            return sp.CompletedProcess(cmd, 0, stdout="", stderr="")

        orig_run = nf.subprocess.run
        nf.subprocess.run = fake_run
        try:
            notes = nf.cleanup_finished_jobs("tok")
        finally:
            nf.subprocess.run = orig_run
        self.assertEqual(removed, ["work-abc12345"])
        self.assertEqual(len(notes), 1)
        self.assertIn("retry exhausted after 2 attempts", notes[0])
        registry = json.loads(Path(nf.WORK_JOBS_FILE).read_text())
        self.assertNotIn("work-abc12345", registry["jobs"])

    def test_done_job_is_removed(self):
        event = {"id": "abc12345xyz", "channel": "wacli", "text": "done request"}
        self._seed_cron({"work-abc12345": {"id": "job-1", "last_run_at": "2026-08-10T10:00:00Z"}})
        self._seed_registry({
            "work-abc12345": {
                "job_id": "job-1",
                "job_name": "work-abc12345",
                "created_at": time.time(),
                "attempts": 0,
                "event": event,
            }
        })
        removed = []

        def fake_run(cmd, *args, **kwargs):
            if cmd and cmd[0] == "hermes" and len(cmd) >= 4 and cmd[2] == "remove":
                removed.append(cmd[3])
            return sp.CompletedProcess(cmd, 0, stdout="", stderr="")

        orig_run = nf.subprocess.run
        nf.subprocess.run = fake_run
        try:
            notes = nf.cleanup_finished_jobs("tok")
        finally:
            nf.subprocess.run = orig_run
        self.assertEqual(removed, ["work-abc12345"])
        self.assertEqual(notes, [])
        registry = json.loads(Path(nf.WORK_JOBS_FILE).read_text())
        self.assertNotIn("work-abc12345", registry["jobs"])

    def test_old_format_stale_cleanup_kept(self):
        # Entries without an event payload keep the original stale cleanup.
        self._seed_cron({})
        old_created = time.time() - nf.JOB_STALE_SECONDS - 60
        self._seed_registry({
            "work-abc12345": {"job_id": "job-1", "created_at": old_created},
        })
        removed = []

        def fake_run(cmd, *args, **kwargs):
            if cmd and cmd[0] == "hermes" and len(cmd) >= 4 and cmd[2] == "remove":
                removed.append(cmd[3])
            return sp.CompletedProcess(cmd, 0, stdout="", stderr="")

        orig_run = nf.subprocess.run
        nf.subprocess.run = fake_run
        try:
            notes = nf.cleanup_finished_jobs("tok")
        finally:
            nf.subprocess.run = orig_run
        self.assertEqual(removed, ["work-abc12345"])
        self.assertIn("run hung", notes[0])
        registry = json.loads(Path(nf.WORK_JOBS_FILE).read_text())
        self.assertNotIn("work-abc12345", registry["jobs"])


if __name__ == "__main__":
    unittest.main()
