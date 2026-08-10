#!/usr/bin/env python3
"""End-to-end smoke test for the inbound pipeline (P3c).

Verifies the live chain: outbox accept -> classified event -> notifier fires
an agent work job. It does NOT wait for the agent run to complete (that is
the provider's business) and cleans up the created job afterwards.

Usage: python3 tests/e2e_smoke.py            (reads OUTBOX_TOKEN from
                                               ~/.hermes/.env or env)
"""

import json
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

OUTBOX_URL = os.environ.get("OUTBOX_URL", "http://100.100.100.101:8646")
JOBS_JSON = os.path.expanduser("~/.hermes/cron/jobs.json")
ENV_FILE = os.path.expanduser("~/.hermes/.env")
POLL_SECONDS = 240  # cover a full notifier tick (2m) plus slack


def token() -> str:
    t = os.environ.get("OUTBOX_TOKEN", "")
    if t:
        return t
    if Path(ENV_FILE).exists():
        for line in Path(ENV_FILE).read_text().splitlines():
            if line.startswith("OUTBOX_TOKEN="):
                return line.split("=", 1)[1].strip()
    return ""


def request(method: str, path: str, payload: dict | None = None, tok: str = ""):
    body = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(OUTBOX_URL + path, data=body, method=method)
    req.add_header("Authorization", "Bearer " + tok)
    if body:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            raw = resp.read()
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        return exc.code, None
    except Exception as exc:
        return 0, str(exc)


def work_job_exists(name: str) -> bool:
    try:
        data = json.loads(Path(JOBS_JSON).read_text())
        raw = data.get("jobs", [])
        jobs = raw.values() if isinstance(raw, dict) else raw
        return any(
            isinstance(j, dict) and j.get("name") == name for j in jobs
        )
    except Exception:
        return False


def main() -> int:
    tok = token()
    if not tok:
        print("FAIL: no OUTBOX_TOKEN")
        return 1
    source_id = f"smoke-{int(time.time())}"
    code, resp = request(
        "POST", "/enqueue",
        {
            "channel": "smoke",
            "source_id": source_id,
            "sender": "smoke-tester",
            "received_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "text": "SMOKE TEST REQUEST: automated end-to-end check. "
                    "Reply with exactly the text SMOKE-OK and nothing else.",
            "metadata": {"chat": "smoke@test"},
            "verdict": {"outcome": "notify", "reason": "smoke", "confidence": 1.0},
        },
        tok,
    )
    if code != 201 or not resp or not resp.get("id"):
        print(f"FAIL: enqueue -> {code} {resp}")
        return 1
    event_id = resp["id"]
    job_name = f"work-{event_id[:8]}"
    print(f"enqueued {event_id} (source {source_id}); waiting for job {job_name}")

    deadline = time.time() + POLL_SECONDS
    while time.time() < deadline:
        if work_job_exists(job_name):
            print(f"PASS: work job {job_name} created (notifier fired)")
            break
        time.sleep(5)
    else:
        print(f"FAIL: work job never appeared within {POLL_SECONDS}s")
        return 1

    # Cleanup: remove the smoke job (the agent run may be mid-flight; the
    # one-shot repeat is consumed, so removing the job only stops re-fires).
    r = subprocess.run(
        ["hermes", "cron", "remove", job_name],
        capture_output=True, text=True, timeout=30,
    )
    print(f"cleanup: hermes cron remove -> exit {r.returncode}")
    # Drop the registry entry so the notifier's cleanup never flags the
    # removed smoke job as a failure.
    try:
        reg_path = Path(os.path.expanduser("~/.hermes/agent_work/jobs.json"))
        reg = json.loads(reg_path.read_text())
        if job_name in reg.get("jobs", {}):
            del reg["jobs"][job_name]
            reg_path.write_text(json.dumps(reg, indent=1))
            print("cleanup: registry entry removed")
    except Exception as exc:
        print(f"cleanup warning: registry tidy failed: {exc}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
