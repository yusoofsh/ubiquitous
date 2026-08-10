#!/usr/bin/env python3
"""Inbound notifier: every classified contact fires a Hermes work session.

Runs as a Hermes cron job (--no-agent --script --deliver telegram,discord).
Each tick drains classified events from the lighthouse outbox. The
classifier's deterministic gate already dropped pure noise (status
broadcasts, newsletters, receipts, self-sent); every remaining event is a
real contact (WhatsApp, Teams, Outlook, iCloud mail, ...) and fires a
one-shot agent cron job:

  hermes cron create '1m' "<work prompt>" --deliver telegram,discord --repeat 1

The gateway runs a full agent session with the request, works it
autonomously, and posts the result (what was done plus a draft reply) to
the monitoring chats. Nothing is sent to the contact: sending the draft
reply is the operator's single approval step. Finished jobs are removed by
later ticks; a job that never finishes (provider stall) is removed with a
note. Printing nothing = silent tick.

Secrets: OUTBOX_TOKEN from env or ~/.hermes/.env (0600, shared with the
gateway; the gateway ignores this key).
"""

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

OUTBOX_URL = os.environ.get("OUTBOX_URL", "http://100.100.100.101:8646")
ENV_FILE = os.path.expanduser("~/.hermes/.env")
STATE_FILE = os.path.expanduser("~/.hermes/thread_state.json")
JOBS_JSON = os.path.expanduser("~/.hermes/cron/jobs.json")
WORK_JOBS_FILE = os.path.expanduser("~/.hermes/agent_work/jobs.json")
WORK_CHECKOUT = os.environ.get(
    "WORKER_CHECKOUT", "/Users/yusoofsh/Developer/Playground/ubiquitous"
)
# Restricted toolset: no cronjob/discord/kanban/homeassistant so a working
# agent cannot mutate the scheduler or send platform messages behind the
# operator's back. Everything else needed for real work stays.
WORK_TOOLSETS = "terminal,file,skills,session_search,memory,context_engine,delegation,browser"
MAX_PER_TICK = int(os.environ.get("NOTIFIER_MAX_PER_TICK", "5"))
JOB_STALE_SECONDS = 7200  # a work job older than this without finishing is stalled


def load_env() -> dict:
    env = {"OUTBOX_TOKEN": os.environ.get("OUTBOX_TOKEN", "")}
    if Path(ENV_FILE).exists():
        for line in Path(ENV_FILE).read_text().splitlines():
            if line.startswith("OUTBOX_TOKEN="):
                env["OUTBOX_TOKEN"] = line.split("=", 1)[1].strip()
    return env


def outbox_request(token: str, method: str, path: str, payload: dict | None = None):
    body = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(OUTBOX_URL + path, data=body, method=method)
    req.add_header("Authorization", "Bearer " + token)
    if body:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            raw = resp.read()
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        return exc.code, None
    except Exception:
        return 0, None


def load_json(path: str, default):
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:
        return default


def save_json(path: str, value) -> None:
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as f:
        json.dump(value, f, indent=1)


def subject(event: dict) -> str:
    """The thread line: channel + text snippet, truncated."""
    lines = (event.get("text") or "").strip().splitlines()
    if not lines:
        return f"{event.get('channel', 'inbound')}: {(event.get('source_id', 'message') or 'message')[:60]}"
    if (event.get("metadata") or {}).get("conversation"):
        snippet = lines[-1][:100]
    else:
        snippet = lines[0][:100]
    return f"{event.get('channel', 'inbound')}: {snippet}"


def work_prompt(event: dict) -> str:
    return (
        "An inbound contact needs your help. Work it autonomously.\n\n"
        "WORKING DIRECTORY: consult ~/.hermes/projects-map.md first and "
        "match this request to a project (by name, keywords, or purpose). "
        "Work in that project's local directory: Playground projects live "
        "under ~/Developer/Playground/<project>, digital-solusi-grup under "
        "~/Developer/Professional/digital-solusi-grup/<project>. If nothing "
        f"matches, use {WORK_CHECKOUT}.\n\n"
        f"Channel: {event.get('channel')}  "
        f"Sender: {event.get('sender') or 'unknown'}\n"
        f"Received: {event.get('received_at') or 'unknown'}\n\n"
        f"Contact message:\n{(event.get('text') or '')[:2000]}\n\n"
        "Investigate, plan, implement, and test as the request needs. "
        "Finish with a short report: what you did, what you found, and a "
        "draft reply to the contact (in their language). The report MUST "
        "include the send target so the operator can approve sending: the "
        "channel and the exact chat JID / Teams chat id / email address "
        "this contact came from. Do NOT send any message to anyone, do NOT "
        "push branches, open PRs, merge, close issues, or change "
        "credentials. Sending the reply is the operator's call.\n\n"
        "SAFETY BOUNDARY (non-negotiable): you may run read-only diagnostics "
        "and edit local files in the checkout. Do NOT send any external "
        "messages (email, WhatsApp, Telegram, Discord, Slack), do NOT modify "
        "production systems, do NOT push branches, open PRs, or merge, and do "
        "NOT change credentials. If the request requires any of those, stop "
        "and report exactly that instead of doing it."
    )


def _set_job_toolsets(name: str) -> None:
    """Pin enabled_toolsets on the job so the working agent cannot mutate
    the scheduler or send platform messages."""
    try:
        data = json.loads(Path(JOBS_JSON).read_text())
        raw = data.get("jobs", [])
        jobs = raw.values() if isinstance(raw, dict) else raw
        for job in jobs:
            if isinstance(job, dict) and job.get("name") == name:
                job["enabled_toolsets"] = WORK_TOOLSETS.split(",")
        Path(JOBS_JSON).write_text(json.dumps(data, indent=1))
    except Exception as exc:
        print(f"job toolset pin failed: {exc}", file=sys.stderr)


def spawn_work_job(event: dict) -> str | None:
    """Fire a one-shot agent session for a contact. Returns the job name,
    or None on failure. Idempotent: an existing job for this event (e.g.
    after a crashed tick) is reused."""
    name = f"work-{event['id'][:8]}"
    try:
        data = json.loads(Path(JOBS_JSON).read_text())
        raw = data.get("jobs", [])
        jobs = raw.values() if isinstance(raw, dict) else raw
        for job in jobs:
            if isinstance(job, dict) and job.get("name") == name:
                return name  # already scheduled
    except Exception:
        pass
    cmd = [
        "hermes", "cron", "create", "1m", work_prompt(event),
        "--name", name, "--deliver", "telegram,discord", "--repeat", "1",
    ]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
    if r.returncode != 0:
        print(f"work job create failed: {r.stderr[:200]}", file=sys.stderr)
        return None
    job_id = ""
    for line in r.stdout.splitlines():
        if line.lower().startswith("created job:"):
            job_id = line.split(":", 1)[1].strip()
            break
    _set_job_toolsets(name)
    state = load_json(WORK_JOBS_FILE, {"jobs": {}})
    state["jobs"][name] = {"job_id": job_id, "created_at": time.time()}
    save_json(WORK_JOBS_FILE, state)
    return name


def cleanup_finished_jobs() -> list:
    """Remove finished or stalled work jobs; returns stalled notes."""
    state = load_json(WORK_JOBS_FILE, {"jobs": {}})
    notes = []
    for name, meta in list(state.get("jobs", {}).items()):
        # A job is finished when the scheduler recorded last_run_at.
        done = False
        try:
            data = json.loads(Path(JOBS_JSON).read_text())
            raw = data.get("jobs", [])
            jobs = raw.values() if isinstance(raw, dict) else raw
            for job in jobs:
                if isinstance(job, dict) and job.get("name") == name:
                    done = bool(job.get("last_run_at"))
                    break
        except Exception:
            pass
        stale = time.time() - meta.get("created_at", 0) > JOB_STALE_SECONDS
        if not done and not stale:
            continue
        subprocess.run(
            ["hermes", "cron", "remove", name],
            capture_output=True, text=True, timeout=30,
        )
        del state["jobs"][name]
        if stale and not done:
            notes.append(
                f"[work stalled] {name} — run hung; it will retry on the next contact"
            )
    save_json(WORK_JOBS_FILE, state)
    return notes


def tick() -> str:
    """One pass. Returns the thread message ("" = silent)."""
    env = load_env()
    token = env.get("OUTBOX_TOKEN", "")
    if not token:
        return ""
    posts = []

    # 1. Drain classified events. Every one is a real contact (noise was
    # already dropped by the classifier gate): fire a work session for it.
    for _ in range(MAX_PER_TICK):
        code, event = outbox_request(token, "GET", "/next-classified")
        if code != 200 or not event:
            break
        try:
            job = spawn_work_job(event)
        except Exception as exc:
            print(f"work job error: {exc}", file=sys.stderr)
            job = None
        if job:
            posts.append(
                f"{subject(event)} [work started] — "
                "Hermes session fired; the result will be posted here"
            )
        # ack regardless of spawn outcome
        outbox_request(token, "POST", "/ack", {"id": event["id"]})

    # 2. Dead-letter alert when the count increases.
    state = load_json(STATE_FILE, {"dead": -1})
    code, health = outbox_request(token, "GET", "/healthz")
    if code == 200 and health:
        dead = health.get("dead-lettered", 0)
        if dead > max(state.get("dead", 0), 0):
            posts.append(f"[dead-letter] {dead} events in the dead-letter queue")
        state["dead"] = dead
        save_json(STATE_FILE, state)

    # 3. Remove finished/stalled work jobs.
    posts.extend(cleanup_finished_jobs())
    return "\n\n".join(posts)


def main() -> int:
    message = tick()
    if message:
        print(message)
    return 0


if __name__ == "__main__":
    sys.exit(main())
