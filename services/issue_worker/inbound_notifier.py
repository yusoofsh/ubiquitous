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
reply is the operator's single approval step, gated by an approval code
(hmac-sha256 of the source id with the outbox token) that the report must
carry and send_reply.py verifies. At most MAX_CONCURRENT_WORK sessions run
at once; overflow events are queued in ~/.hermes/agent_work/queue.json and
fired on later ticks. A session that never finishes inside
WORK_STALL_SECONDS is killed and re-fired as work-<id>-r<N> until
MAX_WORK_ATTEMPTS, then failed. Finished jobs are removed by later ticks.
Printing nothing = silent tick.

Secrets: OUTBOX_TOKEN from env or ~/.hermes/.env (0600, shared with the
gateway; the gateway ignores this key).
"""

import hashlib
import hmac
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
LIGHTHOUSE = os.environ.get("LIGHTHOUSE_SSH", "yusoofs-lighthouse")
QUEUE_FILE = os.path.expanduser("~/.hermes/agent_work/queue.json")
MAX_CONCURRENT_WORK = int(os.environ.get("MAX_CONCURRENT_WORK", "3"))
WORK_STALL_SECONDS = int(os.environ.get("WORK_STALL_SECONDS", "1800"))
MAX_WORK_ATTEMPTS = int(os.environ.get("MAX_WORK_ATTEMPTS", "2"))
WORK_ISSUES = os.environ.get("WORK_ISSUES", "0")

# Keyword routing for WORK_ISSUES=1 GitHub issue creation (restored from
# the pre-session notifier history).
ROUTING = [
    ("dsgid/electgo", ("electgo",)),
    ("dsgid/electgo", ("etools", "chatbot")),
    ("ydsf-alfalah/qurban-native", ("qurban",)),
    ("ydsf-alfalah/website", ("ydsf", "alfalah")),
    ("Nasari-Development/nadi-admin", ("nadi", "admin")),
    ("Nasari-Development/nadi-backend", ("nadi", "backend")),
    ("Nasari-Development/nadi-new", ("nadi",)),
    ("Nasari-Development/news-collab-coop", ("nasari", "collab", "coop")),
]
FALLBACK_REPO = "yusoofsh/ubiquitous"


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


def work_prompt(event: dict, code: str = "") -> str:
    prompt = (
        "An inbound contact needs your help. Work it autonomously.\n\n"
        "WORKING DIRECTORY: consult ~/.hermes/projects-map.md first and "
        "match this request to a project (by name, keywords, or purpose). "
        "Work in that project's local directory: Playground projects live "
        "under ~/Developer/Playground/<project>, digital-solusi-grup under "
        "~/Developer/Professional/digital-solusi-grup/<project>. If nothing "
        f"matches, use {WORK_CHECKOUT}.\n\n"
        f"Channel: {event.get('channel')}  "
        f"Sender: {event.get('sender') or 'unknown'}\n"
        f"Send target: {send_target(event) or 'unknown'}\n"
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
    if code:
        prompt += (
            f"\n\nAPPROVAL CODE: {code}. Include this code AND the source id "
            f"({event.get('source_id')}) in your report — the operator needs "
            "both to approve sending."
        )
    return prompt


def approval_code(secret: str, source_id: str) -> str:
    """Send-gate code: hmac-sha256(secret, source_id), first 6 hex chars."""
    return hmac.new(secret.encode(), source_id.encode(), hashlib.sha256).hexdigest()[:6]


def send_target(event: dict) -> str:
    """The address replies go to, from event metadata (chat for wacli,
    chat_id for m365-teams, sender email for himalaya/m365-mail)."""
    channel = event.get("channel", "")
    meta = event.get("metadata") or {}
    if channel == "wacli":
        return meta.get("chat") or ""
    if channel == "m365-teams":
        return meta.get("chat_id") or ""
    if channel in ("himalaya", "m365-mail"):
        return event.get("sender") or meta.get("sender") or ""
    return meta.get("chat") or meta.get("chat_id") or event.get("sender") or ""


def work_job_name(event: dict, retry: int = 0) -> str:
    """Cron job name for an event: work-<event8>[-r<retry>]."""
    base = f"work-{event['id'][:8]}"
    return base if retry == 0 else f"{base}-r{retry}"


def start_post(event: dict) -> str:
    """[work started] line carrying source id, channel, and send target."""
    source = event.get("source_id") or event.get("id", "")
    target = send_target(event) or "unknown"
    return (
        f"{subject(event)} [work started] — source {source} · target {target} · "
        "Hermes session fired; the result will be posted here"
    )


def load_queue() -> dict:
    return load_json(QUEUE_FILE, {"events": []})


def save_queue(queue: dict) -> None:
    save_json(QUEUE_FILE, queue)


def enqueue_event(event: dict) -> None:
    """Persist a full event for a later tick (concurrency cap reached)."""
    queue = load_queue()
    queue.setdefault("events", []).append(event)
    save_queue(queue)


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


def _cron_jobs() -> dict:
    """Map cron job name -> job record from ~/.hermes/cron/jobs.json
    (list- or dict-shaped)."""
    try:
        data = json.loads(Path(JOBS_JSON).read_text())
        raw = data.get("jobs", [])
        items = raw.values() if isinstance(raw, dict) else raw
        return {j.get("name"): j for j in items if isinstance(j, dict) and j.get("name")}
    except Exception:
        return {}


def active_work_count() -> int:
    """Concurrent work in flight: registry entries whose cron job exists
    without last_run_at and is younger than WORK_STALL_SECONDS."""
    state = load_json(WORK_JOBS_FILE, {"jobs": {}})
    jobs = state.get("jobs", {})
    if isinstance(jobs, list):  # tolerate a list-shaped registry
        jobs = {j.get("name"): j for j in jobs if isinstance(j, dict) and j.get("name")}
    cron = _cron_jobs()
    now = time.time()
    count = 0
    for name, meta in jobs.items():
        if not isinstance(meta, dict):
            continue
        job = cron.get(meta.get("job_name") or name)
        if not job or job.get("last_run_at"):
            continue
        if now - meta.get("created_at", 0) > WORK_STALL_SECONDS:
            continue
        count += 1
    return count


def _fire_job(name: str, prompt: str) -> str | None:
    """Create a one-shot agent cron job; returns the job id or None."""
    cmd = [
        "hermes", "cron", "create", "1m", prompt,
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
    return job_id


def _register_job(name: str, job_id: str, retry: int, event: dict) -> None:
    """Track a job in the registry; keeps created_at when the entry already
    exists (crashed-tick reuse must not extend the stall window)."""
    state = load_json(WORK_JOBS_FILE, {"jobs": {}})
    jobs = state.setdefault("jobs", {})
    if name in jobs and isinstance(jobs[name], dict):
        jobs[name].update({"job_id": job_id, "job_name": name, "attempts": retry})
    else:
        jobs[name] = {
            "job_id": job_id,
            "job_name": name,
            "created_at": time.time(),
            "attempts": retry,
            "event": event,
        }
    save_json(WORK_JOBS_FILE, state)


def spawn_work_job(event: dict, code: str = "", retry: int = 0) -> str | None:
    """Fire a one-shot agent session for a contact. Returns the job name,
    or None on failure. Idempotent: an existing job for this event (e.g.
    after a crashed tick) is reused. The registry entry stores the event
    payload so a stalled run can be re-fired with the same prompt."""
    name = work_job_name(event, retry)
    cron = _cron_jobs()
    if name in cron:
        # Already scheduled; make sure the registry tracks it.
        _register_job(name, cron[name].get("id") or "", retry, event)
        return name
    job_id = _fire_job(name, work_prompt(event, code))
    if not job_id:
        return None
    _register_job(name, job_id, retry, event)
    return name


def fire_event(event: dict, code: str, retry: int = 0) -> str | None:
    """Spawn the work job; with WORK_ISSUES=1 also file a GitHub issue the
    first time the event is scheduled. Returns the job name or None."""
    name = work_job_name(event, retry)
    already = name in _cron_jobs()
    spawned = spawn_work_job(event, code, retry)
    if spawned and not already and retry == 0 and WORK_ISSUES == "1":
        try:
            create_issue(event, route_repo(event))
        except Exception as exc:
            print(f"issue create error: {exc}", file=sys.stderr)
    return spawned


def fire_queued_events(token: str) -> list:
    """Fire queued events (oldest first) while capacity allows, removing the
    fired ones from the queue. Returns [work started] posts."""
    queue = load_queue()
    events = queue.get("events", [])
    if not events:
        return []
    posts = []
    kept = []
    for event in events:
        if active_work_count() >= MAX_CONCURRENT_WORK:
            kept.append(event)
            continue
        try:
            code = approval_code(token, event.get("source_id") or "")
            if fire_event(event, code):
                posts.append(start_post(event))
                continue
        except Exception as exc:
            print(f"work job error: {exc}", file=sys.stderr)
        kept.append(event)  # transient failure: retry on a later tick
    save_queue({"events": kept})
    return posts


def kill_job_session(job_id: str) -> None:
    """Kill the hung session process(es) whose command line contains the
    job id (SIGTERM, then SIGKILL if still alive after 2s)."""
    if not job_id:
        return
    try:
        r = subprocess.run(["ps", "aux"], capture_output=True, text=True, timeout=10)
    except Exception:
        return
    pids = []
    for line in r.stdout.splitlines():
        if job_id not in line:
            continue
        parts = line.split()
        if len(parts) < 2 or not parts[1].isdigit():
            continue
        pid = int(parts[1])
        if pid != os.getpid():
            pids.append(pid)
    for pid in pids:
        try:
            os.kill(pid, 15)
        except (ProcessLookupError, PermissionError):
            pass
    time.sleep(2)
    for pid in pids:
        try:
            os.kill(pid, 0)
        except (ProcessLookupError, PermissionError):
            continue  # gone (or not ours)
        try:
            os.kill(pid, 9)
        except (ProcessLookupError, PermissionError):
            pass


def cleanup_finished_jobs(token: str = "") -> list:
    """Remove finished work jobs; stall-retry or fail hung ones; returns
    the posts announcing retries/failures."""
    state = load_json(WORK_JOBS_FILE, {"jobs": {}})
    if isinstance(state.get("jobs"), list):  # tolerate a list-shaped registry
        state["jobs"] = {
            j.get("name"): j for j in state["jobs"]
            if isinstance(j, dict) and j.get("name")
        }
    notes = []
    cron = _cron_jobs()
    for name, meta in list(state.get("jobs", {}).items()):
        if not isinstance(meta, dict):
            continue
        job_name = meta.get("job_name") or name
        job = cron.get(job_name)
        done = bool(job and job.get("last_run_at"))
        if "event" not in meta:
            # Old-format entry (no event payload): original cleanup.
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
            continue
        if done:
            subprocess.run(
                ["hermes", "cron", "remove", job_name],
                capture_output=True, text=True, timeout=30,
            )
            del state["jobs"][name]
            continue
        if time.time() - meta.get("created_at", 0) <= WORK_STALL_SECONDS:
            continue  # still within the stall window
        attempts = int(meta.get("attempts", 0) or 0)
        if attempts < MAX_WORK_ATTEMPTS:
            retry = attempts + 1
            kill_job_session(meta.get("job_id", ""))
            retry_name = work_job_name(meta["event"], retry)
            if retry_name in cron:
                job_id = cron[retry_name].get("id") or meta.get("job_id", "")
            else:
                event = meta["event"]
                code = approval_code(token, event.get("source_id") or "")
                job_id = _fire_job(retry_name, work_prompt(event, code))
            if job_id:
                meta.update({
                    "job_id": job_id,
                    "job_name": retry_name,
                    "created_at": time.time(),
                    "attempts": retry,
                })
                notes.append(
                    f"[work stalled] {subject(meta['event'])} — "
                    f"auto-retrying (attempt {retry}/{MAX_WORK_ATTEMPTS})"
                )
            else:
                # Re-fire failed; retry again on a later tick.
                meta["created_at"] = time.time()
        else:
            subprocess.run(
                ["hermes", "cron", "remove", job_name],
                capture_output=True, text=True, timeout=30,
            )
            del state["jobs"][name]
            notes.append(
                f"[work failed] {subject(meta['event'])} — "
                f"retry exhausted after {MAX_WORK_ATTEMPTS} attempts"
            )
    save_json(WORK_JOBS_FILE, state)
    return notes


def route_repo(event: dict) -> str:
    """Pick the repository from keywords in the text and metadata."""
    text = f"{event.get('text') or ''} {json.dumps(event.get('metadata') or {})}".lower()
    for repo, keywords in ROUTING:
        if any(k in text for k in keywords):
            return repo
    return FALLBACK_REPO


def service_health_alerts() -> list:
    """Alert when the WhatsApp link (wacli-sync) flips to inactive.
    It has silently died twice; the alert fires on the state change."""
    state = load_json(STATE_FILE, {"dead": -1})
    try:
        r = subprocess.run(
            ["ssh", "-p", "234", "-o", "BatchMode=yes",
             "-o", "ConnectTimeout=8", LIGHTHOUSE,
             "XDG_RUNTIME_DIR=/run/user/$(id -u) "
             "DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/$(id -u)/bus "
             "systemctl --user is-active wacli-sync"],
            capture_output=True, text=True, timeout=25,
        )
        active = r.stdout.strip() == "active"
    except Exception:
        return []  # ssh hiccup: stay silent, retry next tick
    prev = state.get("wacli_sync_active")
    state["wacli_sync_active"] = active
    save_json(STATE_FILE, state)
    if prev is True and not active:
        return ["[alert] wacli-sync INACTIVE — WhatsApp link down on "
                "yusoofs-lighthouse"]
    return []


def create_issue(event: dict, repo: str) -> str | None:
    """Create a GitHub issue for the classified event. Returns the URL or
    None. Used when WORK_ISSUES=1."""
    # Ensure the routing label exists in the target repo (idempotent).
    subprocess.run(
        ["gh", "label", "create", "inbound-classified",
         "--repo", repo, "--color", "1D76DB",
         "--description", "Auto-created from classified inbound request",
         "--force"],
        capture_output=True, text=True, timeout=60,
    )
    lines = (event.get("text") or "").strip().splitlines() or [""]
    title = lines[0][:80] or f"{event.get('channel', 'inbound')} request"
    body = (
        "Auto-classified inbound request.\n\n"
        f"- channel: {event.get('channel')}\n"
        f"- source: {event.get('source_id')}\n"
        f"- sender: {event.get('sender') or 'unknown'}\n"
        f"- received: {event.get('received_at') or 'unknown'}\n\n"
        f"## Request\n\n{(event.get('text') or '')[:2000]}\n"
    )
    cmd = [
        "gh", "issue", "create",
        "--repo", repo,
        "--title", title,
        "--body", body,
        "--label", "inbound-classified",
    ]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        if r.returncode != 0:
            print(f"issue create failed ({repo}): {r.stderr[:200]}", file=sys.stderr)
            return None
        return r.stdout.strip()
    except Exception as exc:
        print(f"issue create error: {exc}", file=sys.stderr)
        return None


def tick() -> str:
    """One pass. Returns the thread message ("" = silent)."""
    env = load_env()
    token = env.get("OUTBOX_TOKEN", "")
    if not token:
        return ""
    posts = []

    # 1. Drain classified events. Every one is a real contact (noise was
    # already dropped by the classifier gate): fire a work session for it,
    # or queue it when the concurrency cap is reached. Ack what was handed
    # off (spawned or queued); a failed spawn fails the event so the outbox
    # requeues it (bounded attempts, then dead-letter alert).
    for _ in range(MAX_PER_TICK):
        code, event = outbox_request(token, "GET", "/next-classified")
        if code != 200 or not event:
            break
        try:
            if active_work_count() >= MAX_CONCURRENT_WORK:
                enqueue_event(event)
                outbox_request(token, "POST", "/ack", {"id": event["id"]})
                continue
            event_code = approval_code(token, event.get("source_id") or "")
            job = fire_event(event, event_code)
            if job:
                posts.append(start_post(event))
                outbox_request(token, "POST", "/ack", {"id": event["id"]})
            else:
                outbox_request(token, "POST", "/fail", {"id": event["id"]})
        except Exception as exc:
            print(f"work job error: {exc}", file=sys.stderr)
            outbox_request(token, "POST", "/fail", {"id": event["id"]})

    # 2. Fire queued events (oldest first) while capacity allows.
    posts.extend(fire_queued_events(token))

    # 3. Dead-letter alert when the count increases.
    state = load_json(STATE_FILE, {"dead": -1})
    code, health = outbox_request(token, "GET", "/healthz")
    if code == 200 and health:
        dead = health.get("dead-lettered", 0)
        if dead > max(state.get("dead", 0), 0):
            posts.append(f"[dead-letter] {dead} events in the dead-letter queue")
        state["dead"] = dead
        save_json(STATE_FILE, state)

    # 4. Remove finished/stalled work jobs; stall-retry hung ones.
    posts.extend(cleanup_finished_jobs(token))
    # 5. Service health alerts (wacli-sync flips to inactive).
    posts.extend(service_health_alerts())
    return "\n\n".join(posts)


def main() -> int:
    message = tick()
    if message:
        print(message)
    return 0


if __name__ == "__main__":
    sys.exit(main())
