#!/usr/bin/env python3
"""Inbound notifier: deliver classified outbox events to the thread (T08).

Runs as a Hermes cron job (--no-agent --script --deliver discord).
Each tick drains one classified event from the lighthouse outbox and prints
it for delivery, using the Title [status] convention:

  <subject> [urgent] / [notify] / [needs-triage] / [advise]

Urgent, notify and needs-triage post immediately; advise items go to a
digest file flushed at 09:00 and 17:00 WIB. draft-issue verdicts create a
GitHub issue in the routed repository and add it to Project #1. Dead-letter
counts post an alert when they increase.

Work-worthy outcomes (draft-issue, investigate, urgent, advise) also spawn a
detached native agent run -- ``hermes chat -q -Q --safe-mode`` -- whose
streaming output (reasoning, session id, final response) lands in
~/.hermes/agent_work/<event>.out. Later ticks post finished runs to the
thread; the session id lets the operator resume/steer with
``hermes chat --resume <id>``. Printing nothing = silent tick.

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
DIGEST_FILE = os.path.expanduser("~/.hermes/thread_digest.json")
STATE_FILE = os.path.expanduser("~/.hermes/thread_state.json")

IMMEDIATE = {"urgent", "notify", "needs-triage"}
DIGESTED = {"advise", "investigate"}
MAX_PER_TICK = int(os.environ.get("NOTIFIER_MAX_PER_TICK", "5"))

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
PROJECT_NUMBER = os.environ.get("PROJECT_NUMBER", "1")
PROJECT_OWNER = os.environ.get("PROJECT_OWNER", "yusoofsh")
WORK_DIR = os.path.expanduser("~/.hermes/agent_work")
WORK_CHECKOUT = os.environ.get(
    "WORKER_CHECKOUT", "/Users/yusoofsh/Developer/Playground/ubiquitous"
)
WORK_OUTCOMES = {"draft-issue", "investigate", "urgent", "advise"}
WORK_STALE_SECONDS = 600  # file silence this long without a session id => failure
# Restricted toolset: no cronjob/discord/kanban/homeassistant so a working
# agent cannot mutate the scheduler or send platform messages behind the
# operator's back. Everything else needed for real work stays.
WORK_TOOLSETS = "terminal,file,skills,session_search,memory,context_engine,delegation,browser"
HERMES_BIN = os.environ.get(
    "HERMES_BIN",
    "/Users/yusoofsh/.hermes/hermes-agent/venv/bin/python "
    "/Users/yusoofsh/.hermes/hermes-agent/hermes",
)


def work_prompt(event: dict) -> str:
    verdict = event.get("verdict") or {}
    return (
        "A classified inbound request needs work. Work on it end to end in the "
        f"checkout {WORK_CHECKOUT}.\n\n"
        f"Title: {subject(event)}\n"
        f"Channel: {event.get('channel')}  "
        f"Sender: {event.get('sender') or 'unknown'}\n"
        f"Outcome: {verdict.get('outcome')} "
        f"(confidence {verdict.get('confidence', 0):.2f})\n"
        f"Reason: {verdict.get('reason') or ''}\n\n"
        f"Request:\n{(event.get('text') or '')[:2000]}\n\n"
        "Investigate, plan, implement, and test. Do NOT close any issue, push "
        "branches, open PRs, or merge. Report a summary of what you found or "
        "changed and how it was verified.\n\n"
        "SAFETY BOUNDARY (non-negotiable): you may run read-only diagnostics "
        "and edit local files in the checkout. Do NOT send any external "
        "messages (email, WhatsApp, Telegram, Discord, Slack), do NOT modify "
        "production systems, do NOT push branches, open PRs, or merge, and do "
        "NOT change credentials. If the request requires any of those, stop "
        "and report exactly that instead of doing it."
    )


def spawn_agent_work(event: dict) -> bool:
    """Start a detached `hermes chat -q` run for a work-worthy event.

    Output streams to ~/.hermes/agent_work/<event_id>.out (the reasoning box
    and session id appear as the run progresses). Returns False when a file
    already exists for this event (already spawned).
    """
    Path(WORK_DIR).mkdir(parents=True, exist_ok=True)
    out = Path(WORK_DIR) / f"{event['id']}.out"
    if out.exists():
        return False
    cmd = HERMES_BIN.split()[:1] + ["-u"] + HERMES_BIN.split()[1:] + [
        "chat", "-q", work_prompt(event),
        "-Q", "--safe-mode", "--in", WORK_CHECKOUT, "-t", WORK_TOOLSETS,
    ]
    with open(out, "w") as f:
        try:
            subprocess.Popen(
                cmd, stdout=f, stderr=subprocess.STDOUT, start_new_session=True,
            )
        except Exception as exc:
            print(f"agent work spawn failed: {exc}", file=sys.stderr)
            return False
    return True


def extract_work_result(path: Path) -> str:
    """Session id + final response from a finished -q run."""
    text = path.read_text(errors="replace")
    marker = "session_id:"
    if marker in text:
        tail = text.split(marker, 1)[1]
        lines = tail.splitlines()
        sid = (lines[0] if lines else "").strip()
        response = "\n".join(lines[1:]).strip()
        return f"session {sid}\n{response}" if response else f"session {sid}"
    return text.strip()[-1500:]


def post_completed_work() -> list:
    """Post finished agent runs and move them out of the work dir."""
    posts = []
    now = time.time()
    for path in sorted(Path(WORK_DIR).glob("*.out")):
        try:
            age = now - path.stat().st_mtime
        except OSError:
            continue
        text = path.read_text(errors="replace")
        done = "session_id:" in text
        stale = age > WORK_STALE_SECONDS
        if not done and not stale:
            continue
        result = extract_work_result(path)
        if not result:
            path.unlink(missing_ok=True)
            continue
        suffix = ".done" if done else ".failed"
        posts.append(f"[agent work] {path.stem}\n{result[:1800]}")
        path.rename(path.with_suffix(suffix))
    return posts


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
    # For buffered conversations the final message carries the intent
    # ("mas" / "minta tolong cek" / "kapan jadwal maintenance electgo ya" ->
    # the last line is the actual request); standalone messages use the
    # first line as before.
    if (event.get("metadata") or {}).get("conversation"):
        snippet = lines[-1][:100]
    else:
        snippet = lines[0][:100]
    return f"{event.get('channel', 'inbound')}: {snippet}"


def format_event(event: dict, status: str) -> str:
    verdict = event.get("verdict") or {}
    reason = verdict.get("reason", "")
    line = f"{subject(event)} [{status}]"
    if reason:
        line += f"\n  {reason}"
    return line


def route_repo(event: dict) -> str:
    """Pick the repository from keywords in the subject and metadata."""
    text = f"{event.get('text') or ''} {json.dumps(event.get('metadata') or {})}".lower()
    for repo, keywords in ROUTING:
        if any(k in text for k in keywords):
            return repo
    return FALLBACK_REPO


def create_issue(event: dict, repo: str) -> str | None:
    """Create the issue from a draft-issue verdict. Returns the URL or None."""
    # Ensure the routing label exists in the target repo (idempotent).
    subprocess.run(
        ["gh", "label", "create", "inbound-classified",
         "--repo", repo, "--color", "1D76DB",
         "--description", "Auto-created from classified inbound request",
         "--force"],
        capture_output=True, text=True, timeout=60,
    )
    verdict = event.get("verdict") or {}
    lines = (event.get("text") or "").strip().splitlines() or [""]
    if (event.get("metadata") or {}).get("conversation"):
        snippet = lines[-1][:80]
    else:
        snippet = lines[0][:80]
    title = snippet or f"{event.get('channel', 'inbound')} request"
    body = (
        f"Auto-classified inbound request ({verdict.get('outcome')}).\n\n"
        f"- channel: {event.get('channel')}\n"
        f"- source: {event.get('source_id')}\n"
        f"- sender: {event.get('sender') or 'unknown'}\n"
        f"- received: {event.get('received_at') or 'unknown'}\n"
        f"- classifier: {verdict.get('outcome')} "
        f"(confidence {verdict.get('confidence', 0):.2f})\n"
        f"- reason: {verdict.get('reason') or ''}\n\n"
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


def add_to_project(issue_url: str) -> bool:
    # GitHub can be briefly inconsistent right after issue creation; retry.
    for attempt in range(3):
        r = subprocess.run(
            ["gh", "project", "item-add", PROJECT_NUMBER, "--owner", PROJECT_OWNER,
             "--url", issue_url],
            capture_output=True, text=True, timeout=60,
        )
        if r.returncode == 0:
            return True
        time.sleep(2 * (attempt + 1))
    print(f"project add failed after retries: {r.stderr[:200]}", file=sys.stderr)
    return False


def now_wib_hour() -> int:
    return int(time.strftime("%H", time.gmtime(time.time() + 7 * 3600)))


def tick() -> str:
    """One pass. Returns the thread message ("" = silent)."""
    env = load_env()
    token = env.get("OUTBOX_TOKEN", "")
    if not token:
        return ""
    out = ""

    # 1. Drain up to MAX_PER_TICK classified events. Multiple thread posts
    # are joined with a blank line; draft-issue posts print their issue URL.
    posts = []
    for _ in range(MAX_PER_TICK):
        code, event = outbox_request(token, "GET", "/next-classified")
        if code != 200 or not event:
            break
        verdict = event.get("verdict") or {}
        outcome = verdict.get("outcome", "")
        if outcome in IMMEDIATE:
            posts.append(format_event(event, outcome))
        elif outcome in DIGESTED:
            digest = load_json(DIGEST_FILE, {"items": []})
            digest["items"].append(format_event(event, outcome))
            save_json(DIGEST_FILE, digest)
        elif outcome == "draft-issue":
            repo = route_repo(event)
            url = create_issue(event, repo)
            if url:
                if not add_to_project(url):
                    # Self-heal: remember it and retry on later ticks.
                    state = load_json(STATE_FILE, {"dead": -1})
                    state.setdefault("pending_project", []).append(url)
                    save_json(STATE_FILE, state)
                posts.append(f"{subject(event)} [draft-issue] -> {url}")
            else:
                posts.append(format_event(event, outcome))
        # Native worker: work-worthy outcomes spawn a detached agent run;
        # its result is posted by post_completed_work() on a later tick.
        if outcome in WORK_OUTCOMES:
            spawn_agent_work(event)
        # ack after formatting regardless of delivery path
        outbox_request(token, "POST", "/ack", {"id": event["id"]})
    if posts:
        posts.extend(post_completed_work())
        out = "\n\n".join(posts)
    else:
        completed = post_completed_work()
        if completed:
            out = "\n\n".join(completed)

    # 2. Digest flush at 09:00 / 17:00 WIB.
    hour = now_wib_hour()
    digest = load_json(DIGEST_FILE, {"items": []})
    if digest.get("items") and hour in (9, 17) and not digest.get("flushed", "").startswith(
        time.strftime("%Y-%m-%dT", time.gmtime(time.time() + 7 * 3600))
    ):
        out = (out + "\n\n" if out else "") + "Daily digest:\n" + "\n".join(digest["items"])
        digest = {"items": [], "flushed": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 7 * 3600))}
        save_json(DIGEST_FILE, digest)

    # 3. Project self-heal: retry pending project adds from earlier ticks.
    state = load_json(STATE_FILE, {"dead": -1})
    pending = state.get("pending_project", [])
    if pending:
        kept = []
        for url in pending:
            if not add_to_project(url):
                kept.append(url)
        state["pending_project"] = kept
        save_json(STATE_FILE, state)

    # 4. Dead-letter alert when the count increases.
    code, health = outbox_request(token, "GET", "/healthz")
    if code == 200 and health:
        dead = health.get("dead-lettered", 0)
        if dead > max(state.get("dead", 0), 0):
            out = (out + "\n\n" if out else "") + f"[dead-letter] {dead} events in the dead-letter queue"
        state["dead"] = dead
        save_json(STATE_FILE, state)

    return out


def main() -> int:
    message = tick()
    if message:
        print(message)
    return 0


if __name__ == "__main__":
    sys.exit(main())
