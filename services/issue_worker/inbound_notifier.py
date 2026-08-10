#!/usr/bin/env python3
"""Inbound notifier: deliver classified outbox events to the thread (T08).

Runs as a Hermes cron job (--no-agent --script --deliver telegram,discord).
Each tick drains one classified event from the lighthouse outbox and prints
it for delivery, using the Title [status] convention:

  <subject> [urgent] / [notify] / [needs-triage] / [advise]

Urgent, notify and needs-triage post immediately; advise items go to a
digest file flushed at 09:00 and 17:00 WIB. Dead-letter counts post an
alert when they increase. Printing nothing = silent tick.

Secrets: OUTBOX_TOKEN from env or ~/.hermes/.env (0600, shared with the
gateway; the gateway ignores this key).
"""

import json
import os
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
    text = (event.get("text") or "").strip().splitlines()
    first = (text[0] if text else "")[:100]
    if not first:
        first = event.get("source_id", "message")[:60]
    return f"{event.get('channel', 'inbound')}: {first}"


def format_event(event: dict, status: str) -> str:
    verdict = event.get("verdict") or {}
    reason = verdict.get("reason", "")
    line = f"{subject(event)} [{status}]"
    if reason:
        line += f"\n  {reason}"
    return line


def now_wib_hour() -> int:
    return int(time.strftime("%H", time.gmtime(time.time() + 7 * 3600)))


def tick() -> str:
    """One pass. Returns the thread message ("" = silent)."""
    env = load_env()
    token = env.get("OUTBOX_TOKEN", "")
    if not token:
        return ""
    out = ""

    # 1. One immediate classified event, if any.
    code, event = outbox_request(token, "GET", "/next-classified")
    if code == 200 and event:
        verdict = event.get("verdict") or {}
        outcome = verdict.get("outcome", "")
        if outcome in IMMEDIATE:
            out = format_event(event, outcome)
        elif outcome in DIGESTED:
            digest = load_json(DIGEST_FILE, {"items": []})
            digest["items"].append(format_event(event, outcome))
            save_json(DIGEST_FILE, digest)
            out = ""  # silent; flushed at digest time
        # ack after formatting regardless of delivery path
        outbox_request(token, "POST", "/ack", {"id": event["id"]})

    # 2. Digest flush at 09:00 / 17:00 WIB.
    hour = now_wib_hour()
    digest = load_json(DIGEST_FILE, {"items": []})
    if digest.get("items") and hour in (9, 17) and not digest.get("flushed", "").startswith(
        time.strftime("%Y-%m-%dT", time.gmtime(time.time() + 7 * 3600))
    ):
        out = (out + "\n\n" if out else "") + "Daily digest:\n" + "\n".join(digest["items"])
        digest = {"items": [], "flushed": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 7 * 3600))}
        save_json(DIGEST_FILE, digest)

    # 3. Dead-letter alert when the count increases.
    state = load_json(STATE_FILE, {"dead": -1})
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
