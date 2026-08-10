#!/usr/bin/env python3
"""MacBook puller: outbox classified events -> Hermes local webhook (T08).

Runs on yusoofs-macbook via launchd. Pulls events in "classified" state from
the lighthouse outbox and POSTs them to the local Hermes gateway webhook route,
which delivers to Telegram/Discord with Hermes' own credentials. Acks the
outbox event only after Hermes accepts the POST.

Secrets: OUTBOX_TOKEN (bearer) and HERMES_WEBHOOK_SECRET, either as env vars
or from ~/.hermes/.env (0600, shared with the Hermes gateway; the gateway
ignores these two keys).

T09 behavior: a verdict of draft-issue auto-creates a GitHub issue in
yusoofsh/ubiquitous (personal-repo auto-create, no preview, per operator
decision 2026-08-10). Client-org repos stay approval-gated and are not part
of this auto path. All other verdicts go to Hermes for Telegram delivery.
"""

import argparse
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
HERMES_WEBHOOK_URL = os.environ.get(
    "HERMES_WEBHOOK_URL", "http://127.0.0.1:8644/webhooks/inbound-classified"
)
AUTO_ISSUE_REPO = os.environ.get("AUTO_ISSUE_REPO", "yusoofsh/ubiquitous")
AUTO_ISSUE_LABEL = os.environ.get("AUTO_ISSUE_LABEL", "inbound-classified")
ENV_FILE = os.path.expanduser("~/.hermes/.env")
HEARTBEAT_FILE = os.path.expanduser("~/.hermes/hermes_pull.heartbeat")


def load_env() -> dict:
    env = {
        "OUTBOX_TOKEN": os.environ.get("OUTBOX_TOKEN", ""),
        "HERMES_WEBHOOK_SECRET": os.environ.get("HERMES_WEBHOOK_SECRET", ""),
    }
    if Path(ENV_FILE).exists():
        for line in Path(ENV_FILE).read_text().splitlines():
            if "=" in line and not line.startswith("#"):
                k, v = line.split("=", 1)
                key = k.strip()
                if key in env:
                    env[key] = v.strip()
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


def post_to_hermes(secret: str, event: dict) -> bool:
    """POST the classified event to the local Hermes webhook route."""
    body = json.dumps(event).encode("utf-8")
    sig = "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    req = urllib.request.Request(HERMES_WEBHOOK_URL, data=body, method="POST")
    req.add_header("Content-Type", "application/json")
    req.add_header("X-Hub-Signature-256", sig)
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            resp.read()
            return 200 <= resp.status < 300
    except Exception:
        return False


def create_issue(event: dict) -> bool:
    """Auto-create a GitHub issue for a draft-issue verdict (personal repo)."""
    verdict = event.get("verdict") or {}
    text = event.get("text") or ""
    first_line = (text.strip().splitlines() or [""])[0]
    title = first_line[:80] or f"{event.get('channel', 'inbound')} request"
    body = (
        f"Auto-classified inbound request (draft-issue).\n\n"
        f"- channel: {event.get('channel')}\n"
        f"- source: {event.get('source_id')}\n"
        f"- sender: {event.get('sender') or 'unknown'}\n"
        f"- received: {event.get('received_at') or 'unknown'}\n"
        f"- classifier: {verdict.get('outcome')} "
        f"(confidence {verdict.get('confidence', 0):.2f})\n"
        f"- reason: {verdict.get('reason') or ''}\n\n"
        f"## Request\n\n{text[:2000]}\n"
    )
    cmd = [
        "gh", "issue", "create",
        "--repo", AUTO_ISSUE_REPO,
        "--title", title,
        "--body", body,
        "--label", AUTO_ISSUE_LABEL,
    ]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        if r.returncode != 0:
            print(f"issue create failed: {r.stderr[:200]}", file=sys.stderr)
        return r.returncode == 0
    except Exception as exc:
        print(f"issue create error: {exc}", file=sys.stderr)
        return False


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--interval", type=float, default=120.0)
    args = parser.parse_args()

    env = load_env()
    token = env.get("OUTBOX_TOKEN", "")
    secret = env.get("HERMES_WEBHOOK_SECRET", "")
    if args.dry_run:
        print(f"[dry-run] outbox_token={'<set>' if token else 'missing'} "
              f"hermes_secret={'<set>' if secret else 'missing'}")

    pulled = 0
    while True:
        code, event = outbox_request(token, "GET", "/next-classified")
        if code == 200 and event:
            if args.dry_run:
                verdict = event.get("verdict") or {}
                dest = "issue" if verdict.get("outcome") == "draft-issue" else "hermes"
                print(f"[dry-run] would deliver {event['id'][:8]} "
                      f"channel={event['channel']} via={dest} "
                      f"outcome={verdict.get('outcome')} "
                      f"text={event.get('text', '')[:60]!r}")
                pulled += 1
            else:
                verdict = event.get("verdict") or {}
                delivered = False
                if verdict.get("outcome") == "draft-issue":
                    delivered = create_issue(event)
                else:
                    delivered = post_to_hermes(secret, event)
                if delivered:
                    outbox_request(token, "POST", "/ack", {"id": event["id"]})
                    pulled += 1
        elif code == 204:
            pass  # queue empty, normal
        else:
            print(f"pull failed: code={code}", file=sys.stderr)

        if args.once:
            break
        time.sleep(args.interval)

    Path(HEARTBEAT_FILE).parent.mkdir(parents=True, exist_ok=True)
    Path(HEARTBEAT_FILE).write_text(time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
    print(f"delivered={pulled}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
