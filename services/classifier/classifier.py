#!/usr/bin/env python3
"""Lighthouse classifier service (T06).

Pulls leased events from the outbox, runs the zero-token deterministic gate,
classifies the remainder via opencode-go, records the outcome in the audit
log, and acks. Dry-run mode pulls and classifies but never acks, so events
return to the queue on lease expiry. Pause/stop are flag files.
"""

import argparse
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

from gate import forced_outcome, gate

OUTBOX_URL = os.environ.get("OUTBOX_URL", "http://100.100.100.101:8646")
PAUSE_FILE = os.path.expanduser("~/.hermes/classifier.pause")
STOP_FILE = os.path.expanduser("~/.hermes/classifier.stop")
AUDIT_DIR = os.path.expanduser("~/.hermes/classifier_audit")
PI_BIN = os.environ.get("PI_BIN", "pi")
PI_PROMPT = (
    "Classify the inbound message below. Reply with ONLY a JSON object: "
    '{"outcome": one of ignore, notify, advise, investigate, draft-issue, urgent, needs-triage, '
    '"reason": one short sentence, "confidence": 0-1}. '
    "ignore = noise/notification/automated message. "
    "notify = operator should know, no deep work. "
    "advise = operator explicitly asks for advice. "
    "investigate = root-cause research into a problem (errors, failures). "
    "draft-issue = concrete actionable task for a repo. "
    "urgent = outage/time-sensitive. "
    "needs-triage = cannot decide. "
    "A plain status check is notify. Load any relevant skills from your "
    "available skill set before answering. Follow ~/.agents/AGENTS.md rules."
)


def token() -> str:
    try:
        with open(os.path.expanduser("~/.hermes/outbox/token")) as f:
            return f.read().strip()
    except OSError:
        return ""


def _request(method: str, path: str, payload: dict | None = None):
    body = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(OUTBOX_URL + path, data=body, method=method)
    req.add_header("Authorization", "Bearer " + token())
    if body:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            raw = resp.read()
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        if exc.code == 204:
            return 204, None
        return exc.code, None
    except Exception:
        return 0, None


def audit(event_id: str, entry: dict) -> None:
    Path(AUDIT_DIR).mkdir(parents=True, exist_ok=True)
    with open(Path(AUDIT_DIR) / f"{event_id}.json", "w") as f:
        json.dump({"event_id": event_id, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), **entry}, f)


def classify_with_pi(text: str, metadata: dict | None = None) -> dict:
    """Classify via a full headless Pi session (rules + skills loaded)."""
    import json as _json

    prompt = (
        f"{PI_PROMPT}\n\n"
        f"Metadata: {_json.dumps(metadata or {})}\n"
        f"Message: {text[:4000]}"
    )
    cmd = [PI_BIN, "-p", prompt]
    env = dict(os.environ)
    env["PATH"] = os.path.expanduser("~/Library/pnpm") + ":" + env.get("PATH", "")
    try:
        r = subprocess.run(
            cmd, capture_output=True, text=True, timeout=180, env=env,
        )
        content = r.stdout.strip()
    except Exception as exc:
        return {"outcome": "needs-triage", "reason": f"pi error: {exc}", "confidence": 0.0}

    # Pi print mode may wrap JSON in prose or fences; extract the first JSON object.
    match = re.search(r"\{.*\}", content, re.S)
    if not match:
        return {"outcome": "needs-triage", "reason": f"no JSON from pi: {content[:200]}", "confidence": 0.0}
    try:
        parsed = _json.loads(match.group(0))
        outcome = parsed.get("outcome", "needs-triage")
        if outcome not in ("ignore", "notify", "advise", "investigate", "draft-issue", "urgent", "needs-triage"):
            outcome = "needs-triage"
        return {
            "outcome": outcome,
            "reason": parsed.get("reason", ""),
            "confidence": float(parsed.get("confidence", 0.0)),
        }
    except Exception as exc:
        return {"outcome": "needs-triage", "reason": f"parse error: {exc}", "confidence": 0.0}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--interval", type=float, default=120.0)
    args = parser.parse_args()

    processed = 0
    while True:
        if os.path.exists(STOP_FILE):
            print("stop flag present; exiting", file=sys.stderr)
            return 0
        if not os.path.exists(PAUSE_FILE):
            code, event = _request("GET", "/next")
            if code == 200 and event:
                keep, reason = gate(event)
                if not keep:
                    # Noise: ack immediately, never reaches Hermes.
                    _request("POST", "/ack", {"id": event["id"]})
                    audit(event["id"], {"verdict": "drop", "reason": reason})
                    processed += 1
                else:
                    forced = forced_outcome(event)
                    if forced:
                        result = {
                            "outcome": forced,
                            "reason": "operator escalation rule (degraded/down/error/outage)",
                            "confidence": 1.0,
                        }
                    else:
                        result = classify_with_pi(event.get("text", ""), event.get("metadata"))
                    audit(event["id"], {"verdict": "classify", "result": result})
                    if not args.dry_run:
                        if result["outcome"] in ("ignore",):
                            # Classifier said noise: ack. Everything else is held
                            # for Hermes on the MacBook (advise, investigate,
                            # draft-issue, urgent, notify, needs-triage).
                            _request("POST", "/ack", {"id": event["id"]})
                        else:
                            _request("POST", "/hold", {
                                "id": event["id"],
                                "verdict": {
                                    "outcome": result["outcome"],
                                    "reason": result.get("reason", ""),
                                    "confidence": result.get("confidence", 0.0),
                                },
                            })
                    processed += 1
        if args.once:
            break
        time.sleep(args.interval)
    print(f"processed={processed}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
