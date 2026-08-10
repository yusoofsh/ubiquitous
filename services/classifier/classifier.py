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
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

from gate import gate
from opencode_client import classify

OUTBOX_URL = os.environ.get("OUTBOX_URL", "http://100.100.100.101:8646")
PAUSE_FILE = os.path.expanduser("~/.hermes/classifier.pause")
STOP_FILE = os.path.expanduser("~/.hermes/classifier.stop")
AUDIT_DIR = os.path.expanduser("~/.hermes/classifier_audit")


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
                    result = classify(event.get("text", ""), event.get("metadata"))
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
