#!/usr/bin/env python3
"""Lighthouse classifier service (T06 + T09 conversation buffer).

Each tick drains every queued event from the outbox, runs the zero-token
deterministic gate, and routes the survivors:

  - events with no conversation identity (emails) classify immediately
    via a headless Pi session (rules + skills loaded);
  - events with a chat/thread identity accumulate in the conversation
    buffer until the intent settles (idle / size / age / escalation),
    then the joined transcript is classified ONCE and emitted as a single
    classified event, so multi-message intents produce one verdict and one
    issue instead of scattered posts or duplicates.

Noise never reaches the model (gate drops it first). Dry-run mode pulls and
classifies but never acks, consumes, holds, or writes the buffer file.
Pause/stop are flag files.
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

from conv_buf import ConvBuf, conv_key, joined_text, stable_source_id
from gate import forced_outcome, gate

OUTBOX_URL = os.environ.get("OUTBOX_URL", "http://100.100.100.101:8646")
PAUSE_FILE = os.path.expanduser("~/.hermes/classifier.pause")
STOP_FILE = os.path.expanduser("~/.hermes/classifier.stop")
AUDIT_DIR = os.path.expanduser("~/.hermes/classifier_audit")
CONV_BUF_PATH = os.path.expanduser("~/.hermes/conv_buf.json")
PI_BIN = os.environ.get("PI_BIN", "pi")
MAX_DRAIN = int(os.environ.get("CLASSIFIER_MAX_DRAIN", "50"))
MAX_CLASSIFY_PER_TICK = int(os.environ.get("CLASSIFIER_MAX_CLASSIFY", "3"))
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


def drain_events() -> list:
    """Claim up to MAX_DRAIN queued events (oldest first)."""
    events = []
    for _ in range(MAX_DRAIN):
        code, event = _request("GET", "/next")
        if code != 200 or not event:
            break
        events.append(event)
    return events


def classify_one(event: dict, dry_run: bool) -> dict:
    """Single-message path (no conversation identity). Returns the verdict."""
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
    if not dry_run:
        if result["outcome"] == "ignore":
            # Classifier said noise: ack. Everything else is held for Hermes
            # on the MacBook (advise, investigate, draft-issue, urgent,
            # notify, needs-triage).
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
    return result


def flush_conversation(buf: ConvBuf, key: str, dry_run: bool) -> dict | None:
    """Classify one buffered conversation and emit a single classified event.

    Returns the verdict, or None when the conversation was absent. The
    buffered outbox events are consumed (acked) only after the joined
    transcript is durably enqueued (or dropped as ignore).
    """
    entry = buf.flush(key)
    if entry is None:
        return None
    text = joined_text(entry)
    forced = forced_outcome({"text": text})
    if forced:
        result = {
            "outcome": forced,
            "reason": "operator escalation rule (degraded/down/error/outage)",
            "confidence": 1.0,
        }
    else:
        result = classify_with_pi(text, entry.get("metadata"))
    ids = [m.get("id") for m in entry.get("messages", []) if m.get("id")]
    audit(f"conv:{key}", {
        "verdict": "flush",
        "key": key,
        "messages": len(ids),
        "result": result,
    })
    if dry_run:
        print(f"[dry-run] would flush {key} messages={len(ids)} "
              f"outcome={result['outcome']}")
        return result
    if result["outcome"] == "ignore":
        # The whole conversation was noise: consume the buffered events.
        for event_id in ids:
            _request("POST", "/consume", {"id": event_id})
        return result
    # One classified event carrying the full transcript. A 409 means a
    # crash-after-enqueue re-flush reproduced the same source_id; treat it
    # as already delivered and still consume the buffered events.
    first = entry["messages"][0] if entry.get("messages") else {}
    code, _ = _request("POST", "/enqueue", {
        "channel": entry.get("channel", "inbound"),
        "source_id": stable_source_id(key, entry["first_at"]),
        "sender": first.get("sender"),
        "received_at": first.get("received_at"),
        "text": text[:4000],
        "metadata": {
            **(entry.get("metadata") or {}),
            "conversation": True,
            "message_count": len(ids),
            "conv_key": key,
        },
        "verdict": {
            "outcome": result["outcome"],
            "reason": result.get("reason", ""),
            "confidence": result.get("confidence", 0.0),
        },
    })
    if code not in (201, 409):
        print(f"enqueue failed for conversation {key} (code {code}); "
              f"buffered events stay queued for retry", file=sys.stderr)
        return result
    for event_id in ids:
        _request("POST", "/consume", {"id": event_id})
    return result


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--interval", type=float, default=30.0)
    args = parser.parse_args()

    buf = ConvBuf(CONV_BUF_PATH)
    if not args.dry_run:
        buf.load()
    processed = 0
    while True:
        if os.path.exists(STOP_FILE):
            print("stop flag present; exiting", file=sys.stderr)
            return 0
        if not os.path.exists(PAUSE_FILE):
            single_classified = 0
            for event in drain_events():
                keep, reason = gate(event)
                if not keep:
                    # Noise: ack immediately, never reaches Hermes.
                    _request("POST", "/ack", {"id": event["id"]})
                    audit(event["id"], {"verdict": "drop", "reason": reason})
                    processed += 1
                    continue
                key = conv_key(event)
                if key is None:
                    # Standalone message (e.g. email): classify now. When the
                    # per-tick Pi budget is spent, leave the event claimed;
                    # its lease expires and the next tick retries it.
                    if single_classified < MAX_CLASSIFY_PER_TICK:
                        classify_one(event, args.dry_run)
                        single_classified += 1
                else:
                    if buf.add(event, key):
                        processed += 1
            # Flush conversations whose intent has settled.
            for key in buf.due():
                flush_conversation(buf, key, args.dry_run)
            if not args.dry_run:
                buf.save()
        if args.once:
            break
        time.sleep(args.interval)
    print(f"processed={processed}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
