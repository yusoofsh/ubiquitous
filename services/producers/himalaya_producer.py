#!/usr/bin/env python3
"""Poll new email via Himalaya and enqueue normalized events (T04).

Lists unseen envelopes in INBOX as JSON, deduplicates on the envelope id
(the stable backend identifier; Himalaya's envelope list output does not
expose Message-ID without a per-message fetch), drops known noise, and
enqueues into the outbox. Dry-run mode logs without writing.
"""

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

from outbox_client import OutboxClient

HIMALAYA = os.environ.get("HIMALAYA_BIN", "himalaya")
SEEN = os.path.expanduser("~/.hermes/himalaya_seen.json")
NOISE_SUBJECT_MARKERS = (
    "unsubscribe", "newsletter", "digest", "receipt", "otp",
    "verification code", "delivery status", "bounce",
)


def load_seen() -> set:
    try:
        with open(SEEN) as f:
            return set(json.load(f).get("ids", []))
    except Exception:
        return set()


def save_seen(seen: set) -> None:
    Path(SEEN).parent.mkdir(parents=True, exist_ok=True)
    with open(SEEN, "w") as f:
        json.dump({"ids": sorted(seen)[-5000:], "updated": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}, f)


def list_unseen() -> list:
    cmd = [HIMALAYA, "-o", "json", "envelope", "list", "flag unseen"]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
    if r.returncode != 0:
        raise RuntimeError(f"himalaya failed: {r.stderr[:300]}")
    # stderr may carry IMAP warnings; stdout is the JSON array.
    try:
        return json.loads(r.stdout)
    except Exception:
        raise RuntimeError(f"himalaya non-JSON output: {r.stdout[:200]}")


def is_noise(env: dict) -> bool:
    subject = (env.get("subject") or "").lower()
    return any(marker in subject for marker in NOISE_SUBJECT_MARKERS)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--max", type=int, default=20)
    args = parser.parse_args()

    client = OutboxClient(dry_run=args.dry_run)
    seen = load_seen()
    posted = 0
    dropped = 0
    changed = False

    try:
        envelopes = list_unseen()[: args.max]
    except Exception as exc:
        print(f"himalaya list error: {exc}", file=sys.stderr)
        return 1

    for env in envelopes:
        env_id = str(env.get("id") or "")
        if not env_id or env_id in seen:
            continue
        if is_noise(env):
            seen.add(env_id)
            dropped += 1
            changed = True
            continue
        from_obj = env.get("from") or {}
        sender = from_obj.get("addr") or from_obj.get("name") or ""
        if client.dry_run:
            print(f"[dry-run] would enqueue himalaya:{env_id} subject={env.get('subject') or ''!r}")
            posted += 1
            continue
        ok = client.enqueue(
            channel="himalaya",
            source_id=env_id,
            sender=sender,
            received_at=env.get("date") or "",
            text=env.get("subject") or "",
            metadata={
                "from_name": from_obj.get("name") or "",
                "has_attachment": bool(env.get("has_attachment")),
                "flags": env.get("flags") or [],
            },
        )
        if ok:
            seen.add(env_id)
            posted += 1
            changed = True

    if changed:
        save_seen(seen)
    print(f"posted={posted} dropped_noise={dropped} seen={len(seen)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
