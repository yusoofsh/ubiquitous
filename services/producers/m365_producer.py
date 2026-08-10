#!/usr/bin/env python3
"""Poll M365 (mail + Teams) and enqueue into the outbox (T05).

Adapted from the original m365_poller.py: same seen-IDs dedup and timestamp
cursor, but delivers to the outbox instead of the old ociepyc webhook.
Dry-run mode logs without writing.
"""

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.parse

from outbox_client import OutboxClient

M365_BIN = os.path.expanduser("~/.bun/bin/m365")
STATE = os.path.expanduser("~/.hermes/m365_cursor.json")
SEEN = os.path.expanduser("~/.hermes/m365_seen.json")
MAX_ITEMS = int(os.environ.get("M365_MAX_ITEMS", "20"))
DEFAULT_CURSOR = "2020-01-01T00:00:00Z"
SYSTEM_BODY_MARKERS = ("<systemEventMessage", "addMembers", "removeMembers", "systemEventMessage")


def m365_graph(path: str, method: str = "get") -> dict:
    cmd = [
        M365_BIN, "request", "--method", method, "--url",
        "https://graph.microsoft.com/v1.0" + path, "--output", "json",
    ]
    env = dict(os.environ)
    env["PATH"] = os.path.expanduser("~/.bun/bin") + ":" + env.get("PATH", "")
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=90, env=env)
    if r.returncode != 0:
        raise RuntimeError(f"m365 request failed: {r.stderr[:300]}")
    try:
        return json.loads(r.stdout)
    except Exception:
        raise RuntimeError(f"m365 non-JSON output: {r.stdout[:200]}")


def load_state() -> tuple[str, set]:
    cursor = DEFAULT_CURSOR
    seen = set()
    try:
        with open(STATE) as f:
            cursor = json.load(f).get("cursor", DEFAULT_CURSOR)
    except Exception:
        pass
    try:
        with open(SEEN) as f:
            seen = set(json.load(f).get("ids", []))
    except Exception:
        pass
    return cursor, seen


def save_state(cursor: str, seen: set) -> None:
    with open(STATE, "w") as f:
        json.dump({"cursor": cursor, "updated": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}, f)
    with open(SEEN, "w") as f:
        json.dump({"ids": sorted(seen)[-5000:]}, f)


def is_system_event(m) -> bool:
    body = (m.get("body") or {}).get("content") or ""
    return any(marker in body for marker in SYSTEM_BODY_MARKERS)


def odata_dt(ts: str) -> str:
    ts = ts.strip()
    if not ts:
        return ts
    core = ts[:19] if ts[10] == "T" else ts
    return core + "Z"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    client = OutboxClient(dry_run=args.dry_run)
    cursor, seen = load_state()
    newest = cursor
    posted = 0
    skipped_dup = 0
    skipped_system = 0
    changed = False

    # --- Mail ---
    try:
        filt = "&$filter=receivedDateTime gt " + urllib.parse.quote(odata_dt(cursor), safe="")
        data = m365_graph(
            "/me/messages?$top=" + str(MAX_ITEMS)
            + "&$select=id,subject,from,receivedDateTime,bodyPreview"
            + filt
        )
        for m in data.get("value", []):
            mid = m.get("id") or ""
            ts = m.get("receivedDateTime") or ""
            if ts and ts > newest:
                newest = ts
            if mid in seen:
                skipped_dup += 1
                continue
            from_addr = ((m.get("from") or {}).get("emailAddress") or {}).get("address") or ""
            if client.dry_run:
                print(f"[dry-run] would enqueue m365-mail:{mid}")
                posted += 1
                continue
            ok = client.enqueue(
                channel="m365-mail",
                source_id=mid,
                sender=from_addr,
                received_at=ts,
                text=m.get("bodyPreview") or "",
                metadata={"subject": m.get("subject") or ""},
            )
            if ok:
                seen.add(mid)
                posted += 1
                changed = True
    except Exception as exc:
        print(f"mail poll error: {exc}", file=sys.stderr)

    # --- Teams chats ---
    try:
        chats = m365_graph("/me/chats?$top=10&$select=id,topic")
        for chat in chats.get("value", []):
            chat_id = chat.get("id") or ""
            if not chat_id:
                continue
            topic = chat.get("topic") or chat_id
            try:
                msgs = m365_graph(
                    "/me/chats/" + chat_id + "/messages?$top=5"
                    + "&$select=id,from,createdDateTime,body"
                )
            except Exception:
                continue
            for m in msgs.get("value", []):
                mid = m.get("id") or ""
                ts = m.get("createdDateTime") or ""
                if ts and ts > newest:
                    newest = ts
                if mid in seen:
                    skipped_dup += 1
                    continue
                if is_system_event(m):
                    seen.add(mid)
                    skipped_system += 1
                    changed = True
                    continue
                sender = ((m.get("from") or {}).get("user") or {}).get("displayName") or ""
                body = (m.get("body") or {}).get("content") or ""
                if client.dry_run:
                    print(f"[dry-run] would enqueue m365-teams:{mid}")
                    posted += 1
                    continue
                ok = client.enqueue(
                    channel="m365-teams",
                    source_id=mid,
                    sender=sender,
                    received_at=ts,
                    text=body,
                    metadata={"chat_id": chat_id, "chat_name": topic},
                )
                if ok:
                    seen.add(mid)
                    posted += 1
                    changed = True
    except Exception as exc:
        print(f"teams poll error: {exc}", file=sys.stderr)

    if changed or newest > cursor:
        save_state(newest, seen)
    print(f"posted={posted} skipped_dup={skipped_dup} skipped_system={skipped_system} cursor={newest}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
