#!/usr/bin/env python3
"""Post a message into an internal Teams chat (approval asks, results).

Runs on yusoofs-lighthouse. Usage:

    python3 teams_post.py <chat_id>          # text on stdin

Only chat ids listed in ~/.hermes/teams_approval_chats.json may be posted
to, so a confused session cannot spam arbitrary chats.
"""

import json
import os
import subprocess
import sys

M365 = os.path.expanduser("~/.bun/bin/m365")
ALLOWLIST = os.path.expanduser("~/.hermes/teams_approval_chats.json")


def allowed(chat_id: str) -> bool:
    try:
        data = json.load(open(ALLOWLIST))
        return chat_id in data.get("chats", [])
    except Exception:
        return False


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: teams_post.py <chat_id>   (text on stdin)", file=sys.stderr)
        return 2
    chat_id = sys.argv[1]
    text = sys.stdin.read().strip()
    if not text:
        print("no text on stdin", file=sys.stderr)
        return 2
    if not allowed(chat_id):
        print(f"chat {chat_id} not in approval allowlist", file=sys.stderr)
        return 2
    body = json.dumps({"body": {"contentType": "text", "content": text}})
    tmp = f"/tmp/teams_post_{os.getpid()}.json"
    with open(tmp, "w") as f:
        f.write(body)
    try:
        r = subprocess.run(
            [M365, "request", "--method", "post",
             "--url", f"https://graph.microsoft.com/v1.0/chats/{chat_id}/messages",
             "--content-type", "application/json", "-b", f"@{tmp}",
             "--output", "json"],
            capture_output=True, text=True, timeout=120,
        )
        if r.returncode != 0:
            print(r.stderr[-400:], file=sys.stderr)
            return 1
        try:
            msg = json.loads(r.stdout)
            print(msg.get("id", ""))
        except Exception:
            print(r.stdout[-400:])
        return 0
    finally:
        try:
            os.unlink(tmp)
        except OSError:
            pass


if __name__ == "__main__":
    sys.exit(main())
