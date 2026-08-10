#!/usr/bin/env python3
"""List recent messages from an internal Teams chat as JSON (approval polling).

Runs on yusoofs-lighthouse. Usage:

    python3 teams_recent.py <chat_id> [--top N]

Prints a JSON array: [{"id": ..., "from": ..., "content": ...}, ...] newest
first. Read-only.
"""

import json
import os
import re
import subprocess
import sys

M365 = os.path.expanduser("~/.bun/bin/m365")


def main() -> int:
    if len(sys.argv) not in (2, 4):
        print("usage: teams_recent.py <chat_id> [--top N]", file=sys.stderr)
        return 2
    chat_id = sys.argv[1]
    top = 20
    if len(sys.argv) == 4 and sys.argv[2] == "--top":
        top = int(sys.argv[3])
    url = (f"https://graph.microsoft.com/v1.0/chats/{chat_id}/messages"
           f"?$top={top}")
    r = subprocess.run(
        [M365, "request", "--method", "get", "--url", url, "--output", "json"],
        capture_output=True, text=True, timeout=90,
    )
    if r.returncode != 0:
        print(r.stderr[-400:], file=sys.stderr)
        return 1
    try:
        data = json.loads(r.stdout)
    except Exception:
        print(r.stdout[-400:], file=sys.stderr)
        return 1
    out = []
    for m in data.get("value", []):
        content = (m.get("body") or {}).get("content") or ""
        content = re.sub(r"<[^>]+>", " ", content)
        content = content.replace("&nbsp;", " ").replace("&amp;", "&")
        out.append({
            "id": m.get("id", ""),
            "from": (((m.get("from") or {}).get("user") or {})
                     .get("displayName")
                     or ((m.get("from") or {}).get("application") or {})
                     .get("displayName") or "unknown"),
            "content": re.sub(r"\s+", " ", content).strip()[:800],
        })
    print(json.dumps(out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
