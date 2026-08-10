#!/usr/bin/env python3
"""Send an operator-approved reply back to a contact (T10 send path).

Runs on yusoofs-lighthouse. Usage:

    python3 send_reply.py <channel> <target>      # text on stdin

Channels:
    wacli       target = WhatsApp chat JID ("628...@s.whatsapp.net")
    m365-teams  target = Teams chat id ("19:...@thread.v2")
    m365-mail   target = recipient email address

This is the ONLY place replies leave the machine. It is invoked by the
send-reply skill after the operator explicitly approves the exact text.
"""

import json
import os
import subprocess
import sys

M365 = os.path.expanduser("~/.bun/bin/m365")


def _run(cmd: list, timeout: int = 90) -> tuple[int, str]:
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return r.returncode, (r.stdout + r.stderr)[-600:]
    except Exception as exc:
        return 1, f"error: {exc}"


def send_wacli(target: str, text: str) -> tuple[int, str]:
    return _run(
        ["wacli", "send", "text", "--to", target, "--message", text],
        timeout=90,
    )


def send_teams(target: str, text: str) -> tuple[int, str]:
    body = json.dumps({"body": {"contentType": "text", "content": text}})
    tmp = f"/tmp/send_reply_{os.getpid()}.json"
    with open(tmp, "w") as f:
        f.write(body)
    try:
        return _run(
            [M365, "request", "--method", "post",
             "--url", f"https://graph.microsoft.com/v1.0/chats/{target}/messages",
             "--content-type", "application/json", "-b", f"@{tmp}",
             "--output", "json"],
            timeout=120,
        )
    finally:
        try:
            os.unlink(tmp)
        except OSError:
            pass


def send_mail(target: str, text: str) -> tuple[int, str]:
    lines = text.splitlines()
    subject = lines[0][:100] if lines else "Re: your message"
    body = "\n".join(lines[1:]) if len(lines) > 1 else text
    return _run(
        [M365, "outlook", "message", "send",
         "--to", target, "--subject", subject, "--body", body, "--output", "json"],
        timeout=120,
    )


def main() -> int:
    if len(sys.argv) != 3:
        print(__doc__)
        return 2
    channel, target = sys.argv[1], sys.argv[2]
    text = sys.stdin.read().strip()
    if not text:
        print("no reply text on stdin", file=sys.stderr)
        return 2
    handlers = {
        "wacli": send_wacli,
        "m365-teams": send_teams,
        "m365-mail": send_mail,
    }
    handler = handlers.get(channel)
    if handler is None:
        print(f"unknown channel: {channel}", file=sys.stderr)
        return 2
    code, out = handler(target, text)
    print(out)
    return 0 if code == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
