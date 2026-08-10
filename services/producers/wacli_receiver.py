#!/usr/bin/env python3
"""Receive wacli webhook POSTs, filter, and enqueue into the outbox (T03).

Validates X-Wacli-Signature (HMAC-SHA256 of the raw body), drops FromMe,
receipts, presence, and group non-mentions, deduplicates on the WhatsApp
message ID, and enqueues normalized events. Dry-run mode logs without writing.
"""

import argparse
import hashlib
import hmac
import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from outbox_client import OutboxClient

SECRET_FILE = os.path.expanduser("~/.hermes/wacli_secret")
OWN_JID_SUFFIX = "6281234578072"


def load_secret() -> str:
    try:
        with open(SECRET_FILE) as f:
            return f.read().strip()
    except OSError:
        return ""


def is_group(chat: str) -> bool:
    return str(chat).endswith("@g.us")


def mentions_me(text: str) -> bool:
    return OWN_JID_SUFFIX in (text or "")


class WacliHandler(BaseHTTPRequestHandler):
    client: OutboxClient = None
    secret: str = ""

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length)
        sig = self.headers.get("X-Wacli-Signature", "")
        expected = "sha256=" + hmac.new(
            self.secret.encode(), raw, hashlib.sha256
        ).hexdigest()
        if not hmac.compare_digest(sig, expected):
            self.send_response(401)
            self.end_headers()
            return
        try:
            msg = json.loads(raw.decode("utf-8"))
        except Exception:
            self.send_response(400)
            self.end_headers()
            return

        event_type = msg.get("EventType", "message")
        chat = msg.get("Chat") or msg.get("ChatJID") or ""
        msg_id = msg.get("ID") or ""
        from_me = bool(msg.get("FromMe"))

        accepted = True
        if event_type != "message" or from_me or not msg_id:
            accepted = False  # receipts, presence, self-sent: drop silently
        elif is_group(chat) and not mentions_me(msg.get("Text", "")):
            accepted = False  # group non-mention

        if accepted:
            ok = self.client.enqueue(
                channel="wacli",
                source_id=msg_id,
                sender=msg.get("SenderJID") or msg.get("SenderName") or "",
                received_at=msg.get("Timestamp") or "",
                text=msg.get("Text") or "",
                metadata={
                    "chat": chat,
                    "push_name": msg.get("PushName") or "",
                    "chat_name": msg.get("ChatName") or "",
                    "has_media": bool(msg.get("Media")),
                    "reply_to": msg.get("ReplyToID") or "",
                },
            )
            if not ok:
                self.send_response(502)
                self.end_headers()
                return

        self.send_response(200)
        self.end_headers()

    def log_message(self, fmt, *args):
        pass


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8647)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--secret-file", default=SECRET_FILE)
    args = parser.parse_args()

    WacliHandler.client = OutboxClient(dry_run=args.dry_run)
    secret_path = os.path.expanduser(args.secret_file)
    if os.path.exists(secret_path):
        with open(secret_path) as f:
            WacliHandler.secret = f.read().strip()
    else:
        WacliHandler.secret = load_secret()
    if not WacliHandler.secret:
        print("warning: no wacli webhook secret configured; signatures will fail", file=sys.stderr)

    server = ThreadingHTTPServer((args.host, args.port), WacliHandler)
    print(f"wacli receiver on {args.host}:{args.port} dry_run={args.dry_run}", file=sys.stderr)
    server.serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
