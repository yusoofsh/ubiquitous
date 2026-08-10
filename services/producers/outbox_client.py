"""Shared outbox client used by all producers (T03-T05)."""

import json
import os
import urllib.request


class OutboxClient:
    def __init__(self, base_url=None, token=None, dry_run=False):
        self.base_url = base_url or os.environ.get(
            "OUTBOX_URL", "http://100.100.100.101:8646"
        )
        self.token = token or self._load_token()
        self.dry_run = dry_run

    @staticmethod
    def _load_token() -> str:
        token_file = os.path.expanduser("~/.hermes/outbox/token")
        try:
            with open(token_file) as f:
                return f.read().strip()
        except OSError:
            return ""

    def enqueue(self, channel: str, source_id: str, sender, received_at, text, metadata) -> bool:
        """Enqueue one normalized event. Returns True when accepted or dry-run."""
        payload = {
            "channel": channel,
            "source_id": source_id,
            "sender": sender,
            "received_at": received_at,
            "text": text,
            "metadata": metadata or {},
        }
        if self.dry_run:
            print(f"[dry-run] would enqueue {channel}:{source_id}")
            return True
        body = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(self.base_url + "/enqueue", data=body, method="POST")
        req.add_header("Content-Type", "application/json")
        req.add_header("Authorization", "Bearer " + self.token)
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                resp.read()
                return True
        except urllib.error.HTTPError as exc:
            # 409 duplicate is fine (already enqueued once).
            if exc.code == 409:
                return True
            print(f"enqueue failed: {exc.code}", file=__import__("sys").stderr)
            return False
        except Exception as exc:
            print(f"enqueue failed: {exc}", file=__import__("sys").stderr)
            return False
