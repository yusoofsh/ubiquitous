#!/usr/bin/env python3
"""Conversation buffer for the classifier (T09: multi-message intents).

WhatsApp/Teams intents often arrive as several short messages ("mas",
"minta tolong cek etools-chatbot", "statusnya degraded"). Classifying each
message independently scatters verdicts and can create duplicate issues.
This module accumulates messages per chat/thread and flushes the full
context once when the intent has settled:

  - idle:  no new message for IDLE seconds            (default 60)
  - size:  MAX_MESSAGES buffered                      (default 10)
  - age:   MAX_AGE since the first message            (default 1800)
  - escalation: a forced_outcome marker appears in the joined text ->
    flush after ESCALATION_GRACE seconds of silence  (default 15)

The buffer lives in a JSON file so a classifier restart never loses an
in-flight conversation. The underlying outbox events stay queued/pulled
until the flush consumes them, so the outbox remains the durable source
and the UNIQUE(channel, source_id) constraint keeps dedupe intact.
"""

import hashlib
import json
import os
import time
from pathlib import Path

from gate import forced_outcome


def conv_key(event: dict) -> str | None:
    """Stable per-conversation key (channel:chat), or None when the event
    has no conversation identity (e.g. a standalone email)."""
    metadata = event.get("metadata") or {}
    chat = metadata.get("chat") or metadata.get("chat_id") or ""
    if not chat:
        return None
    return f"{event.get('channel', 'inbound')}:{chat}"


def joined_text(entry: dict) -> str:
    """Transcript of the buffered messages, one per line with a sender label."""
    lines = []
    for msg in entry.get("messages", []):
        label = msg.get("push_name") or msg.get("sender") or "unknown"
        lines.append(f"{label}: {msg.get('text') or ''}")
    return "\n".join(lines)


class ConvBuf:
    """Persistent per-chat accumulation buffer."""

    def __init__(self, path, idle=60.0, max_messages=10, max_age=1800.0,
                 escalation_grace=15.0):
        self.path = Path(path)
        self.idle = idle
        self.max_messages = max_messages
        self.max_age = max_age
        self.escalation_grace = escalation_grace
        self._convs = {}

    # -- persistence -----------------------------------------------------

    def load(self) -> None:
        try:
            with open(self.path) as f:
                data = json.load(f)
            self._convs = data.get("convs", {}) or {}
        except Exception:
            self._convs = {}

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        with open(tmp, "w") as f:
            json.dump({"convs": self._convs}, f, indent=1)
        os.replace(tmp, self.path)

    # -- accumulation ----------------------------------------------------

    def add(self, event: dict, key: str) -> bool:
        """Buffer one claimed event. Returns False when it is a duplicate
        (the event id is already buffered for this conversation)."""
        entry = self._convs.setdefault(key, {
            "channel": event.get("channel", "inbound"),
            "first_at": time.time(),
            "last_at": time.time(),
            "metadata": dict(event.get("metadata") or {}),
            "messages": [],
            "escalating": False,
        })
        event_id = event.get("id", "")
        if any(m.get("id") == event_id for m in entry["messages"]):
            return False
        now = time.time()
        entry["messages"].append({
            "id": event_id,
            "sender": event.get("sender") or "",
            "push_name": (event.get("metadata") or {}).get("push_name") or "",
            "text": event.get("text") or "",
            "received_at": event.get("received_at") or "",
        })
        entry["last_at"] = now
        if forced_outcome({"text": joined_text(entry)}):
            entry["escalating"] = True
        return True

    def due(self, now: float | None = None) -> list:
        """Keys whose conversations are ready to flush."""
        now = now if now is not None else time.time()
        due = []
        for key, entry in self._convs.items():
            n = len(entry.get("messages", []))
            if n == 0:
                continue
            idle_for = now - entry["last_at"]
            age = now - entry["first_at"]
            threshold = self.escalation_grace if entry.get("escalating") else self.idle
            if (
                idle_for >= threshold
                or n >= self.max_messages
                or age >= self.max_age
            ):
                due.append(key)
        return due

    def flush(self, key: str) -> dict | None:
        """Remove and return the conversation entry, or None."""
        return self._convs.pop(key, None)

    def keys(self) -> list:
        return list(self._convs)


def stable_source_id(key: str, first_at: float) -> str:
    """Stable synthetic source_id for the flushed event (crash-safe:
    a re-flush after a crash reproduces the same id, so the outbox
    UNIQUE constraint deduplicates it)."""
    digest = hashlib.sha1(key.encode("utf-8")).hexdigest()[:12]
    return f"conv-{digest}-{int(first_at)}"
