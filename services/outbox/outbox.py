#!/usr/bin/env python3
"""Durable outbox service for the Hermes inbound pipeline.

Runs on yusoofs-lighthouse. Producers enqueue normalized events; the
classifier (and later the MacBook) pull them with a lease and acknowledge.

State machine:
    queued -> pulled -> acked
    pulled -> queued       (lease expired)
    queued -> dead-lettered (5 failed attempts or 7 days unacknowledged)

Secrets live in OUTBOX_DIR: token (bearer auth) and key (Fernet).
"""

import argparse
import contextlib
import hmac
import json
import logging
import sqlite3
import threading
import time
import uuid
from base64 import b64encode
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

from cryptography.fernet import Fernet, InvalidToken

LOG = logging.getLogger("outbox")

STATUS_QUEUED = "queued"
STATUS_PULLED = "pulled"
STATUS_ACKED = "acked"
STATUS_CLASSIFIED = "classified"
STATUS_DEAD = "dead-lettered"

MAX_ATTEMPTS = 5
RETENTION_SECONDS = 7 * 24 * 3600
ACK_TEXT_PURGE_SECONDS = 24 * 3600
AUDIT_RETENTION_SECONDS = 90 * 24 * 3600
DEFAULT_LEASE_SECONDS = 120


def _now():
    return time.time()


class Outbox:
    """SQLite-backed outbox with encryption at rest."""

    def __init__(self, db_path: Path, key: bytes):
        self._db_path = str(db_path)
        self._fernet = Fernet(key)
        self._init_schema()

    def _connect(self):
        conn = sqlite3.connect(self._db_path, timeout=10)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=10000")
        return conn

    @contextlib.contextmanager
    def _session(self):
        conn = self._connect()
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def _init_schema(self):
        with self._session() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS events (
                    id TEXT PRIMARY KEY,
                    channel TEXT NOT NULL,
                    source_id TEXT NOT NULL,
                    sender TEXT,
                    received_at TEXT,
                    text_enc TEXT,
                    metadata_json TEXT,
                    verdict_json TEXT,
                    status TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL,
                    leased_until REAL,
                    acked_at REAL,
                    dead_at REAL,
                    UNIQUE(channel, source_id)
                )
                """
            )
            conn.execute("CREATE INDEX IF NOT EXISTS idx_events_status ON events(status, created_at)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_events_pulled ON events(status, leased_until)")
            # Migration for existing databases (verdict_json added later).
            cols = {row[1] for row in conn.execute("PRAGMA table_info(events)")}
            if "verdict_json" not in cols:
                conn.execute("ALTER TABLE events ADD COLUMN verdict_json TEXT")

    def enqueue(self, channel: str, source_id: str, sender, received_at, text, metadata,
                verdict: dict | None = None) -> str:
        """Insert a new event. Returns its id; raises ValueError on duplicate.

        When ``verdict`` is given, the event is inserted directly into the
        classified state so the notifier can pick it up without a second
        classifier pass.
        """
        event_id = uuid.uuid4().hex
        text_enc = self._fernet.encrypt((text or "").encode("utf-8")).decode("ascii")
        status = STATUS_CLASSIFIED if verdict is not None else STATUS_QUEUED
        with self._session() as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO events
                        (id, channel, source_id, sender, received_at, text_enc,
                         metadata_json, verdict_json, status, attempts, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)
                    """,
                    (
                        event_id,
                        channel,
                        source_id,
                        sender,
                        received_at,
                        text_enc,
                        json.dumps(metadata or {}),
                        json.dumps(verdict) if verdict is not None else None,
                        status,
                        _now(),
                    ),
                )
            except sqlite3.IntegrityError:
                raise ValueError(f"duplicate event for {channel}:{source_id}")
        return event_id

    def next(self, lease_seconds: int = DEFAULT_LEASE_SECONDS):
        """Claim the oldest queued event. Returns a dict or None."""
        now = _now()
        with self._session() as conn:
            row = conn.execute(
                """
                SELECT id, channel, source_id, sender, received_at, text_enc,
                       metadata_json, attempts
                FROM events
                WHERE status = ?
                ORDER BY created_at
                LIMIT 1
                """,
                (STATUS_QUEUED,),
            ).fetchone()
            if row is None:
                return None
            (event_id, channel, source_id, sender, received_at,
             text_enc, metadata_json, attempts) = row
            conn.execute(
                "UPDATE events SET status=?, leased_until=? WHERE id=?",
                (STATUS_PULLED, now + lease_seconds, event_id),
            )
            try:
                text = self._fernet.decrypt(text_enc.encode("ascii")).decode("utf-8")
            except InvalidToken:
                text = ""
            return {
                "id": event_id,
                "channel": channel,
                "source_id": source_id,
                "sender": sender,
                "received_at": received_at,
                "text": text,
                "metadata": json.loads(metadata_json or "{}"),
                "attempts": attempts,
            }

    def ack(self, event_id: str) -> bool:
        with self._session() as conn:
            cur = conn.execute(
                "UPDATE events SET status=?, acked_at=? WHERE id=? AND status=?",
                (STATUS_ACKED, _now(), event_id, STATUS_PULLED),
            )
            return cur.rowcount == 1

    def consume(self, event_id: str) -> bool:
        """Ack a buffered event regardless of its current state.

        The classifier accumulates conversation events without holding them
        (their leases may expire and return them to queued before the
        conversation flushes), so it needs a state-independent consume that
        never touches classified events (those belong to the Hermes puller).
        """
        with self._session() as conn:
            cur = conn.execute(
                "UPDATE events SET status=?, acked_at=? "
                "WHERE id=? AND status IN (?, ?)",
                (STATUS_ACKED, _now(), event_id, STATUS_QUEUED, STATUS_PULLED),
            )
            return cur.rowcount == 1
    def fail(self, event_id: str) -> str:
        """Mark a pulled event failed; returns its new status."""
        with self._session() as conn:
            row = conn.execute(
                "SELECT attempts FROM events WHERE id=? AND status=?",
                (event_id, STATUS_PULLED),
            ).fetchone()
            if row is None:
                return STATUS_PULLED
            attempts = row[0] + 1
            if attempts >= MAX_ATTEMPTS:
                conn.execute(
                    "UPDATE events SET attempts=?, status=?, dead_at=? WHERE id=?",
                    (attempts, STATUS_DEAD, _now(), event_id),
                )
                return STATUS_DEAD
            conn.execute(
                "UPDATE events SET attempts=?, status=?, leased_until=NULL WHERE id=?",
                (attempts, STATUS_QUEUED, event_id),
            )
            return STATUS_QUEUED

    def hold(self, event_id: str, verdict: dict | None = None) -> bool:
        """Move a pulled event to classified (waiting for Hermes)."""
        with self._session() as conn:
            cur = conn.execute(
                "UPDATE events SET status=?, leased_until=NULL, verdict_json=? "
                "WHERE id=? AND status=?",
                (STATUS_CLASSIFIED,
                 json.dumps(verdict) if verdict is not None else None,
                 event_id, STATUS_PULLED),
            )
            return cur.rowcount == 1

    def next_classified(self, lease_seconds: int = DEFAULT_LEASE_SECONDS):
        """Claim the oldest classified event (for the Hermes puller)."""
        now = _now()
        with self._session() as conn:
            row = conn.execute(
                """
                SELECT id, channel, source_id, sender, received_at, text_enc,
                       metadata_json, verdict_json, attempts
                FROM events
                WHERE status = ?
                ORDER BY created_at
                LIMIT 1
                """,
                (STATUS_CLASSIFIED,),
            ).fetchone()
            if row is None:
                return None
            (event_id, channel, source_id, sender, received_at,
             text_enc, metadata_json, verdict_json, attempts) = row
            conn.execute(
                "UPDATE events SET status=?, leased_until=? WHERE id=?",
                (STATUS_PULLED, now + lease_seconds, event_id),
            )
            try:
                text = self._fernet.decrypt(text_enc.encode("ascii")).decode("utf-8")
            except InvalidToken:
                text = ""
            return {
                "id": event_id,
                "channel": channel,
                "source_id": source_id,
                "sender": sender,
                "received_at": received_at,
                "text": text,
                "metadata": json.loads(metadata_json or "{}"),
                "verdict": json.loads(verdict_json) if verdict_json else None,
                "attempts": attempts,
            }

    def stats(self) -> dict:
        with self._session() as conn:
            rows = conn.execute(
                "SELECT status, COUNT(*) FROM events GROUP BY status"
            ).fetchall()
            stats = {STATUS_QUEUED: 0, STATUS_PULLED: 0, STATUS_ACKED: 0,
                     STATUS_CLASSIFIED: 0, STATUS_DEAD: 0}
            for status, count in rows:
                stats[status] = count
            return stats

    def sweep(self):
        """Lease expiry, retention dead-letter, ack text purge, audit purge."""
        now = _now()
        with self._session() as conn:
            # Expired leases return to queued.
            conn.execute(
                "UPDATE events SET status=?, leased_until=NULL "
                "WHERE status=? AND leased_until IS NOT NULL AND leased_until < ? "
                "AND verdict_json IS NULL",
                (STATUS_QUEUED, STATUS_PULLED, now),
            )
            # Expired leases on classified events return to classified
            # (they carry a verdict and must not be re-classified).
            conn.execute(
                "UPDATE events SET status=?, leased_until=NULL "
                "WHERE status=? AND leased_until IS NOT NULL AND leased_until < ? "
                "AND verdict_json IS NOT NULL",
                (STATUS_CLASSIFIED, STATUS_PULLED, now),
            )
            # Unacknowledged events older than 7 days dead-letter.
            conn.execute(
                "UPDATE events SET status=?, dead_at=? "
                "WHERE status IN (?, ?) AND created_at < ?",
                (STATUS_DEAD, now, STATUS_QUEUED, STATUS_PULLED, now - RETENTION_SECONDS),
            )
            # Acked text purged after 24h (text_enc set NULL).
            conn.execute(
                "UPDATE events SET text_enc=NULL "
                "WHERE status=? AND acked_at IS NOT NULL AND acked_at < ?",
                (STATUS_ACKED, now - ACK_TEXT_PURGE_SECONDS),
            )
            # Full audit purge after 90 days.
            conn.execute(
                "DELETE FROM events WHERE status IN (?, ?) "
                "AND COALESCE(dead_at, acked_at) < ?",
                (STATUS_DEAD, STATUS_ACKED, now - AUDIT_RETENTION_SECONDS),
            )


class OutboxHTTP(BaseHTTPRequestHandler):
    """Minimal JSON HTTP layer. Auth: Bearer token from OUTBOX_DIR/token."""

    outbox: Outbox = None
    token: bytes = b""
    lease_seconds: int = DEFAULT_LEASE_SECONDS

    def _authorized(self) -> bool:
        header = self.headers.get("Authorization", "")
        if not header.startswith("Bearer "):
            return False
        supplied = header[len("Bearer "):].encode("utf-8")
        return hmac.compare_digest(supplied, self.token)

    def _send(self, code: int, payload: dict):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_body(self) -> dict:
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length else b"{}"
        try:
            return json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError:
            return {}

    def do_POST(self):
        if not self._authorized():
            self._send(401, {"error": "unauthorized"})
            return
        path = urlparse(self.path).path
        body = self._read_body()
        if path == "/enqueue":
            try:
                event_id = self.outbox.enqueue(
                    channel=body.get("channel", ""),
                    source_id=body.get("source_id", ""),
                    sender=body.get("sender"),
                    received_at=body.get("received_at"),
                    text=body.get("text", ""),
                    metadata=body.get("metadata", {}),
                    verdict=body.get("verdict"),
                )
                self._send(201, {"id": event_id})
            except ValueError as exc:
                self._send(409, {"error": str(exc)})
            except Exception:
                LOG.exception("enqueue failed")
                self._send(500, {"error": "internal"})
        elif path == "/ack":
            ok = self.outbox.ack(body.get("id", ""))
            self._send(200 if ok else 404, {"ok": ok})
        elif path == "/consume":
            ok = self.outbox.consume(body.get("id", ""))
            self._send(200 if ok else 404, {"ok": ok})
        elif path == "/fail":
            status = self.outbox.fail(body.get("id", ""))
            self._send(200, {"status": status})
        elif path == "/hold":
            ok = self.outbox.hold(body.get("id", ""), body.get("verdict"))
            self._send(200 if ok else 404, {"ok": ok})
        else:
            self._send(404, {"error": "not found"})

    def do_GET(self):
        if not self._authorized():
            self._send(401, {"error": "unauthorized"})
            return
        path = urlparse(self.path).path
        if path == "/next":
            event = self.outbox.next(self.lease_seconds)
            if event is None:
                self._send(204, {})
            else:
                self._send(200, event)
        elif path == "/next-classified":
            event = self.outbox.next_classified(self.lease_seconds)
            if event is None:
                self._send(204, {})
            else:
                self._send(200, event)
        elif path == "/healthz":
            self._send(200, self.outbox.stats())
        else:
            self._send(404, {"error": "not found"})

    def log_message(self, fmt, *args):
        LOG.info("%s %s", self.address_string(), fmt % args)


def _load_token(dir_path: Path) -> bytes:
    token_file = dir_path / "token"
    if not token_file.exists():
        token = b64encode(uuid.uuid4().bytes).decode("ascii").rstrip("=")
        token_file.write_text(token)
        token_file.chmod(0o600)
    return token_file.read_text().strip().encode("utf-8")


def _load_key(dir_path: Path) -> bytes:
    key_file = dir_path / "key"
    if not key_file.exists():
        key = Fernet.generate_key()
        key_file.write_bytes(key)
        key_file.chmod(0o600)
    return key_file.read_bytes()


def main():
    parser = argparse.ArgumentParser(description="Hermes durable outbox")
    parser.add_argument("--db", default="~/.hermes/outbox/outbox.db")
    parser.add_argument("--dir", default="~/.hermes/outbox")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8646)
    parser.add_argument("--lease", type=int, default=DEFAULT_LEASE_SECONDS)
    parser.add_argument("--sweep-interval", type=int, default=60)
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s outbox %(levelname)s %(message)s",
    )

    dir_path = Path(args.dir).expanduser()
    dir_path.mkdir(parents=True, exist_ok=True)
    token = _load_token(dir_path)
    key = _load_key(dir_path)

    outbox = Outbox(Path(args.db).expanduser(), key)

    def _sweep_loop():
        while True:
            time.sleep(args.sweep_interval)
            try:
                outbox.sweep()
            except Exception:
                LOG.exception("sweep failed")

    threading.Thread(target=_sweep_loop, daemon=True).start()

    OutboxHTTP.outbox = outbox
    OutboxHTTP.token = token
    OutboxHTTP.lease_seconds = args.lease
    server = ThreadingHTTPServer((args.host, args.port), OutboxHTTP)
    LOG.info("outbox listening on %s:%s (dir=%s)", args.host, args.port, dir_path)
    server.serve_forever()


if __name__ == "__main__":
    main()
