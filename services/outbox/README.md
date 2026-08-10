# Hermes durable outbox (T01)

Authenticated HTTP outbox for the inbound pipeline, running on yusoofs-lighthouse.

## Layout

- `~/.hermes/outbox/outbox.db` — SQLite state
- `~/.hermes/outbox/token` — bearer token (0600, created on first run)
- `~/.hermes/outbox/key` — Fernet key for text at rest (0600, created on first run)
- `~/.hermes/outbox/venv` — uv-managed venv (needs `cryptography`)

## Endpoints (all require `Authorization: Bearer <token>`)

- `POST /enqueue` — `{channel, source_id, sender, received_at, text, metadata}` → `201 {id}` or `409` duplicate
- `GET /next` — leases oldest queued event → `200` event or `204` empty
- `POST /ack` — `{id}` → `200` (only from `pulled`)
- `POST /fail` — `{id}` → increments attempts; back to `queued` or `dead-lettered` at 5
- `GET /healthz` — per-status counts

## State machine

`queued -> pulled -> acked`; lease expiry returns to `queued`; 5 failures or
7 days unacknowledged -> `dead-lettered`. Acked text purged after 24h; full
audit rows purged after 90 days.

## Deploy

```sh
uv venv ~/.hermes/outbox/venv
~/.hermes/outbox/venv/bin/pip install cryptography
install -m 755 services/outbox/outbox.py ~/.hermes/scripts/outbox.py
# systemd user unit, see outbox.service
```

Bind host: the lighthouse NetBird address `100.100.100.101` so the MacBook
classifier and puller can reach it; producers on the host itself may use
`127.0.0.1`.
