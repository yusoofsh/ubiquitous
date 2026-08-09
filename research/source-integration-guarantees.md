# Source and Hermes integration guarantees

Research for ticket "Establish source and Hermes integration guarantees". Every claim below was checked against the current primary source on 2026-08-09: wacli main source and docs, the running lighthouse services, Himalaya v1.2.0 docs and source, the m365 poller on lighthouse, Microsoft Graph docs, and the Hermes v0.20.0 checkout on yusoofs-macbook.

## wacli v0.15.2 (WhatsApp)

- `wacli sync` requires an authenticated store and never shows a QR code. It captures WhatsApp Web events into a local SQLite store (`~/.wacli`). Source: wacli `docs/sync.md`.
- Webhook delivery is best-effort by design: failures, request timeouts, and full-queue drops are logged as warnings and do not stop sync. Retries and backoff are intentionally out of scope for the flag. Source: wacli `docs/sync.md`.
- The webhook worker uses a bounded queue. When the queue is full the event is dropped and a `sync_webhook_dropped` warning is emitted with a running drop counter. A dropped message "is caught by reconciliation", which implies wacli has a reconciliation path for missed messages; a dropped receipt is unrecoverable. Source: wacli `internal/app/webhook.go`.
- One POST attempt only: a non-2xx response, network error, or timeout (5s request timeout) is logged as `sync_webhook_failed` and not retried. Source: wacli `internal/app/webhook.go` (`syncWebhookRequestTimeout = 5 * time.Second`, `postSyncWebhookEvent`).
- Signing: `X-Wacli-Signature: sha256=<hex>` over the raw JSON body when `--webhook-secret` is set. Source: wacli `internal/app/webhook.go` and `docs/sync.md`.
- Event selection: `--webhook-events message,receipt,chat_presence`; default is messages only. Message payloads deliberately omit `EventType` so legacy consumers keep the identical body; receipt and chat-presence payloads carry `EventType`. Source: wacli `internal/app/webhook_events.go` and `docs/sync.md`.
- Message payload shape: flat JSON with PascalCase fields, e.g. `{"Chat":"15551234567@s.whatsapp.net","ID":"3EB0...","SenderJID":"...","Timestamp":"...","FromMe":false,"Text":"hi","ChatName":"Alice"}`. `ChatName` is included when a locally resolved chat name exists. Source: wacli `docs/sync.md` and `internal/wa/messages.go` (`ParsedMessage`).
- Private-network delivery is supported via `--webhook-allow-private`; without it, redirects are refused and only safe destinations are used. Source: wacli `internal/app/webhook.go` (`syncWebhookPrivateHTTPClient`, `newSyncWebhookSafeHTTPClient`, `http.ErrUseLastResponse`).
- The running service on yusoofs-lighthouse is `wacli-sync.service` (enabled and active) and its command already includes webhook flags with private-network delivery enabled. Verified live on 2026-08-09.
- On the machine that authenticates the WhatsApp account, sync captures incoming and outgoing messages (`FromMe=true` for messages sent from other linked devices), status broadcasts in `status_messages`, and call metadata in `call_events`. Source: wacli `docs/sync.md`.
- Consequence for the design: wacli is a reliable event *source* but not a reliable *delivery* channel. The durable outbox must sit after the wacli webhook so a dropped or failed POST cannot lose a message, and deduplication must be keyed on stable message IDs.

## Himalaya v1.2.0 (email)

- Backends: IMAP, SMTP, JMAP, Gmail REST, Microsoft Graph (Outlook / Microsoft 365), and Maildir. Source: pimalaya/himalaya README.
- Shared backend-agnostic commands include `mailbox list`, `envelope list`, `envelope search`, `flag add`, `message copy`, `message read`, and `attachment download`. Source: pimalaya/himalaya README.
- `envelope list` defaults to the INBOX mailbox, orders by date descending, and supports paging (`-p N`, `--page-size N`). Source: himalaya `src/shared/envelope/list.rs`.
- All commands support JSON output (`-o json`), which is the scripting contract. Message IDs are mailbox-specific; the `message-id` header is the stable cross-mailbox key. Source: pimalaya/himalaya README.
- `message read` is side-effect-free: it does not mark messages as seen. Source: pimalaya/himalaya README.
- There is no dedicated `watch` or IDLE command in the v1.2.0 CLI, but the configuration supports `watch-cmds`: a shell command list executed when changes occur on the IMAP server (used in the documented "new messages counter" recipe). Source: pimalaya/himalaya wiki (Tips:new-msgs-counter).
- Protocol-specific commands exist (e.g. `himalaya msgraph message list --folder inbox`, `himalaya imap raw ...`). OAuth 2.0 via an external helper is the supported auth path for Microsoft endpoints because basic authentication is retired. Source: pimalaya/himalaya README.
- The lighthouse `himalaya` binary is v1.2.0 with a mode-0600 config file; no service, timer, or watcher currently uses it. Verified live on 2026-08-09.
- Consequence for the design: Himalaya supports a poller (envelope search/list + JSON) with stable dedup keys (`Message-ID`) and read-without-marking, or IMAP IDLE through `watch-cmds` if the config supports a long-running watcher. Both paths need the durable outbox.

## m365 v11.9.0 (Microsoft 365 CLI) and Microsoft Graph

- The m365 poller on lighthouse (`~/.hermes/scripts/m365_poller.py`) runs every two minutes as `m365-poller.timer` (enabled and active; last run succeeded on 2026-08-09). It reads Outlook mail via Graph `$filter=receivedDateTime gt <cursor>` and Teams chats via `/me/chats` plus `/me/chats/{id}/messages`, deduplicates with a persistent seen-IDs file, and marks IDs seen only after the destination accepts the POST. Verified live on 2026-08-09.
- Microsoft Graph change notifications are a push model with webhook delivery: the endpoint must be publicly reachable, respond within 3 seconds, and the service retries failed deliveries for up to 4 hours with exponential backoff. Endpoints marked slow (more than 10% slow responses in a 10-minute window) are throttled and can drop notifications that cannot be recovered. Source: Microsoft Learn "Receive change notifications through webhooks" (change-notifications-delivery-webhooks).
- Subscriptions require renewal: Outlook messages support at most 10,080 minutes (~7 days), and rich notification (resource data) subscriptions are limited to 1,440 minutes (1 day). Teams channel/chat subscriptions are limited to 4,320 minutes (3 days), and requesting more than 1 hour requires a `lifecycleNotificationUrl`. Source: Microsoft Graph change-notifications-subscription-lifetime and teams-changenotifications-chatmessage.
- Lifecycle notifications (`reauthorizationRequired`, `subscriptionRemoved`, `missed`) exist for Outlook and Teams chat messages; ignoring them pauses delivery and the recommended recovery is a delta query resync. Source: Microsoft Learn "Reduce missing change notifications and removed subscriptions" (change-notifications-lifecycle-events).
- Delta query is the pull alternative: for Outlook messages, `GET /me/mailFolders/{id}/messages/delta` with opaque `$skiptoken`/`$deltatoken` state; only `receivedDateTime ge/gt` filters are supported; tokens are valid for an unfixed period bounded by server cache capacity, and a 410 or `syncStateNotFound` requires a full resync. Source: Microsoft Graph delta-query-overview, delta-query-messages, message-delta.
- Teams chat delta exists: `GET /users/{id|user-principal-name}/chats/getAllMessages/delta`, `$top` max 50, `$deltatoken`/`$skiptoken` state, with replay possible and reset (410) handling required. Source: Microsoft Graph chatmessage-delta.
- Throttling: Teams "other GET" calls are limited to 30 rps per app per tenant, 1,500 rps across tenants, and 1 rps per chat/channel resource. Source: Microsoft Graph throttling-teams include.
- The poller pattern already used on lighthouse (timestamp cursor + seen IDs + delta-capable endpoints) is consistent with Microsoft's documented guidance for combining change notifications with delta queries to recover missed changes.

## Hermes v0.20.0 (gateway on yusoofs-macbook)

- The gateway runs as a launchd agent `ai.hermes.gateway` using the Hermes-owned venv Python; verified live on 2026-08-09 (`launchctl print gui/501/ai.hermes.gateway`, PID active).
- The webhook platform adapter (`gateway/platforms/webhook.py`) is an aiohttp server that validates HMAC signatures, transforms payloads into agent prompts, and routes responses back to the source or another configured platform.
- Signature validation: `X-Hub-Signature-256: sha256=<hex>` (GitHub format), GitLab token, Svix, and generic HMAC (V2 with timestamp replay protection; legacy V1 body-only is deprecated but accepted with a warning). A secret is required per route unless the explicit test-only `INSECURE_NO_AUTH` value is set. Source: `gateway/platforms/webhook.py`.
- Route lifecycle: routes live in `webhook_subscriptions.json`, hot-reloaded on each POST (mtime-gated), and a route with `enabled: false` rejects incoming events with 403 while keeping config intact. Source: `gateway/platforms/webhook.py` (verified at current checkout).
- Delivery safety: per-route rate limiting (default 30/minute, configurable via `webhook.extra.rate_limit`), an idempotency cache that prevents duplicate agent runs on webhook retries, and body size limits checked before reading. Source: `gateway/platforms/webhook.py`.
- `deliver_only: true` skips the agent entirely and delivers the rendered prompt as the message, intended for push notifications with zero LLM cost. Source: `gateway/platforms/webhook.py` module docstring.
- Delivery targets include GitHub comments, Telegram, Slack, and others via `deliver` / `deliver_extra`. Source: `gateway/platforms/webhook.py` module docstring.
- Consequence for the design: Hermes webhooks can receive signed pushes with dedup and rate limits, but on a sleeping MacBook they cannot be the primary delivery path. The lighthouse durable outbox plus pull is consistent with Hermes' own webhook contract, and `deliver_only` can later act as a wake-up signal without model cost.

## Recommended design consequence

- Put the durable, acknowledged outbox on yusoofs-lighthouse between the sources and Hermes.
- Treat wacli webhooks, Himalaya polling, and the m365 poller as producers that *enqueue*; never as the system of record for delivery.
- Deduplicate on stable IDs: WhatsApp message ID, email `Message-ID`, Graph message/chat-message IDs.
- Use Graph delta queries (or timestamp cursors as the current poller does) for catch-up after any offline window, since change notifications alone can drop or lose events.
