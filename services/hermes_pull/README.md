# Hermes puller (T08)

Delivers classified outbox events into Hermes for Telegram/Discord delivery.

## How it works

1. Lighthouse classifier holds actionable events in the outbox (`classified`
   state) instead of acking them.
2. This puller on the MacBook polls `/next-classified` every 2 minutes.
3. Each event is POSTed to the local Hermes gateway webhook route
   `inbound-classified`, signed with `X-Hub-Signature-256`.
4. Hermes' webhook route uses `deliver_only` + `deliver: telegram` so the
   classified text reaches the operator chat with Hermes' own credentials.
5. The outbox event is acked only after Hermes accepts the POST.

## Secrets

Both values live in `~/.hermes/.env` (already 0600, outside git, shared with
the Hermes gateway):

```
OUTBOX_TOKEN=<bearer token from lighthouse ~/.hermes/outbox/token>
HERMES_WEBHOOK_SECRET=<route secret>
```

Environment variables override the file for testing.

## Hermes route

Register with `hermes --cli webhook subscribe`:

```
route: inbound-classified
secret: <route secret>
deliver: telegram
deliver_only: true
prompt: "{{payload.text}}"
```

## launchd

`com.yusoofsh.hermes-pull.plist` (StartInterval 120, KeepAlive false) runs
`hermes_pull.py --interval 120`.
