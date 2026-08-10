# Secret inventory and rotation (T02)

Every secret the inbound pipeline uses, where it lives, who touches it, and how
to rotate it. No values are recorded here. All files are mode 0600 and outside
git.

| Secret | Host | Path | Created by | Rotate |
|---|---|---|---|---|
| Outbox bearer token | lighthouse | `~/.hermes/outbox/token` | outbox first run (auto) | delete file, restart outbox, update producers |
| Outbox Fernet key | lighthouse | `~/.hermes/outbox/key` | outbox first run (auto) | delete file, restart outbox (re-encrypt or drain first) |
| opencode-go API key | lighthouse | `~/.pi/agent/auth.json` (`opencode-go` provider entry; Pi also accepts `OPENCODE_API_KEY`) | wizard `provision-opencode-go-key.sh` | re-run the wizard |
| wacli webhook secret | lighthouse | inline in `~/.config/systemd/user/wacli-sync.service` | wacli setup | regenerate, update unit, restart service |
| m365 token | lighthouse | `~/.hermes/m365_poller.env` | m365 CLI auth | `m365 login` again |
| Telegram chat id | MacBook | `~/.hermes/config.yaml` | Hermes setup | edit config |

## Provisioning the opencode-go key

```sh
bash services/secrets/provision-opencode-go-key.sh
```

Run from a MacBook checkout. Opens the Zen console, captures the key (hidden),
merges it into `~/.pi/agent/auth.json` on lighthouse as the `opencode-go`
provider entry (Pi's documented auth contract; existing providers are
preserved, file mode 0600), and verifies it with one call to the Go model list
endpoint. Pi also accepts the key as the `OPENCODE_API_KEY` environment
variable.

## Guards

- No secret may appear in git, issue bodies, or logs. The wizard never echoes
  the key.
- Rotation changes are live-host mutations: confirm the exact target and
  consequence before running.
- The outbox key rotation invalidates stored ciphertext; drain or re-encrypt
  before rotating.
