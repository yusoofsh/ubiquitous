# Pi agent adherence to synced ~/.agents (T02)

The lighthouse Pi agent must follow the chezmoi-synced agent tree, not a local
copy. Verified contract from pi.dev docs:

- Pi loads global instructions from `~/.pi/agent/AGENTS.md` at startup.
- Pi discovers skills under `~/.pi/agent/skills/` (directories with SKILL.md,
  recursively).
- Pi records project trust in `~/.pi/agent/trust.json` and consults
  `defaultProjectTrust` in `~/.pi/agent/settings.json`; a headless RPC agent
  needs `"always"` there or it stalls on a trust prompt.

## Current state on lighthouse (verified 2026-08-10)

- `~/.pi/agent/AGENTS.md` -> `~/.agents/AGENTS.md` (symlink; content byte-identical).
- `~/.pi/agent/skills/` holds 41 symlinks into `~/.agents/skills/<skill>` plus
  pi-only skills kept as real dirs (`code-review-excellence`, `create-cli`).
- `skill-cleaner` was a stale regular copy; replaced with a symlink, previous
  copy archived at `~/.pi/agent/skills/.skill-cleaner.old.<ts>`.
- Pre-existing dangling `stop-slop` symlink (target removed upstream, merged
  into `humanize`) archived at `~/.pi/agent/skills/.stop-slop.dangling.old`.

## When installing Pi (T06)

1. Install Node >= 22.19 via mise, then
   `npm install -g --ignore-scripts @earendil-works/pi-coding-agent`.
2. Write `~/.pi/agent/settings.json` with `"defaultProjectTrust": "always"`.
3. Verify: `pi --mode rpc` starts and the opencode-go provider resolves from
   `auth.json`.

The symlinks mean any chezmoi push to `~/.agents` is picked up by Pi on the
next session; never copy the tree into `~/.pi/agent` again.
