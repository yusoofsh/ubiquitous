# Classifier and token-budget validation strategy

Research for ticket "Choose the classifier and token-budget validation strategy". The accepted outcomes are: ignore, notify, advise, investigate, draft issue, urgent escalation. The accepted constraints are: filter known noise before any model runs; unknown senders get triage only; a full agent starts only for advise, investigate, draft issue, or urgent escalation.

## Deterministic gate (zero-token layer)

- Hard rules that run before any model call, implemented as a local allow/deny table:
  - Drop by source metadata: `FromMe`, system events (`<systemEventMessage/>` in Teams), receipts, typing/presence events, bot senders, and senders on a blocklist.
  - Drop by content signature: newsletters, receipts/OTP mail, delivery notifications, automated alert subjects, and link-only or media-only messages when the channel is set to text-only triage.
  - Drop group messages without a mention (WhatsApp) and Teams messages that are not direct mentions, per the accepted scope.
  - Allowlist and blocklist live in a config file (e.g. `~/.hermes/inbound_policy.yaml`); changes apply without code changes and are part of the approval-gated surface.
- Rationale: all of these are exact string or field matches; none need a model, and each prevented model call saves the full context cost of that message.

## Small classifier layer

- Use a small, cheap model call (single-shot, no tools) on the remaining messages only, with a constrained output: one of the six outcomes plus a one-line reason and a confidence band.
- Evidence rules for the classifier:
  - Sender trust from the allowlist/known-contacts table (not inferred from the body).
  - Request heuristics: question/imperative forms, project and repository keywords, urgency markers (deadline, down, outage, urgent), and attachment/link presence as metadata only.
  - Repository hint: keywords that map to the known organization/repository table built during the routing decision.
- Bounding rules:
  - The classifier prompt is fixed and short; the model receives a truncated text field (e.g. first 4,000 characters) plus sender trust, channel, and timestamp metadata, never attachments.
  - Output schema is enforced (JSON with a single outcome enum); anything malformed falls back to `needs triage` rather than being guessed.
  - Unknown sender + low confidence always maps to `needs triage` (accepted Q15), which costs the small classifier call only.

## Full-agent gate

- A full agent session starts only when the outcome is advise, investigate, draft issue, or urgent escalation, and only after the small classifier assigned that outcome.
- The full agent prompt carries the normalized event (metadata + text), the outcome, and the allowed action set from the capability matrix; it does not reclassify.

## Evaluation corpus and false-negative control

- Build a labeled local corpus of 100-200 recent real messages across the three channels (metadata only where content is sensitive; synthetic equivalents for sensitive samples), labeled against the six outcomes plus `needs triage`.
- Acceptance criteria to validate before rollout:
  - Precision on `ignore`: >= 95% (i.e. almost nothing real gets dropped).
  - Recall on urgent escalation and work requests: 100% on the corpus (false negatives here are the expensive failure).
  - All `needs triage` outcomes are reviewable in the Telegram triage queue, so low-confidence items are never silently dropped.
- A dry-run mode replays the corpus through the deterministic gate and classifier without delivering anything, producing a confusion table; this is the acceptance evidence for the classifier ticket and for the final acceptance ticket.

## Cost model

- Token spend is bounded by construction: deterministic gate for every message, small classifier for the remainder, full agent only for the four high-value outcomes.
- Per-message expected cost: 0 tokens for noise, small-classifier tokens for the rest, full-agent tokens only on the small fraction that qualifies.
- Budget guardrails to confirm in the operating-controls ticket: daily token budget with hard stop, per-day classifier cap, and a Telegram alert when the budget is near exhaustion.
