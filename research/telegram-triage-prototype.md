# Telegram triage and approval flow prototype

Interaction sketch for the accepted flow (Q9, Q10, Q11, Q12, Q14, Q15). This is a text prototype; the artifact is the interaction contract, not the implementation.

## Messages Hermes sends

1. Needs triage (Q15)

   `[Triage] <channel> from <sender> at <time>`  
   `Confidence too low to classify. No agent started.`  
   `Actions: [View metadata] [Reclassify] [Dismiss]`

2. Advice digest (Q12, 09:00 and 17:00 WIB)

   `[Digest] 3 advice items`  
   `1. <channel> <sender>: one-line summary`  
   `2. ...`  
   `Actions: [Details 1] [Details 2] [Details 3]`

3. Urgent escalation (immediate)

   `[Urgent] <channel> from <sender>`  
   `<summary>`  
   `Actions: [Start agent] [View source] [Dismiss]`

4. Issue preview (Q11)

   `[Issue draft] Repo: dsgid/electgo`  
   `Title: <title>`  
   `Body: <summarized body>`  
   `Labels: <labels> Assignee: <assignee>`  
   `Source: <channel> <source-id>`  
   `Agent: <planned agent>`  
   `Actions: [Approve exactly this] [Edit] [Discard]`

5. Approval result

   Approved: `Created <repo>#<number>` with link.  
   Rejected: `Discarded, nothing changed.`

6. Dead-letter alert (Q14)

   `[Dead-letter] 2 events after 5 failed attempts.`  
   `Actions: [Requeue] [Inspect audit] [Dismiss]`

## Operator replies

- `approve` approves only the exact preview shown. Any edited preview requires a new approval.
- `reclassify <outcome>` re-runs classification for a triage item.
- `requeue` moves dead-letter events back to the queue.
- `pause` and `stop` map to the two kill-switch levels (Q16).

## Guardrails

- Full agent starts only after the operator action for urgent items or after an approved triage outcome; never from message content alone.
- Approvals are one-shot and bound to the preview message id; a new or edited preview invalidates the prior approval.
- Draft replies are never sent; only the operator can send.
