"""Zero-token deterministic gate (T06).

Runs before any model call. Returns "drop" with a reason, or the event
unchanged for the classifier.
"""

NOISE_MARKERS = (
    "unsubscribe", "newsletter", "digest", "receipt", "otp",
    "verification code", "delivery status", "bounce", "your invoice",
    "payment received", "notification",
)

NO_REPLY_SENDERS = ("noreply", "no-reply", "no_reply", "donotreply")

# Operator escalation rule: reports of degraded/down/error/outage skip the
# LLM and classify directly as investigate (deterministic, zero tokens).
ESCALATION_MARKERS = (
    "degraded", " down", "erroring", "failing", "outage", "is down",
)


def forced_outcome(event: dict) -> str | None:
    """Return a forced verdict outcome for operator rules, else None."""
    text = (event.get("text") or "").lower()
    if any(marker in text for marker in ESCALATION_MARKERS):
        return "investigate"
    return None


def gate(event: dict) -> tuple[bool, str]:
    """Return (keep, reason). False means drop before any model call."""
    channel = event.get("channel", "")
    text = event.get("text") or ""
    sender = event.get("sender") or ""
    metadata = event.get("metadata") or {}
    chat = str(metadata.get("chat") or "")

    # System/bot/self-sent signals.
    if "<systemEventMessage" in text or "systemEventMessage" in text:
        return False, "system-event"
    if channel == "m365-teams" and ("yusoof.sh@dsg.id" in sender or sender.startswith("Yusoof")):
        return False, "self-authored"
    if channel == "wacli" and chat.endswith("@g.us") and "@6281234578072" not in text:
        return False, "group-non-mention"
    if chat == "status@broadcast":
        return False, "status-broadcast"
    if chat.endswith("@newsletter"):
        return False, "newsletter-chat"
    if sender.lower().startswith(NO_REPLY_SENDERS):
        return False, "no-reply-sender"

    # Content noise.
    lowered = text.lower()
    if any(marker in lowered for marker in NOISE_MARKERS):
        return False, "content-noise"

    # Link/attachment-only messages with no text.
    if not text.strip() and (metadata.get("has_media") or metadata.get("has_attachment")):
        return False, "media-only"

    return True, ""
