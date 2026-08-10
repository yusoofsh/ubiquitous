"""Minimal opencode-go client for the classifier (T06).

Reads the API key from Pi's auth.json (the T02 contract) and speaks the
OpenAI-compatible chat completions endpoint.
"""

import json
import os
import re
import urllib.request

ENDPOINT = os.environ.get("OPENCODE_GO_ENDPOINT", "https://opencode.ai/zen/go/v1/chat/completions")
DEFAULT_MODEL = os.environ.get("OPENCODE_GO_MODEL", "deepseek-v4-flash")
AUTH_FILE = os.path.expanduser("~/.pi/agent/auth.json")

SYSTEM_PROMPT = (
    "Classify the inbound message. Reply with ONLY a JSON object: "
    '{"outcome": one of ignore, notify, advise, investigate, draft-issue, urgent, needs-triage, '
    '"reason": one short sentence, "confidence": 0-1}. '
    "ignore = noise/notification. notify = worth telling the operator. "
    "advise = operator wants advice. investigate = needs read-only research. "
    "draft-issue = actionable work for a repo. urgent = outage/time-sensitive. "
    "needs-triage = cannot decide."
)


def load_key() -> str:
    try:
        with open(AUTH_FILE) as f:
            return json.load(f).get("opencode-go", {}).get("key", "")
    except Exception:
        return ""


def classify(text: str, metadata: dict | None = None, model: str | None = None) -> dict:
    """One-shot classification call. Returns parsed outcome dict or needs-triage fallback."""
    key = load_key()
    if not key:
        return {"outcome": "needs-triage", "reason": "no opencode-go key", "confidence": 0.0}
    meta = json.dumps(metadata or {})
    model_id = (model or DEFAULT_MODEL).split("/")[-1]  # strip opencode-go/ prefix
    last_error = "unknown"
    for attempt in range(2):
        body = {
            "model": model_id,
            "messages": [
                {"role": "system", "content": SYSTEM_PROMPT},
                {"role": "user", "content": f"Metadata: {meta}\nMessage: {text[:4000]}"},
            ],
            "temperature": 0,
            "max_tokens": 600 if attempt else 200,
        }
        req = urllib.request.Request(
            ENDPOINT,
            data=json.dumps(body).encode("utf-8"),
            method="POST",
        )
        req.add_header("Content-Type", "application/json")
        req.add_header("Authorization", "Bearer " + key)
        req.add_header("User-Agent", "hermes-classifier/0.1 (lighthouse; +https://github.com/yusoofsh/ubiquitous)")
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            content = data["choices"][0]["message"].get("content") or ""
            content = re.sub(r"^```(?:json)?\s*|\s*```$", "", content.strip())
            parsed = json.loads(content)
            outcome = parsed.get("outcome", "needs-triage")
            if outcome not in ("ignore", "notify", "advise", "investigate", "draft-issue", "urgent", "needs-triage"):
                outcome = "needs-triage"
            return {
                "outcome": outcome,
                "reason": parsed.get("reason", ""),
                "confidence": float(parsed.get("confidence", 0.0)),
            }
        except Exception as exc:
            last_error = str(exc)
    return {"outcome": "needs-triage", "reason": f"classifier error: {last_error}", "confidence": 0.0}
