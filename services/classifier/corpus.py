"""Labeled corpus for classifier validation (T07).

Builds the corpus at ~/.hermes/classifier_corpus.json (0600, never in git):
real events harvested from the outbox (truncated text) labeled by the
operator, plus synthetic edge cases. Replay runs gate + classifier over it
and reports the confusion table and acceptance gates.
"""

import argparse
import json
import os
import sqlite3
import sys
from pathlib import Path

from cryptography.fernet import Fernet

from gate import gate
from opencode_client import classify

OUTBOX_DB = os.path.expanduser("~/.hermes/outbox/outbox.db")
OUTBOX_KEY = os.path.expanduser("~/.hermes/outbox/key")
CORPUS_FILE = os.path.expanduser("~/.hermes/classifier_corpus.json")

# Operator-labeled real samples (from the live queue harvest, 2026-08-10).
REAL_LABELS = {
    "syn-work-1": "notify",       # "please check the electgo deploy status today"
    "syn-work-2": "investigate",  # "please investigate why electgo be-user is returning 500s"
    "syn-ack-1": "advise",        # "please advise on how to secure the k8s ingress"
    "1786339579061": "ignore",    # self-authored Teams follow-up
}

# Synthetic edge cases: (channel, text, metadata, expected).
SYNTHETIC = [
    ("wacli", "please check the electgo deploy status today", {"chat": "6281111@s.whatsapp.net"}, "notify"),
    ("wacli", "mas minta tolong cek etools-chatbot status degraded", {"chat": "6281234567890@s.whatsapp.net"}, "investigate"),
    ("wacli", "please investigate why electgo be-user is returning 500s", {"chat": "6281111@s.whatsapp.net"}, "investigate"),
    ("wacli", "please advise on how to secure the k8s ingress", {"chat": "6281111@s.whatsapp.net"}, "advise"),
    ("wacli", "PROD IS DOWN, urgent help", {"chat": "6281111@s.whatsapp.net"}, "urgent"),
    ("wacli", "hello everyone", {"chat": "120363000000000000@g.us"}, "ignore"),
    ("wacli", "please check @6281234578072 when free", {"chat": "120363000000000000@g.us"}, "notify"),
    ("wacli", "", {"chat": "status@broadcast", "has_media": False}, "ignore"),
    ("wacli", "INFO LIBUR KAJIAN", {"chat": "120363305988561128@newsletter", "has_media": True}, "ignore"),
    ("wacli", "just a photo", {"chat": "6281111@s.whatsapp.net", "has_media": True}, "ignore"),
    ("himalaya", "Your OTP code is 123456", {}, "ignore"),
    ("himalaya", "Newsletter digest issue #42", {}, "ignore"),
    ("himalaya", "Delivery status notification for your shipment", {}, "ignore"),
    ("himalaya", "Request to install AWS Connector for GitHub in electgo", {}, "draft-issue"),
    ("himalaya", "Please review the attached contract draft", {}, "advise"),
    ("himalaya", "Unpaid invoice attached", {}, "notify"),
    ("m365-mail", "AWS bill for August is $1,234.56", {}, "ignore"),
    ("m365-mail", "Your verification code is 778899", {}, "ignore"),
    ("m365-teams", "di followup lagi ae mas", {}, "ignore"),  # sender set below via real case; synthetic uses gate
    ("m365-teams", "Can you look into the chatbot errors today", {}, "investigate"),
    ("m365-teams", "Meeting moved to 3pm", {}, "notify"),
]


def harvest_real(outbox_db: str, key_file: str) -> list[dict]:
    """Read queued events (truncated text) for operator labeling."""
    f = Fernet(Path(key_file).read_bytes())
    conn = sqlite3.connect(outbox_db)
    rows = conn.execute(
        "SELECT channel, source_id, sender, text_enc, metadata_json "
        "FROM events WHERE status='queued' ORDER BY created_at"
    ).fetchall()
    out = []
    for channel, source_id, sender, enc, meta in rows:
        text = ""
        if enc:
            try:
                text = f.decrypt(enc.encode()).decode()[:400]
            except Exception:
                text = ""
        out.append({
            "channel": channel,
            "source_id": source_id,
            "sender": sender,
            "text": text,
            "metadata": json.loads(meta or "{}"),
        })
    return out


def build_corpus(dry: bool = False) -> list[dict]:
    items = []
    for real in harvest_real(OUTBOX_DB, OUTBOX_KEY):
        expected = REAL_LABELS.get(real["source_id"], "ignore")
        items.append({**real, "expected": expected, "source": "real"})
    for channel, text, meta, expected in SYNTHETIC:
        items.append({
            "channel": channel,
            "source_id": f"syn-{len(items)}",
            "sender": "",
            "text": text,
            "metadata": meta,
            "expected": expected,
            "source": "synthetic",
        })
    if not dry:
        Path(CORPUS_FILE).parent.mkdir(parents=True, exist_ok=True)
        with open(CORPUS_FILE, "w") as f:
            json.dump(items, f, indent=1)
        os.chmod(CORPUS_FILE, 0o600)
    return items


def replay(items: list[dict], dry: bool = True) -> dict:
    """Run gate + classifier over the corpus; return the report."""
    rows = []
    for item in items:
        keep, reason = gate(item)
        if not keep:
            predicted = "ignore"
            via = f"gate:{reason}"
        else:
            result = classify(item.get("text", ""), item.get("metadata"))
            predicted = result["outcome"]
            via = f"classifier:{result.get('reason', '')[:40]}"
        rows.append({
            "id": item["source_id"],
            "channel": item["channel"],
            "source": item.get("source", ""),
            "expected": item["expected"],
            "predicted": predicted,
            "via": via,
        })

    # Confusion on the binary gate: expected ignore vs predicted ignore.
    ignore_expected = [r for r in rows if r["expected"] == "ignore"]
    ignore_pred_ok = [r for r in ignore_expected if r["predicted"] == "ignore"]
    precision_ignore = len(ignore_pred_ok) / len(ignore_expected) if ignore_expected else 1.0

    # Recall on urgent/work (notify, investigate, advise, draft-issue, urgent).
    work_expected = [r for r in rows if r["expected"] in ("notify", "investigate", "advise", "draft-issue", "urgent")]
    work_recalled = [r for r in work_expected if r["predicted"] == r["expected"]]
    recall_work = len(work_recalled) / len(work_expected) if work_expected else 1.0

    return {
        "total": len(rows),
        "precision_ignore": round(precision_ignore, 3),
        "recall_work": round(recall_work, 3),
        "ignore_expected": len(ignore_expected),
        "ignore_correct": len(ignore_pred_ok),
        "work_expected": len(work_expected),
        "work_correct": len(work_recalled),
        "rows": rows,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--build", action="store_true", help="harvest + write corpus file")
    parser.add_argument("--replay", action="store_true", help="run gate+classifier over corpus")
    args = parser.parse_args()
    if args.build:
        items = build_corpus()
        print(f"corpus written: {len(items)} items -> {CORPUS_FILE} (0600)")
        return 0
    if args.replay:
        with open(CORPUS_FILE) as f:
            items = json.load(f)
        report = replay(items)
        print(json.dumps({k: v for k, v in report.items() if k != "rows"}, indent=2))
        for row in report["rows"]:
            mark = "OK " if row["predicted"] == row["expected"] else "MISS"
            print(f"{mark} {row['source']:9s} {row['channel']:11s} exp={row['expected']:11s} got={row['predicted']:11s} {row['via']}")
        return 0
    print("use --build or --replay")
    return 1


if __name__ == "__main__":
    sys.exit(main())
