#!/usr/bin/env python3
"""Hermes issue worker: work inbound-classified issues to closure (goal).

Polls yusoofsh/ubiquitous for open inbound-classified issues, claims one,
dispatches a Hermes agent session to work it, posts progress to the
Telegram/Discord monitoring thread, requests closure approval, and closes
the issue on approval.

Approval gates: Hermes runs with --safe-mode so dangerous commands prompt
for approval; issue closure requires an explicit `approve` reply as a
comment on the issue (the monitoring thread tells the operator where to
reply, keeping Hermes' Telegram polling untouched). Client-org repos are
out of scope (ubiquitous only).
"""

import argparse
import fcntl
import json
import os
import subprocess
import sys
import time
from pathlib import Path

REPO = os.environ.get("WORKER_REPO", "yusoofsh/ubiquitous")
LABEL = os.environ.get("WORKER_LABEL", "inbound-classified")
IN_PROGRESS_LABEL = "in-progress"
CHECKOUT = os.environ.get(
    "WORKER_CHECKOUT", os.path.expanduser("~/Developer/Playground/ubiquitous")
)
THREAD_TARGET = os.environ.get("THREAD_TARGET", "telegram")
STATE_FILE = os.path.expanduser("~/.hermes/issue_worker_state.json")
LOCK_FILE = os.path.expanduser("~/.hermes/issue_worker.lock")
STALE_WORKING_SECONDS = 7200  # 2h without progress => re-dispatch


def load_state() -> dict:
    try:
        with open(STATE_FILE) as f:
            return json.load(f)
    except Exception:
        return {"current": None, "history": []}


def save_state(state: dict) -> None:
    Path(STATE_FILE).parent.mkdir(parents=True, exist_ok=True)
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=1)


def gh(*args: str) -> str:
    r = subprocess.run(
        ["gh", *args], capture_output=True, text=True, timeout=60
    )
    if r.returncode != 0:
        raise RuntimeError(f"gh {' '.join(args)}: {r.stderr[:300]}")
    return r.stdout.strip()


def open_issues() -> list[dict]:
    out = gh(
        "issue", "list", "--repo", REPO, "--label", LABEL,
        "--state", "open", "--json", "number,title,body,url",
    )
    return json.loads(out)


def claim(issue: dict) -> None:
    gh(
        "issue", "edit", str(issue["number"]), "--repo", REPO,
        "--add-label", IN_PROGRESS_LABEL,
        "--add-assignee", "@me",
    )


def post_thread(text: str) -> bool:
    r = subprocess.run(
        ["hermes", "send", "--to", THREAD_TARGET, "--quiet", text],
        capture_output=True, text=True, timeout=60,
    )
    return r.returncode == 0


def dispatch_hermes(issue: dict) -> tuple[bool, str]:
    """Run a Hermes agent session to work the issue. Returns (ok, tail)."""
    prompt = (
        f"Work on GitHub issue #{issue['number']} in this checkout. "
        f"Title: {issue['title']}\n\n"
        f"Body: {issue['body'] or '(empty)'}\n\n"
        "Investigate, plan, implement, and test the request. Do NOT close "
        "the issue yourself. When done, report a summary with what changed "
        "and how it was verified."
    )
    cmd = [
        "hermes", "-z", prompt,
        "--in", CHECKOUT,
        "--safe-mode",
        "--no-restore-cwd",
    ]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=3600)
    tail = (r.stdout or "")[-2000:] + (r.stderr or "")[-500:]
    return r.returncode == 0, tail


def parse_approval_reply(text: str, issue_number: int) -> bool:
    """True when the operator approved closing this issue."""
    t = text.strip().lower()
    return f"approve #{issue_number}" in t or (
        t == f"approve {issue_number}"
    )


def close_issue(number: int, comment: str) -> None:
    state_now = json.loads(gh(
        "issue", "view", str(number), "--repo", REPO,
        "--json", "state",
        "--jq", ".state",
    ))
    if state_now == "CLOSED":
        return  # already closed; nothing to do
    gh("issue", "comment", str(number), "--repo", REPO, "--body", comment)
    gh("issue", "close", str(number), "--repo", REPO, "--reason", "completed")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--interval", type=float, default=120.0)
    args = parser.parse_args()

    # Single instance: refuse to start when another worker holds the lock.
    lock = open(LOCK_FILE, "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print("another worker instance is running; exiting", file=sys.stderr)
        return 0

    state = load_state()
    while True:
        current = state.get("current")
        if current and current.get("status") == "awaiting-approval":
            # Approval is a comment on the issue: "approve #<number>".
            comments = gh(
                "issue", "view", str(current["number"]), "--repo", REPO,
                "--json", "comments",
                "--jq", "[.comments[].body] | join(\"\\n\")",
            )
            if parse_approval_reply(comments, current["number"]):
                close_issue(
                    current["number"],
                    f"Closed by Hermes after operator approval. "
                    f"Summary: {current.get('summary', '')[:500]}",
                )
                post_thread(
                    f"[closed] #{current['number']} {current.get('title', '')} — "
                    "approved via issue comment"
                )
                state["history"].append(current)
                state["current"] = None
                save_state(state)

        if current and current.get("status") == "working":
            # A previous instance may have died mid-dispatch. If the claim
            # went stale, release it back to the queue by clearing state so
            # this instance re-claims (and re-dispatches) the issue.
            elapsed = time.time() - current.get("started", time.time())
            if elapsed > STALE_WORKING_SECONDS:
                print(
                    f"stale working state for #{current['number']} "
                    f"({elapsed:.0f}s); re-claiming",
                    file=sys.stderr,
                )
                state["current"] = None
                save_state(state)

        if not state.get("current"):
            issues = open_issues()
            if issues:
                issue = issues[0]
                if args.dry_run:
                    print(f"[dry-run] would claim #{issue['number']} {issue['title']}")
                else:
                    claim(issue)
                    state["current"] = {
                        "number": issue["number"],
                        "title": issue["title"],
                        "status": "working",
                        "started": time.time(),
                    }
                    save_state(state)
                    post_thread(
                        f"[working] #{issue['number']} {issue['title']}"
                    )
                    ok, tail = dispatch_hermes(issue)
                    state["current"] = {
                        **state["current"],
                        "status": "awaiting-approval",
                        "summary": (
                        "completed" if ok else "failed, see session log"
                        ),
                    }
                    save_state(state)
                    post_thread(
                        f"[needs approval] #{issue['number']} {issue['title']} — "
                        "reply `approve #<number>` to close."
                    )

        if args.once:
            break
        time.sleep(args.interval)
    return 0


if __name__ == "__main__":
    sys.exit(main())
