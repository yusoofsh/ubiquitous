#!/usr/bin/env python3
"""Hermes issue worker: work inbound-classified issues to closure (goal).

Runs as a Hermes cron job (--no-agent --script --deliver telegram). Each tick
is one state-machine pass:

1. working + dispatch PID dead -> move to awaiting-approval, read the dispatch
   result file for the summary, print "[needs approval] ..." (cron delivers
   stdout to the thread).
2. awaiting-approval + "approve #N" comment -> close, print "[closed] ...".
3. idle -> claim the oldest open inbound-classified issue, spawn the Hermes
   dispatch detached (PID + result file), print "[working] ...".

Empty stdout = silent tick. The dispatch never blocks a tick: it runs
detached with start_new_session, its PID is recorded in state, and its output
goes to ~/.hermes/issue_worker/dispatch.out. Approval gates: Hermes runs with
--safe-mode; closure requires the operator's "approve #N" comment. Client-org
repos are out of scope (ubiquitous only).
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
    "WORKER_CHECKOUT", os.path.expanduser("/Users/yusoofsh/ubiquitous")
)
STATE_FILE = os.path.expanduser("~/.hermes/issue_worker_state.json")
LOCK_FILE = os.path.expanduser("~/.hermes/issue_worker.lock")
RESULT_DIR = os.path.expanduser("~/.hermes/issue_worker")
DISPATCH_GRACE_SECONDS = 20  # wait after spawn before treating pid as dead
STALE_WORKING_SECONDS = 7200  # 2h without a live pid => re-claim
HERMES_BIN = os.environ.get(
    "HERMES_BIN",
    "/Users/yusoofsh/.hermes/hermes-agent/venv/bin/python "
    "/Users/yusoofsh/.hermes/hermes-agent/hermes",
)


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


def dispatch_hermes(issue: dict) -> int:
    """Spawn a detached Hermes agent session; returns its PID."""
    prompt = (
        f"Work on GitHub issue #{issue['number']} in this checkout. "
        f"Title: {issue['title']}\n\n"
        f"Body: {issue['body'] or '(empty)'}\n\n"
        "Investigate, plan, implement, and test the request. Do NOT close "
        "the issue yourself. When done, report a summary with what changed "
        "and how it was verified."
    )
    # Run Hermes via the venv python so imports resolve, mirroring how the
    # launchd gateway runs it (VIRTUAL_ENV + venv/bin on PATH).
    cmd = HERMES_BIN.split() + [
        "-z", prompt,
        "--in", CHECKOUT,
        "--safe-mode",
        "--no-restore-cwd",
    ]
    Path(RESULT_DIR).mkdir(parents=True, exist_ok=True)
    # Truncate per dispatch so the result file only ever holds this issue's
    # output; otherwise a later dispatch inherits the previous issue's
    # summary and the approval message shows the wrong work.
    out = open(Path(RESULT_DIR) / "dispatch.out", "w")
    err = open(Path(RESULT_DIR) / "dispatch.err", "w")
    proc = subprocess.Popen(
        cmd, stdout=out, stderr=err, start_new_session=True,
    )
    return proc.pid


def read_dispatch_result() -> str:
    path = Path(RESULT_DIR) / "dispatch.out"
    if not path.exists():
        return ""
    return path.read_text(errors="replace")[-2000:]


def parse_approval_reply(text: str, issue_number: int) -> bool:
    """True when the operator approved closing this issue."""
    t = text.strip().lower()
    return f"approve #{issue_number}" in t or (
        t == f"approve {issue_number}"
    )


def close_issue(number: int, comment: str) -> None:
    state_now = gh(
        "issue", "view", str(number), "--repo", REPO,
        "--json", "state",
        "--jq", ".state",
    ).strip()
    if state_now == "CLOSED":
        return
    gh("issue", "comment", str(number), "--repo", REPO, "--body", comment)
    gh("issue", "close", str(number), "--repo", REPO, "--reason", "completed")


def tick() -> str:
    """One state-machine pass. Returns the thread message ("" = silent)."""
    state = load_state()
    current = state.get("current")
    out = ""

    if current and current.get("status") == "working":
        pid = current.get("dispatch_pid")
        elapsed = time.time() - current.get("started", time.time())
        pid_alive = False
        if pid:
            try:
                os.kill(pid, 0)
                # A zombie still answers kill(pid, 0) as alive; check the
                # process state explicitly so finished dispatches advance.
                ps = subprocess.run(
                    ["ps", "-o", "state=", "-p", str(pid)],
                    capture_output=True, text=True, timeout=10,
                )
                state_char = ps.stdout.strip()
                pid_alive = state_char and not state_char.startswith("Z")
            except OSError:
                pid_alive = False
        if (elapsed > DISPATCH_GRACE_SECONDS and not pid_alive) or (
            elapsed > STALE_WORKING_SECONDS
        ):
            current["status"] = "awaiting-approval"
            current["summary"] = read_dispatch_result()[:300] or "completed"
            save_state(state)
            out = (
                f"#{current['number']} {current['title']} [needs approval] — "
                "reply `approve #<number>` on the issue to close."
            )

    if current and current.get("status") == "awaiting-approval":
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
            state["history"].append(current)
            state["current"] = None
            save_state(state)
            out = (
                f"#{current['number']} {current.get('title', '')} [closed] — "
                "approved via issue comment"
            )

    if not state.get("current"):
        issues = open_issues()
        if issues:
            issue = issues[0]
            claim(issue)
            pid = dispatch_hermes(issue)
            state["current"] = {
                "number": issue["number"],
                "title": issue["title"],
                "status": "working",
                "started": time.time(),
                "dispatch_pid": pid,
            }
            save_state(state)
            out = f"#{issue['number']} {issue['title']} [working]"

    return out


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--interval", type=float, default=0.0)
    args = parser.parse_args()

    lock = open(LOCK_FILE, "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print("another worker instance is running; exiting", file=sys.stderr)
        return 0

    if args.dry_run:
        print(f"[dry-run] repo={REPO} checkout={CHECKOUT} "
              f"hermes={HERMES_BIN}")

    while True:
        message = tick()
        if message:
            print(message)
        if args.once or args.interval <= 0:
            break
        time.sleep(args.interval)
    return 0


if __name__ == "__main__":
    sys.exit(main())
