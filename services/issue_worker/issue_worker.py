#!/usr/bin/env python3
"""Hermes issue worker: work inbound-classified issues to closure (goal).

Runs as a Hermes cron job (--no-agent --script --deliver telegram,discord).
Each tick is one state-machine pass:

1. working + dispatch PID dead -> if the run died without a report, re-dispatch
   (up to MAX_DISPATCH_ATTEMPTS) instead of pretending it finished; otherwise
   move to awaiting-approval and print "[needs approval] ..." with the session
   id so the operator can inspect the transcript.
2. working + dispatch alive -> honor operator steering comments on the issue
   ("stop #N" kills the dispatch; "steer #N: <instruction>" kills it and
   re-dispatches with the instruction), and every HEARTBEAT_SECONDS print a
   live progress line from the session transcript.
3. awaiting-approval + "approve #N" comment -> close, print "[closed] ...".
4. idle -> claim the oldest open inbound-classified issue, spawn the Hermes
   dispatch detached (PID + result file + session id), print "[working] ...".

Empty stdout = silent tick. The dispatch never blocks a tick: it runs
detached with start_new_session, its PID is recorded in state, and its output
goes to ~/.hermes/issue_worker/dispatch.{out,err}. Closure requires the
operator's "approve #N" comment; the dispatch prompt carries an explicit
safety boundary because -z oneshot mode auto-approves tool actions. Client-org
repos are out of scope (ubiquitous only).
"""

import argparse
import fcntl
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

REPO = os.environ.get("WORKER_REPO", "yusoofsh/ubiquitous")
LABEL = os.environ.get("WORKER_LABEL", "inbound-classified")
IN_PROGRESS_LABEL = "in-progress"
CHECKOUT = os.environ.get(
    "WORKER_CHECKOUT", os.path.expanduser("/Users/yusoofsh/Developer/Playground/ubiquitous")
)
STATE_FILE = os.path.expanduser("~/.hermes/issue_worker_state.json")
LOCK_FILE = os.path.expanduser("~/.hermes/issue_worker.lock")
RESULT_DIR = os.path.expanduser("~/.hermes/issue_worker")
STATE_DB = os.path.expanduser("~/.hermes/state.db")
DISPATCH_GRACE_SECONDS = 20  # wait after spawn before treating pid as dead
STALE_WORKING_SECONDS = 7200  # 2h without a live pid => re-claim
HEARTBEAT_SECONDS = 600  # progress post cadence while working
MAX_DISPATCH_ATTEMPTS = 3  # re-dispatch when a run dies without a report
CLOSE_PROPAGATION_SECONDS = 90  # skip re-claiming an issue right after close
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
    tmp = Path(STATE_FILE).with_suffix(".tmp")
    with open(tmp, "w") as f:
        json.dump(state, f, indent=1)
    os.replace(tmp, STATE_FILE)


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


def dispatch_hermes(number: int, title: str, body: str, extra: str | None = None) -> int:
    """Spawn a detached Hermes agent session; returns its PID."""
    prompt = (
        f"Work on GitHub issue #{number} in this checkout. "
        f"Title: {title}\n\n"
        f"Body: {body or '(empty)'}\n\n"
        "Investigate, plan, implement, and test the request. Do NOT close "
        "the issue yourself. When done, report a summary with what changed "
        "and how it was verified.\n\n"
        "SAFETY BOUNDARY (non-negotiable): you may run read-only diagnostics "
        "and edit local files in this checkout. Do NOT send any external "
        "messages (email, WhatsApp, Telegram, Discord, Slack), do NOT modify "
        "production systems, do NOT push branches, open PRs, or merge, and do "
        "NOT change credentials. If the issue requires any of those, stop and "
        "report exactly that instead of doing it."
    )
    if extra:
        prompt += "\n\n" + extra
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


def read_dispatch_failed() -> bool:
    """True when the dispatch wrote an error (oneshot writes failure notes
    to stderr, which lands in dispatch.err)."""
    path = Path(RESULT_DIR) / "dispatch.err"
    return path.exists() and bool(path.read_text(errors="replace").strip())


def parse_approval_reply(text: str, issue_number: int) -> bool:
    """True when the operator approved closing this issue."""
    t = text.strip().lower()
    return f"approve #{issue_number}" in t or (
        t == f"approve {issue_number}"
    )


def parse_steer_reply(text: str, issue_number: int) -> tuple[str, str]:
    """(action, payload) from an operator comment while the dispatch runs.
    "stop #N" -> ("stop", ""); "steer #N: <instruction>" -> ("steer", ...).
    Anything else -> ("", "")."""
    t = text.strip()
    low = t.lower()
    if re.match(rf"^(steer|redirect)\s+#?{issue_number}\b", low):
        payload = re.sub(
            rf"^(steer|redirect)\s+#?{issue_number}\s*:?\s*", "", t,
            flags=re.IGNORECASE,
        ).strip()
        return ("steer", payload) if payload else ("", "")
    if low in (f"stop #{issue_number}", f"stop {issue_number}",
               f"abort #{issue_number}", f"abort {issue_number}"):
        return ("stop", "")
    return ("", "")


def _pid_alive(pid) -> bool:
    if not pid:
        return False
    try:
        os.kill(pid, 0)
        # A zombie still answers kill(pid, 0) as alive; check the process
        # state explicitly so finished dispatches advance.
        ps = subprocess.run(
            ["ps", "-o", "state=", "-p", str(pid)],
            capture_output=True, text=True, timeout=10,
        )
        state_char = ps.stdout.strip()
        return bool(state_char) and not state_char.startswith("Z")
    except OSError:
        return False


def _terminate_pid(pid) -> None:
    if not pid:
        return
    try:
        os.kill(pid, 15)
    except OSError:
        return
    try:
        time.sleep(2)
        if _pid_alive(pid):
            os.kill(pid, 9)
    except OSError:
        pass


def find_session_id(issue_number: int, after: float | None = None) -> str | None:
    """Locate the newest hermes session whose dispatch prompt names this issue.

    The dispatch prompt always starts with "Work on GitHub issue #N in this
    checkout." (user role, first message). A loose substring search is not
    enough: the operator's Discord conversation may mention the same issue
    and keep getting newer rows, hijacking the lookup. ``after`` (epoch)
    optionally requires the match to be newer than a dispatch start.
    """
    try:
        import sqlite3
        conn = sqlite3.connect(STATE_DB, timeout=5)
        where = "content LIKE ? AND role='user'"
        params = [f"Work on GitHub issue #{issue_number}%"]
        if after:
            where += " AND timestamp >= ?"
            params.append(after - 5)
        row = conn.execute(
            f"SELECT session_id FROM messages WHERE {where} "
            "ORDER BY rowid DESC LIMIT 1",
            params,
        ).fetchone()
        conn.close()
        return row[0] if row else None
    except Exception:
        return None


def session_progress(session_id: str) -> tuple[int, str]:
    """(message count, last assistant line) from the session transcript."""
    if not session_id:
        return 0, ""
    try:
        import sqlite3
        conn = sqlite3.connect(STATE_DB, timeout=5)
        count = conn.execute(
            "SELECT COUNT(*) FROM messages WHERE session_id=?",
            (session_id,),
        ).fetchone()[0]
        row = conn.execute(
            "SELECT content FROM messages WHERE session_id=? "
            "AND role='assistant' AND content IS NOT NULL AND content != '' "
            "ORDER BY rowid DESC LIMIT 1",
            (session_id,),
        ).fetchone()
        conn.close()
        lines = (row[0] if row else "").strip().splitlines()
        snippet = (lines[0] if lines else "")[:120]
        return count, snippet
    except Exception:
        return 0, ""


def issue_comments(number: int) -> list[dict]:
    try:
        out = gh(
            "issue", "view", str(number), "--repo", REPO,
            "--json", "comments",
            "--jq", "[.comments[] | {body, createdAt}]",
        )
        return json.loads(out) if out.strip() else []
    except Exception:
        return []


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


def _comment_time(comment: dict) -> float:
    try:
        return datetime.fromisoformat(
            (comment.get("createdAt") or "").replace("Z", "+00:00")
        ).timestamp()
    except Exception:
        return 0.0


def re_dispatch(current: dict, state: dict, note: str) -> None:
    """Kill nothing (caller already did), spawn a fresh dispatch for the
    issue, and reset the working fields."""
    prev_sid = current.get("session_id") or find_session_id(current["number"])
    extra = (
        f"NOTE: a previous dispatch (session {prev_sid}) died mid-work "
        "without a report. Continue from scratch; do not repeat steps that "
        "are already reflected on the issue."
        if prev_sid else
        "NOTE: a previous dispatch died mid-work without a report. "
        "Continue from scratch."
    )
    new_pid = dispatch_hermes(
        current["number"], current.get("title", ""), current.get("body", ""),
        extra=extra,
    )
    current["dispatch_pid"] = new_pid
    current["started"] = time.time()
    current["attempts"] = int(current.get("attempts", 1)) + 1
    current["session_id"] = None
    current["last_heartbeat_at"] = time.time()
    current["status"] = "working"
    save_state(state)


def tick() -> str:
    """One state-machine pass. Returns the thread message ("" = silent)."""
    state = load_state()
    current = state.get("current")
    out = ""

    if current and current.get("status") == "working":
        pid = current.get("dispatch_pid")
        elapsed = time.time() - current.get("started", time.time())
        pid_alive = _pid_alive(pid)

        # Operator steering while the dispatch is running.
        if pid_alive:
            for comment in issue_comments(current["number"]):
                if _comment_time(comment) < current.get("started", 0):
                    continue
                action, payload = parse_steer_reply(
                    comment.get("body", ""), current["number"]
                )
                if action == "stop":
                    _terminate_pid(pid)
                    current["status"] = "stopped"
                    current["summary"] = "stopped by operator"
                    state["history"].append(current)
                    state["current"] = None
                    save_state(state)
                    return (f"#{current['number']} {current['title']} "
                            "[stopped] — operator stop")
                if action == "steer" and payload:
                    _terminate_pid(pid)
                    new_pid = dispatch_hermes(
                        current["number"], current.get("title", ""),
                        current.get("body", ""),
                        extra=f"USER STEERING: {payload}",
                    )
                    current["dispatch_pid"] = new_pid
                    current["started"] = time.time()
                    current["attempts"] = int(current.get("attempts", 1)) + 1
                    current["session_id"] = None
                    current["last_heartbeat_at"] = time.time()
                    save_state(state)
                    return (f"#{current['number']} {current['title']} "
                            f"[re-steered] — {payload[:120]}")

        # Live progress heartbeat.
        if pid_alive and elapsed - (current.get("last_heartbeat_at") or 0) >= HEARTBEAT_SECONDS:
            sid = (current.get("session_id")
                   or find_session_id(current["number"], after=current.get("started")))
            count, snippet = session_progress(sid) if sid else (0, "")
            current["session_id"] = sid
            current["last_heartbeat_at"] = time.time()
            save_state(state)
            minutes = int(elapsed // 60)
            line = (f"#{current['number']} {current['title']} [working] — "
                    f"{minutes}m · {count} steps")
            if snippet:
                line += f" · last: {snippet}"
            if sid:
                line += f" · session {sid}"
            out += line

        stale = elapsed > STALE_WORKING_SECONDS
        if (elapsed > DISPATCH_GRACE_SECONDS and not pid_alive) or stale:
            if stale:
                _terminate_pid(pid)
            result = read_dispatch_result()
            failed = read_dispatch_failed()
            attempts = int(current.get("attempts", 1))
            if not result or failed:
                if attempts < MAX_DISPATCH_ATTEMPTS and not stale:
                    re_dispatch(current, state, note="no report")
                    out += (f"#{current['number']} {current['title']} [working] — "
                            f"dispatch {attempts + 1}/{MAX_DISPATCH_ATTEMPTS} "
                            "(previous run died without a report)")
                    return out
                current["no_report"] = True
            current["status"] = "awaiting-approval"
            current["summary"] = result[:300] if result else "completed"
            sid = current.get("session_id") or ""
            save_state(state)
            line = (f"#{current['number']} {current['title']} [needs approval] — "
                    "reply `approve #<number>` on the issue to close.")
            if current.get("no_report"):
                line += (f" Run produced no report after "
                         f"{attempts} attempt(s); inspect the session "
                         f"transcript before approving.")
            elif sid:
                line += (f" Session {sid} (transcript: sqlite3 "
                         f"~/.hermes/state.db \"select role, substr(content,"
                         f"1,200) from messages where session_id='{sid}'\").")
            out += line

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
            # GitHub's issue list can lag the close; remember it so the claim
            # path below does not re-claim the issue we just closed.
            state["closed_recently"] = {
                **state.get("closed_recently", {}),
                str(current["number"]): time.time(),
            }
            save_state(state)
            out = (
                f"#{current['number']} {current.get('title', '')} [closed] — "
                "approved via issue comment"
            )

    if not state.get("current"):
        issues = open_issues()
        closed_recently = state.get("closed_recently", {})
        if issues:
            issue = issues[0]
            if (time.time() - closed_recently.get(str(issue["number"]), 0)
                    < CLOSE_PROPAGATION_SECONDS):
                return out
            claim(issue)
            spawned_at = time.time()
            pid = dispatch_hermes(
                issue["number"], issue["title"], issue.get("body") or ""
            )
            session_id = None
            for _ in range(10):
                session_id = find_session_id(issue["number"], after=spawned_at)
                if session_id:
                    break
                time.sleep(0.5)
            state["current"] = {
                "number": issue["number"],
                "title": issue["title"],
                "body": issue.get("body") or "",
                "status": "working",
                "started": time.time(),
                "dispatch_pid": pid,
                "session_id": session_id,
                "attempts": 1,
                "last_heartbeat_at": time.time(),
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
