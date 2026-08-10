#!/usr/bin/env python3
"""Daily Hermes inbound-pipeline summary (cron script, --no-agent).

stdout is the post body. Everything is best-effort: remote or parse failures
are printed inline as `error:` lines and the script still exits 0, so a
single flaky check never fails the cron run. Only an unexpected local crash
exits non-zero (catastrophic path).

Hygiene in the same run (scoped, safe):
- local:  ~/.hermes/agent_work/*.out older than 7 days (Path.unlink, *.out only)
- remote: ~/.hermes/classifier_audit files older than 30 days
          (find -maxdepth 1 -mtime +30 -delete, guarded to that exact directory)

All ssh/curl calls carry timeouts so the script cannot hang. Runs with the
Hermes venv python (MacBook): /Users/yusoofsh/.hermes/hermes-agent/venv/bin/python
"""

from __future__ import annotations

import datetime as dt
import json
import sqlite3
import subprocess
import sys
from pathlib import Path

LIGHTHOUSE_HOST = "yusoofs-lighthouse"
SSH_CMD = [
    "ssh",
    "-p", "234",
    "-o", "BatchMode=yes",
    "-o", "ConnectTimeout=8",
    LIGHTHOUSE_HOST,
]
OUTBOX_URL = "http://100.100.100.101:8646/healthz"
JOBS_JSON = Path.home() / ".hermes" / "cron" / "jobs.json"
STATE_DB = Path.home() / ".hermes" / "state.db"
AGENT_WORK_DIR = Path.home() / ".hermes" / "agent_work"
CLASSIFIER_AUDIT_DIR = "~/.hermes/classifier_audit"

SSH_TIMEOUT = 40  # whole ssh call, includes remote curl --max-time 8
OUT_MAX_AGE_DAYS = 7
AUDIT_MAX_AGE_DAYS = 30


def run(cmd, timeout):
    """Run a command; return (returncode, stdout, stderr) with a timeout."""
    try:
        proc = subprocess.run(
            cmd, capture_output=True, text=True, timeout=timeout
        )
        return proc.returncode, (proc.stdout or "").strip(), (proc.stderr or "").strip()
    except subprocess.TimeoutExpired:
        return -1, "", "timed out after %ss" % timeout
    except Exception as exc:  # noqa: BLE001 - cron best-effort
        return -1, "", str(exc)


def ssh_run(remote_cmd):
    """Run one remote command on the lighthouse via non-interactive ssh."""
    return run(SSH_CMD + [remote_cmd], timeout=SSH_TIMEOUT)


def today_str():
    return dt.datetime.now().strftime("%Y-%m-%d")


def outbox_health():
    """Outbox healthz counts; token is read on the lighthouse."""
    remote = (
        "TOKEN=$(cat ~/.hermes/outbox/token); "
        'curl -sS --max-time 8 -H "Authorization: Bearer $TOKEN" '
        + OUTBOX_URL
    )
    rc, out, err = ssh_run(remote)
    if rc != 0 or not out:
        return ["error: outbox healthz unavailable (%s)" % (err or "empty reply")]
    try:
        data = json.loads(out)
    except json.JSONDecodeError:
        return ["error: outbox healthz returned non-JSON: %r" % out[:200]]
    keys = ["queued", "pulled", "acked", "classified", "dead-lettered"]
    return ["%s=%s" % (key, data.get(key, "?")) for key in keys]


def services_status():
    """systemd --user service states on the lighthouse."""
    remote = (
        "XDG_RUNTIME_DIR=/run/user/$(id -u) "
        "DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/$(id -u)/bus "
        "systemctl --user is-active outbox classifier wacli-sync"
    )
    rc, out, err = ssh_run(remote)
    if rc != 0 or not out:
        return ["error: services check unavailable (%s)" % (err or "empty reply")]
    names = ["outbox", "classifier", "wacli-sync"]
    states = out.splitlines()
    if len(states) < len(names):
        return ["error: unexpected services output: %r" % out[:200]]
    return ["%s=%s" % (name, states[i]) for i, name in enumerate(names)]


def work_jobs_summary():
    """work-* jobs from cron jobs.json: completed today vs still running."""
    try:
        data = json.loads(JOBS_JSON.read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001
        return ["error: cannot read %s: %s" % (JOBS_JSON, exc)], 0, 0
    raw = data.get("jobs", []) if isinstance(data, dict) else []
    jobs = raw.values() if isinstance(raw, dict) else raw
    today = today_str()
    completed = 0
    running = 0
    for job in jobs:
        if not isinstance(job, dict):
            continue
        name = str(job.get("name", ""))
        if not name.startswith("work-"):
            continue
        last = job.get("last_run_at")
        if last and str(last).startswith(today):
            completed += 1
        elif not last:
            running += 1
    return [], completed, running


def cron_sessions_today():
    """Cron sessions active today by last_activity_at (no created_at column)."""
    try:
        con = sqlite3.connect("file:%s?mode=ro" % STATE_DB, uri=True)
        try:
            row = con.execute(
                "SELECT COUNT(*) FROM sessions "
                "WHERE id LIKE 'cron_%' "
                "AND date(last_activity_at,'unixepoch','localtime') "
                "= date('now','localtime')"
            ).fetchone()
            return [], int(row[0]) if row else 0
        finally:
            con.close()
    except Exception as exc:  # noqa: BLE001
        return ["error: state.db query failed: %s" % exc], 0


def hygiene_local():
    """Delete ~/.hermes/agent_work/*.out older than 7 days. Only *.out."""
    removed = []
    errors = []
    try:
        now = dt.datetime.now().timestamp()
        cutoff = now - OUT_MAX_AGE_DAYS * 86400
        for path in AGENT_WORK_DIR.glob("*.out"):
            try:
                if path.is_file() and path.stat().st_mtime < cutoff:
                    path.unlink()
                    removed.append(path.name)
            except OSError as exc:
                errors.append("error: cannot remove %s: %s" % (path.name, exc))
    except Exception as exc:  # noqa: BLE001
        errors.append("error: agent_work scan failed: %s" % exc)
    return removed, errors


def hygiene_remote():
    """Delete lighthouse classifier_audit files older than 30 days.

    Guard: only runs when the path is a real directory (not a symlink), and
    find is limited with -maxdepth 1 to that exact directory.
    """
    remote = (
        "if [ -d %s ] && [ ! -L %s ]; then "
        "before=$(find %s -maxdepth 1 -type f -mtime +%d 2>/dev/null | wc -l | tr -d ' '); "
        "find %s -maxdepth 1 -type f -mtime +%d -delete; "
        "echo removed=$before; "
        "else echo guard_failed; fi"
        % (
            CLASSIFIER_AUDIT_DIR,
            CLASSIFIER_AUDIT_DIR,
            CLASSIFIER_AUDIT_DIR,
            AUDIT_MAX_AGE_DAYS,
            CLASSIFIER_AUDIT_DIR,
            AUDIT_MAX_AGE_DAYS,
        )
    )
    rc, out, err = ssh_run(remote)
    if rc != 0:
        return "error: remote hygiene failed (%s)" % (err or out), None
    if out == "guard_failed":
        return "error: classifier_audit guard failed (not a plain directory)", None
    try:
        return None, int(out.split("=", 1)[1])
    except (IndexError, ValueError):
        return "error: unexpected remote hygiene output: %r" % out[:200], None


def main():
    lines = []
    lines.append("Hermes pipeline daily summary - %s" % today_str())
    lines.append("")

    lines.append("OUTBOX (lighthouse %s)" % OUTBOX_URL)
    lines.extend("  " + item for item in outbox_health())
    lines.append("")

    lines.append("SERVICES (lighthouse)")
    lines.extend("  " + item for item in services_status())
    lines.append("")

    errors, completed, running = work_jobs_summary()
    lines.append("WORK JOBS (cron jobs.json)")
    if errors:
        lines.extend("  " + item for item in errors)
    else:
        lines.append("  completed today: %d" % completed)
        lines.append("  still running: %d" % running)
    lines.append("")

    errors, count = cron_sessions_today()
    lines.append("CRON SESSIONS (state.db, last_activity today)")
    if errors:
        lines.extend("  " + item for item in errors)
    else:
        lines.append("  total: %d" % count)
    lines.append("")

    removed, errors = hygiene_local()
    herr, hremoved = hygiene_remote()
    lines.append("HYGIENE")
    lines.append("  agent_work *.out >%dd removed: %d" % (OUT_MAX_AGE_DAYS, len(removed)))
    lines.extend("  " + item for item in errors)
    if herr:
        lines.append("  classifier_audit >%dd: %s" % (AUDIT_MAX_AGE_DAYS, herr))
    else:
        lines.append(
            "  classifier_audit >%dd removed: %d" % (AUDIT_MAX_AGE_DAYS, hremoved)
        )
    lines.append("")

    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001 - catastrophic local failure
        print("daily_summary failed: %s" % exc)
        sys.exit(1)
