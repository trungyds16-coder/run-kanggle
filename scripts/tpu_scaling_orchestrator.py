#!/usr/bin/env python3
"""Isolated off-peak Kaggle TPU scheduler for EvoMRNA v4.0.0 scaling-law runs.

Completely independent from the 2-lane CPU MSA bank scheduler (`orchestrator.py`).
Targets the global Kaggle TPU off-peak trough (`04:00-08:59 UTC` = `11:00-15:59 UTC+7`)
with automatic queue-timeout retries inside the off-peak window and an 18h cooldown
after successful TPU sessions.
"""
from __future__ import annotations

import argparse
import copy
import os
import re
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

_SCRIPT_DIR = str(Path(__file__).resolve().parent)
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)

from orchestrator import (  # noqa: E402
    TERMINAL_STATUSES,
    KaggleClient,
    RealKaggleClient,
    format_utc,
    load_json,
    normalize_status,
    parse_utc,
    save_json,
    utc_now,
)

MANUAL_ACTIONS = ("pause", "resume", "reset")
ALLOWED_NON_ACTIVE_STATUSES = TERMINAL_STATUSES | frozenset({"NOT_CREATED"})


def _ensure_state_fields(state: dict[str, Any]) -> None:
    state.setdefault("all_done", False)
    state.setdefault("active", False)
    state.setdefault("runs_launched", 0)
    state.setdefault("completed_sessions", 0)
    state.setdefault("queue_cancels", 0)
    state.setdefault("consecutive_errors", 0)
    state.setdefault("last_launched_utc", None)
    state.setdefault("last_finished_utc", None)
    state.setdefault("paused", False)
    state.setdefault("pause_reason", "")
    state.setdefault("last_action", "")


def _check_log_done(
    client: KaggleClient,
    slug: str,
    pattern: str | None,
) -> tuple[bool, str]:
    if not pattern:
        return False, "no_done_pattern"
    try:
        log_text = client.get_logs(slug)
    except Exception as exc:
        return False, f"log_fetch_error:{type(exc).__name__}"
    if re.search(pattern, log_text):
        return True, "done_marker_found"
    return False, "done_marker_not_found"


def _is_not_found_error(exc: Exception) -> bool:
    text = str(exc)
    return "404" in text or "not found" in text.lower()


def step_tpu(
    state: dict[str, Any],
    config: dict[str, Any],
    client: KaggleClient,
    now: datetime | None = None,
    dry_run: bool = False,
    force_now: bool = False,
    repo_root: Path | None = None,
) -> dict[str, Any]:
    """Run one deterministic tick for the off-peak Kaggle TPU scaling-law kernel."""
    current_time = now or utc_now()
    now_iso = format_utc(current_time)
    new_state = copy.deepcopy(state)
    _ensure_state_fields(new_state)

    job = config["job"]
    slug = str(job["slug"])
    raw_folder = str(job["folder"])
    max_runs = int(job.get("max_runs", 60))
    max_completed_sessions = int(job.get("max_completed_sessions", 10))
    min_interval_hours = float(job.get("min_launch_interval_hours", 18))
    off_peak_hours = {int(h) for h in config.get("off_peak_utc_hours", [3, 4, 5, 6, 7, 8, 9])}
    grace_min = float(config.get("launch_grace_minutes", 5))
    max_errors = int(config.get("max_consecutive_errors", 3))

    if new_state.get("paused"):
        return {
            "state": new_state,
            "state_changed": False,
            "launched": False,
            "status": "SKIPPED_PAUSED",
            "message": f"PAUSED ({new_state.get('pause_reason') or 'manual'}). No TPU run launched.",
            "exit_code": 0,
        }

    if new_state.get("all_done"):
        return {
            "state": new_state,
            "state_changed": False,
            "launched": False,
            "status": "SKIPPED_DONE",
            "message": "ALL_DONE. All 4 EvoMRNA v4.0.0 scaling runs are complete.",
            "exit_code": 0,
        }

    # Query Kaggle kernel status (bootstrap 404 allowed only before first launch).
    try:
        raw_status = client.get_status(slug)
        status = normalize_status(raw_status)
    except Exception as exc:
        if (
            _is_not_found_error(exc)
            and int(new_state.get("runs_launched", 0)) == 0
            and not new_state.get("active")
        ):
            status = "NOT_CREATED"
        else:
            return {
                "state": new_state,
                "state_changed": False,
                "launched": False,
                "status": "API_ERROR",
                "message": f"FAIL-CLOSED: status lookup error for {slug}: {type(exc).__name__}: {exc}",
                "exit_code": 2,
            }

    # Mutex hold if running/queued/unknown.
    if status not in ALLOWED_NON_ACTIVE_STATUSES:
        return {
            "state": new_state,
            "state_changed": False,
            "launched": False,
            "status": status,
            "message": f"MUTEX HOLD: {slug} is currently {status}.",
            "exit_code": 0,
        }

    # Launch-grace race guard.
    last_launched = parse_utc(new_state.get("last_launched_utc"))
    if new_state.get("active") and last_launched is not None:
        elapsed_min = (current_time - last_launched).total_seconds() / 60.0
        if elapsed_min < grace_min:
            wait_min = grace_min - elapsed_min
            return {
                "state": new_state,
                "state_changed": False,
                "launched": False,
                "status": status,
                "message": (
                    f"GRACE HOLD: launched {elapsed_min:.1f}m ago "
                    f"(< {grace_min:.1f}m grace, {wait_min:.1f}m left)."
                ),
                "exit_code": 0,
            }

    state_changed = False
    notes: list[str] = []

    # Finalize active run when it reaches a terminal status.
    if new_state.get("active") and status in TERMINAL_STATUSES:
        new_state["active"] = False
        new_state["last_finished_utc"] = now_iso
        state_changed = True
        if status == "COMPLETE":
            new_state["completed_sessions"] = int(new_state.get("completed_sessions", 0)) + 1
            new_state["consecutive_errors"] = 0
            is_done, log_note = _check_log_done(client, slug, job.get("done_log_regex"))
            if is_done:
                new_state["all_done"] = True
                new_state["last_action"] = "all_done"
                return {
                    "state": new_state,
                    "state_changed": True,
                    "launched": False,
                    "status": status,
                    "message": f"ALL_DONE ({log_note}). EvoMRNA v4.0.0 scaling ladder complete.",
                    "exit_code": 0,
                }
            new_state["last_action"] = "tpu_session_complete_partial"
            notes.append(
                f"previous session COMPLETE ({log_note}, completed_sessions={new_state['completed_sessions']}/{max_completed_sessions})"
            )
        elif status == "CANCEL_ACKNOWLEDGED":
            # Scarce-TPU queue drop: do NOT increment consecutive_errors or trip circuit breaker.
            new_state["queue_cancels"] = int(new_state.get("queue_cancels", 0)) + 1
            new_state["last_action"] = "tpu_queue_cancelled_will_retry"
            notes.append(
                f"{slug} ended with CANCEL_ACKNOWLEDGED (queue_cancels={new_state['queue_cancels']}; will retry next off-peak slot)"
            )
        else:
            count = int(new_state.get("consecutive_errors", 0)) + 1
            new_state["consecutive_errors"] = count
            msg = f"{slug} ended with {status} (consecutive_errors={count}/{max_errors})."
            if count >= max_errors:
                reason = f"tpu_scaling_error_x{count}"
                new_state["paused"] = True
                new_state["pause_reason"] = reason
                new_state["last_action"] = "circuit_breaker_paused"
                return {
                    "state": new_state,
                    "state_changed": True,
                    "launched": False,
                    "status": status,
                    "message": f"{msg} Circuit breaker triggered: PAUSED ({reason}).",
                    "exit_code": 0,
                }
            new_state["last_action"] = "tpu_retry_pending_error"
            notes.append(msg)

    # Check max_completed_sessions cap (bounds real TPU compute sessions once slots open).
    completed_sessions = int(new_state.get("completed_sessions", 0))
    if completed_sessions >= max_completed_sessions:
        new_state["paused"] = True
        new_state["pause_reason"] = "max_completed_sessions_reached"
        new_state["last_action"] = "max_completed_sessions_paused"
        prefix = f"{'; '.join(notes)}. " if notes else ""
        return {
            "state": new_state,
            "state_changed": True,
            "launched": False,
            "status": status,
            "message": (
                f"{prefix}PAUSED: completed_sessions={completed_sessions} reached "
                f"max_completed_sessions={max_completed_sessions}."
            ),
            "exit_code": 0,
        }

    # Check max_runs cap.
    runs_launched = int(new_state.get("runs_launched", 0))
    if runs_launched >= max_runs:
        new_state["paused"] = True
        new_state["pause_reason"] = "max_runs_reached"
        new_state["last_action"] = "max_runs_paused"
        prefix = f"{'; '.join(notes)}. " if notes else ""
        return {
            "state": new_state,
            "state_changed": True,
            "launched": False,
            "status": status,
            "message": f"{prefix}PAUSED: runs_launched={runs_launched} reached max_runs={max_runs}.",
            "exit_code": 0,
        }

    # Check global off-peak UTC window unless explicitly forced (`launch-now`).
    if not force_now and current_time.hour not in off_peak_hours:
        prefix = f"{'; '.join(notes)}. " if notes else ""
        hours_str = ",".join(f"{h:02d}" for h in sorted(off_peak_hours))
        return {
            "state": new_state,
            "state_changed": state_changed,
            "launched": False,
            "status": status,
            "message": (
                f"{prefix}OFF_PEAK_HOLD: current UTC hour {current_time.hour:02d} is outside "
                f"off-peak TPU window [{hours_str}] UTC."
            ),
            "exit_code": 0,
        }

    # Enforce 18h interval ONLY after a successful COMPLETE TPU session.
    # Queue drops (CANCEL_ACKNOWLEDGED) and ERROR retries may take the next off-peak probe slot.
    prev_was_retry = (
        int(new_state.get("consecutive_errors", 0)) > 0
        or new_state.get("last_action") in ("tpu_queue_cancelled_will_retry", "tpu_retry_pending_error")
    )
    if (
        not force_now
        and not prev_was_retry
        and last_launched is not None
        and min_interval_hours > 0
    ):
        elapsed_min = (current_time - last_launched).total_seconds() / 60.0
        req_min = min_interval_hours * 60.0
        if elapsed_min < req_min:
            rem_min = req_min - elapsed_min
            prefix = f"{'; '.join(notes)}. " if notes else ""
            return {
                "state": new_state,
                "state_changed": state_changed,
                "launched": False,
                "status": status,
                "message": (
                    f"{prefix}DAILY_CAP: waiting {rem_min / 60.0:.1f}h ({rem_min:.0f}m) "
                    f"before next scheduled TPU session."
                ),
                "exit_code": 0,
            }

    # Push the TPU scaling kernel.
    folder = str((repo_root / raw_folder).resolve()) if repo_root is not None else raw_folder
    if not dry_run:
        client.push_kernel(folder)

    new_runs = runs_launched + 1
    new_state["active"] = True
    new_state["runs_launched"] = new_runs
    new_state["last_launched_utc"] = now_iso
    new_state["last_action"] = "launched_tpu_scaling" if not force_now else "force_launched_tpu_scaling"

    verb = "DRY-RUN: would launch" if dry_run else "LAUNCHED"
    prefix = f"{'; '.join(notes)}. " if notes else ""
    return {
        "state": new_state,
        "state_changed": True,
        "launched": not dry_run,
        "status": status,
        "message": f"{prefix}{verb} {slug} (TpuV5E8) run #{new_runs}/{max_runs}.",
        "exit_code": 0,
    }


def apply_manual_action(
    state: dict[str, Any],
    action: str,
) -> tuple[dict[str, Any], bool, str]:
    new_state = copy.deepcopy(state)
    _ensure_state_fields(new_state)

    if action == "pause":
        if new_state.get("paused") and new_state.get("pause_reason") == "manual":
            return new_state, False, "TPU scaling scheduler already paused manually."
        new_state["paused"] = True
        new_state["pause_reason"] = "manual"
        new_state["last_action"] = "manual_pause"
        return new_state, True, "TPU scaling scheduler paused manually."

    if action == "resume":
        new_state["paused"] = False
        new_state["pause_reason"] = ""
        new_state["consecutive_errors"] = 0
        new_state["last_action"] = "manual_resume"
        return new_state, True, "TPU scaling scheduler resumed and consecutive_errors reset to 0."

    if action == "reset":
        new_state["all_done"] = False
        new_state["active"] = False
        new_state["runs_launched"] = 0
        new_state["completed_sessions"] = 0
        new_state["queue_cancels"] = 0
        new_state["consecutive_errors"] = 0
        new_state["last_launched_utc"] = None
        new_state["last_finished_utc"] = None
        new_state["paused"] = False
        new_state["pause_reason"] = ""
        new_state["last_action"] = "manual_reset"
        return new_state, True, "TPU scaling scheduler reset cleanly for a fresh scaling ladder."

    raise ValueError(f"Unsupported manual action: {action}")


def write_step_summary(
    action: str,
    state: dict[str, Any],
    status: str,
    message: str,
    state_changed: bool,
) -> None:
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return
    lines = [
        "### EvoMRNA v4.0.0 Off-Peak TPU Scaling Summary",
        "",
        "| Field | Value |",
        "| --- | --- |",
        f"| Action | `{action}` |",
        f"| Kernel Status | `{status}` |",
        f"| All Done | `{state.get('all_done')}` |",
        f"| Active | `{state.get('active')}` |",
        f"| Runs Launched | `{state.get('runs_launched', 0)}` |",
        f"| Completed Sessions | `{state.get('completed_sessions', 0)}` |",
        f"| Queue Cancels | `{state.get('queue_cancels', 0)}` |",
        f"| Consecutive Errors | `{state.get('consecutive_errors', 0)}` |",
        f"| Paused | `{state.get('paused')}` (`{state.get('pause_reason') or '-'}`) |",
        f"| Last Launched UTC | `{state.get('last_launched_utc') or '-'}` |",
        f"| State Changed | `{state_changed}` |",
        f"| Message | {message} |",
        "",
    ]
    with open(summary_path, "a", encoding="utf-8") as fh:
        fh.write("\n".join(lines))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Off-peak Kaggle TPU scheduler for EvoMRNA v4.0.0 scaling-law runs."
    )
    parser.add_argument("--config", default="config/tpu_scaling_schedule.json")
    parser.add_argument("--state", default="state/tpu_scaling_state.json")
    parser.add_argument(
        "--action",
        default="tick",
        choices=("tick", "dry-run", "launch-now", *MANUAL_ACTIONS),
    )
    args = parser.parse_args(argv)

    repo_root = Path(__file__).resolve().parent.parent
    config_path = Path(args.config)
    if not config_path.is_absolute():
        config_path = repo_root / config_path
    state_path = Path(args.state)
    if not state_path.is_absolute():
        state_path = repo_root / state_path

    config = load_json(config_path)
    state = load_json(state_path)

    if args.action in MANUAL_ACTIONS:
        new_state, changed, message = apply_manual_action(state, args.action)
        if changed:
            save_json(state_path, new_state)
        print(f"[{args.action}] {message} (state_changed={changed})")
        write_step_summary(args.action, new_state, "MANUAL", message, changed)
        return 0

    dry_run = args.action == "dry-run"
    force_now = args.action == "launch-now"
    client = RealKaggleClient()
    result = step_tpu(
        state=state,
        config=config,
        client=client,
        now=utc_now(),
        dry_run=dry_run,
        force_now=force_now,
        repo_root=repo_root,
    )

    state_changed = bool(result["state_changed"])
    if state_changed and not dry_run:
        save_json(state_path, result["state"])

    print(
        f"[{args.action}] status={result['status']} launched={result['launched']} "
        f"state_changed={state_changed} | {result['message']}"
    )
    write_step_summary(
        args.action,
        result["state"],
        result["status"],
        result["message"],
        state_changed and not dry_run,
    )
    return int(result["exit_code"])


if __name__ == "__main__":
    sys.exit(main())
