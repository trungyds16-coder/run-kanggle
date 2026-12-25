#!/usr/bin/env python3
"""Strict sequential Kaggle scheduler for nb_protein, nb02, and nb09 on tlabtool.

Ensures the three managed notebooks never execute simultaneously by checking the
live status of ALL three notebooks before making any state transition or launch.
"""
from __future__ import annotations

import argparse
import copy
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol

TERMINAL_STATUSES = frozenset({"COMPLETE", "ERROR", "CANCEL_ACKNOWLEDGED"})
MANAGED_JOBS = ("nb_protein", "nb02", "nb09")
MANUAL_ACTIONS = ("pause", "resume", "reset-protein", "reset-nb02", "reset-nb09")


class KaggleClient(Protocol):
    """Minimal Kaggle API interface for dependency injection and testing."""

    def get_status(self, slug: str) -> Any: ...

    def get_logs(self, slug: str) -> str: ...

    def push_kernel(self, folder: str) -> Any: ...


class RealKaggleClient:
    """Thin wrapper around the official KaggleApi Python client."""

    def __init__(self) -> None:
        from kaggle.api.kaggle_api_extended import KaggleApi

        self._api = KaggleApi()
        self._api.authenticate()

    def get_status(self, slug: str) -> Any:
        return self._api.kernels_status(slug)

    def get_logs(self, slug: str) -> str:
        raw = self._api.kernels_logs(slug)
        return raw if isinstance(raw, str) else str(raw)

    def push_kernel(self, folder: str) -> Any:
        return self._api.kernels_push(folder)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def format_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_utc(value: str | None) -> datetime | None:
    if not value:
        return None
    normalized = value.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def normalize_status(raw: Any) -> str:
    """Normalize Kaggle SDK status objects, dicts, enums, or strings."""
    candidate: Any = raw
    if isinstance(raw, dict):
        candidate = raw.get("status", "")
    elif hasattr(raw, "status"):
        candidate = getattr(raw, "status")
    elif hasattr(raw, "name") and not isinstance(raw, str):
        candidate = getattr(raw, "name")

    if hasattr(candidate, "name") and not isinstance(candidate, str):
        text = str(candidate.name)
    else:
        text = str(candidate or "")

    text = text.strip()
    if "." in text:
        text = text.rsplit(".", 1)[-1]
    text = text.upper()
    return text or "UNKNOWN"


ACTIVE_PHASES = frozenset({"DAILY_SEQUENCE", "LOOP_PROTEIN", "RUN_NB02", "LOOP_NB09"})
DEFAULT_MAX_RUNS = {"nb_protein": 30, "nb02": 2, "nb09": 90}


def _ensure_state_maps(state: dict[str, Any]) -> None:
    runs = state.setdefault("runs_launched", {})
    errs = state.setdefault("consecutive_errors", {})
    last_by_job = state.setdefault("last_launched_utc_by_job", {})
    for name in MANAGED_JOBS:
        runs.setdefault(name, 0)
        errs.setdefault(name, 0)
        last_by_job.setdefault(name, None)
    last_job = state.get("last_launched_job")
    last_utc = state.get("last_launched_utc")
    if last_job in MANAGED_JOBS and last_utc and not last_by_job.get(last_job):
        last_by_job[last_job] = last_utc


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


def _cooldown_remaining_minutes(
    state: dict[str, Any],
    config: dict[str, Any],
    now: datetime,
) -> float:
    cooldown_min = float(config.get("cooldown_minutes", 0))
    min_interval_min = float(config.get("min_launch_interval_minutes", 20))
    remaining = 0.0

    last_finished = parse_utc(state.get("last_finished_utc"))
    if last_finished is not None:
        elapsed_min = (now - last_finished).total_seconds() / 60.0
        remaining = max(remaining, cooldown_min - elapsed_min)

    last_launched = parse_utc(state.get("last_launched_utc"))
    if last_launched is not None:
        elapsed_min = (now - last_launched).total_seconds() / 60.0
        remaining = max(remaining, min_interval_min - elapsed_min)

    return max(0.0, remaining)


def _job_interval_remaining_minutes(
    job_name: str,
    state: dict[str, Any],
    config: dict[str, Any],
    now: datetime,
) -> float:
    min_hours = float(config["jobs"][job_name].get("min_launch_interval_hours", 0))
    if min_hours <= 0:
        return 0.0
    last_ts = parse_utc(state.get("last_launched_utc_by_job", {}).get(job_name))
    if last_ts is None:
        return 0.0
    elapsed_min = (now - last_ts).total_seconds() / 60.0
    return max(0.0, min_hours * 60.0 - elapsed_min)


def _job_max_runs(jobs: dict[str, Any], job_name: str, default: int) -> int:
    return int(jobs[job_name].get("max_runs", default))


def _record_error_and_maybe_pause(
    new_state: dict[str, Any],
    job_name: str,
    job_status: str,
    max_errors: int,
    statuses: dict[str, str],
) -> dict[str, Any]:
    count = int(new_state["consecutive_errors"].get(job_name, 0)) + 1
    new_state["consecutive_errors"][job_name] = count
    new_state["last_action"] = f"{job_name}_failed_{job_status.lower()}_{count}"
    msg = f"{job_name} ended with {job_status} (consecutive_errors={count}/{max_errors})."
    if count >= max_errors:
        new_state["paused"] = True
        new_state["pause_reason"] = f"{job_name}_{job_status.lower()}_x{count}"
        msg += f" Circuit breaker triggered: PAUSED ({new_state['pause_reason']})."
    return {
        "state": new_state,
        "state_changed": True,
        "launched": None,
        "statuses": statuses,
        "message": msg,
        "exit_code": 0,
    }


def _try_launch_job(
    job_name: str,
    new_state: dict[str, Any],
    config: dict[str, Any],
    client: KaggleClient,
    current_time: datetime,
    now_iso: str,
    statuses: dict[str, str],
    dry_run: bool,
    repo_root: Path | None,
    state_changed: bool,
    transition_notes: list[str],
    default_max_runs: int,
) -> dict[str, Any]:
    jobs = config["jobs"]
    runs_launched = int(new_state["runs_launched"].get(job_name, 0))
    max_runs = _job_max_runs(jobs, job_name, default_max_runs)
    if runs_launched >= max_runs:
        new_state["paused"] = True
        new_state["pause_reason"] = f"{job_name}_max_runs_reached"
        new_state["last_action"] = f"paused_max_{job_name}_runs"
        prefix = f"{'; '.join(transition_notes)}. " if transition_notes else ""
        return {
            "state": new_state,
            "state_changed": True,
            "launched": None,
            "statuses": statuses,
            "message": f"{prefix}PAUSED: {job_name} runs_launched={runs_launched} reached max_runs={max_runs}.",
            "exit_code": 0,
        }

    rem = _cooldown_remaining_minutes(new_state, config, current_time)
    if rem > 0:
        prefix = "; ".join(transition_notes)
        msg = (
            f"{prefix}. Cooldown waiting {rem:.1f}m before launching {job_name}."
            if prefix
            else f"COOLDOWN: waiting {rem:.1f}m before launching {job_name}."
        )
        return {
            "state": new_state,
            "state_changed": state_changed,
            "launched": None,
            "statuses": statuses,
            "message": msg,
            "exit_code": 0,
        }

    job_rem = _job_interval_remaining_minutes(job_name, new_state, config, current_time)
    if job_rem > 0:
        prefix = "; ".join(transition_notes)
        cap_msg = (
            f"DAILY_CAP: {job_name} waiting {job_rem / 60.0:.1f}h "
            f"({job_rem:.0f}m) before next allowed run."
        )
        msg = f"{prefix}. {cap_msg}" if prefix else cap_msg
        return {
            "state": new_state,
            "state_changed": state_changed,
            "launched": None,
            "statuses": statuses,
            "message": msg,
            "exit_code": 0,
        }

    raw_folder = jobs[job_name]["folder"]
    folder = str((repo_root / raw_folder).resolve()) if repo_root is not None else raw_folder
    if not dry_run:
        client.push_kernel(folder)

    new_runs = runs_launched + 1
    new_state["active_job"] = job_name
    new_state["last_launched_job"] = job_name
    new_state["last_launched_utc"] = now_iso
    new_state["last_launched_utc_by_job"][job_name] = now_iso
    new_state["runs_launched"][job_name] = new_runs
    new_state["last_action"] = (
        f"launched_{job_name}_run_{new_runs}"
        if not dry_run
        else f"dry_run_would_launch_{job_name}_run_{new_runs}"
    )
    action_verb = "DRY-RUN: would launch" if dry_run else "LAUNCHED"
    launch_msg = f"{action_verb} {job_name} ({jobs[job_name]['slug']}) run #{new_runs}."
    msg = f"{'; '.join(transition_notes)}. {launch_msg}" if transition_notes else launch_msg
    return {
        "state": new_state,
        "state_changed": True,
        "launched": None if dry_run else job_name,
        "statuses": statuses,
        "message": msg,
        "exit_code": 0,
    }


def step(
    state: dict[str, Any],
    config: dict[str, Any],
    client: KaggleClient,
    now: datetime | None = None,
    dry_run: bool = False,
    repo_root: Path | None = None,
) -> dict[str, Any]:
    """Run a single deterministic scheduler tick across nb_protein -> nb02 -> nb09."""
    current_time = now or utc_now()
    now_iso = format_utc(current_time)
    new_state = copy.deepcopy(state)
    _ensure_state_maps(new_state)
    jobs = config["jobs"]

    # 1. Hard 3-Way Mutual-Exclusion Lock: always query ALL managed notebooks first.
    statuses: dict[str, str] = {}
    for job_name in MANAGED_JOBS:
        slug = jobs[job_name]["slug"]
        try:
            raw_status = client.get_status(slug)
            statuses[job_name] = normalize_status(raw_status)
        except Exception as exc:
            msg = (
                f"FAIL-CLOSED: unable to query status for {job_name} ({slug}): "
                f"{type(exc).__name__}: {exc}. No kernel launched."
            )
            return {
                "state": new_state,
                "state_changed": False,
                "launched": None,
                "statuses": statuses,
                "message": msg,
                "exit_code": 2,
            }

    non_terminal = {
        name: st for name, st in statuses.items() if st not in TERMINAL_STATUSES
    }
    if non_terminal:
        msg = (
            f"MUTEX HOLD: active/non-terminal managed job(s) {non_terminal} "
            f"(statuses={statuses}). No kernel launched."
        )
        return {
            "state": new_state,
            "state_changed": False,
            "launched": None,
            "statuses": statuses,
            "message": msg,
            "exit_code": 0,
        }

    # 2. Launch-grace race guard: avoid trusting stale COMPLETE right after push.
    active_job = new_state.get("active_job")
    grace_min = float(config.get("launch_grace_minutes", 5))
    last_launched = parse_utc(new_state.get("last_launched_utc"))
    if active_job and last_launched is not None:
        elapsed_since_launch = (current_time - last_launched).total_seconds() / 60.0
        if elapsed_since_launch < grace_min:
            wait_min = grace_min - elapsed_since_launch
            msg = (
                f"GRACE HOLD: {active_job} launched {elapsed_since_launch:.1f}m ago "
                f"(< {grace_min:.1f}m grace, {wait_min:.1f}m left). "
                f"Ignoring terminal statuses={statuses}."
            )
            return {
                "state": new_state,
                "state_changed": False,
                "launched": None,
                "statuses": statuses,
                "message": msg,
                "exit_code": 0,
            }

    # 3. Pause & ALL_DONE checks.
    if new_state.get("paused"):
        msg = (
            f"PAUSED ({new_state.get('pause_reason') or 'manual'}). "
            f"Statuses={statuses}. No kernel launched."
        )
        return {
            "state": new_state,
            "state_changed": False,
            "launched": None,
            "statuses": statuses,
            "message": msg,
            "exit_code": 0,
        }

    phase = new_state.get("phase", "LOOP_PROTEIN")
    if phase == "ALL_DONE":
        msg = f"ALL_DONE. Statuses={statuses}. No further runs scheduled."
        return {
            "state": new_state,
            "state_changed": False,
            "launched": None,
            "statuses": statuses,
            "message": msg,
            "exit_code": 0,
        }

    max_errors = int(config.get("max_consecutive_errors", 1))
    state_changed = False
    transition_notes: list[str] = []

    # 4. 2-track strict alternating daily sequence:
    #    Track 1 (12h): nb_protein (until DONE)
    #    Track 2 (12h): nb02 (once) -> nb09 (1x/day via min_launch_interval_hours)
    if phase not in ACTIVE_PHASES:
        new_state["paused"] = True
        new_state["pause_reason"] = f"unknown_phase:{phase}"
        return {
            "state": new_state,
            "state_changed": True,
            "launched": None,
            "statuses": statuses,
            "message": f"FAIL-CLOSED: unknown phase '{phase}'. Paused.",
            "exit_code": 1,
        }

    if active_job in MANAGED_JOBS:
        st_active = statuses[active_job]
        new_state["last_finished_utc"] = now_iso
        new_state["active_job"] = None
        if st_active != "COMPLETE":
            return _record_error_and_maybe_pause(
                new_state, active_job, st_active, max_errors, statuses
            )
        new_state["consecutive_errors"][active_job] = 0
        state_changed = True
        if active_job == "nb_protein":
            is_done, log_note = _check_log_done(
                client,
                jobs["nb_protein"]["slug"],
                jobs["nb_protein"].get("done_log_regex"),
            )
            if is_done:
                new_state["nb_protein_done"] = True
                new_state["last_action"] = "nb_protein_done"
                transition_notes.append(f"nb_protein DONE ({log_note})")
            else:
                new_state["last_action"] = "nb_protein_chunk_complete"
                transition_notes.append(f"nb_protein chunk COMPLETE ({log_note})")
        elif active_job == "nb02":
            new_state["nb02_completed"] = True
            new_state["last_action"] = "nb02_complete"
            transition_notes.append("nb02 COMPLETE")
        elif active_job == "nb09":
            is_done, log_note = _check_log_done(
                client,
                jobs["nb09"]["slug"],
                jobs["nb09"].get("done_log_regex"),
            )
            if is_done:
                new_state["nb09_done"] = True
                new_state["last_action"] = "nb09_reached_done"
                transition_notes.append(f"nb09 DONE ({log_note})")
            else:
                new_state["last_action"] = "nb09_chunk_complete"
                transition_notes.append(f"nb09 chunk COMPLETE ({log_note})")

    if (
        new_state.get("nb_protein_done")
        and new_state.get("nb02_completed")
        and new_state.get("nb09_done")
    ):
        new_state["phase"] = "ALL_DONE"
        new_state["last_action"] = "all_done"
        prefix = f"{'; '.join(transition_notes)}. " if transition_notes else ""
        return {
            "state": new_state,
            "state_changed": True,
            "launched": None,
            "statuses": statuses,
            "message": f"{prefix}ALL_DONE (nb_protein, nb02, nb09 all finished).",
            "exit_code": 0,
        }

    track1 = None if new_state.get("nb_protein_done") else "nb_protein"
    track2 = (
        "nb02"
        if not new_state.get("nb02_completed")
        else (None if new_state.get("nb09_done") else "nb09")
    )
    last_job = new_state.get("last_launched_job")
    if track1 is not None and track2 is not None:
        next_job = track2 if last_job == "nb_protein" else track1
    else:
        next_job = track1 or track2

    assert next_job is not None
    new_state["phase"] = "DAILY_SEQUENCE"
    return _try_launch_job(
        next_job,
        new_state,
        config,
        client,
        current_time,
        now_iso,
        statuses,
        dry_run,
        repo_root,
        state_changed,
        transition_notes,
        default_max_runs=DEFAULT_MAX_RUNS[next_job],
    )


def apply_manual_action(
    state: dict[str, Any],
    action: str,
) -> tuple[dict[str, Any], bool, str]:
    new_state = copy.deepcopy(state)
    _ensure_state_maps(new_state)

    if action == "pause":
        if new_state.get("paused") and new_state.get("pause_reason") == "manual":
            return new_state, False, "Already paused manually."
        new_state["paused"] = True
        new_state["pause_reason"] = "manual"
        new_state["last_action"] = "manual_pause"
        return new_state, True, "Scheduler paused manually."

    if action == "resume":
        new_state["paused"] = False
        new_state["pause_reason"] = ""
        new_state["consecutive_errors"] = {name: 0 for name in MANAGED_JOBS}
        new_state["last_action"] = "manual_resume"
        return new_state, True, "Scheduler resumed and consecutive error counters reset."

    if action == "reset-protein":
        new_state["phase"] = "DAILY_SEQUENCE"
        new_state["nb_protein_done"] = False
        new_state["active_job"] = None
        new_state["last_launched_job"] = "nb09"
        new_state["last_launched_utc_by_job"]["nb_protein"] = None
        new_state["paused"] = False
        new_state["pause_reason"] = ""
        new_state["consecutive_errors"]["nb_protein"] = 0
        new_state["last_action"] = "manual_reset_protein"
        return new_state, True, "Reset to DAILY_SEQUENCE targeting nb_protein next (respecting mutex and min launch interval)."

    if action == "reset-nb02":
        new_state["phase"] = "DAILY_SEQUENCE"
        new_state["nb02_completed"] = False
        new_state["active_job"] = None
        new_state["last_launched_job"] = "nb_protein"
        new_state["last_launched_utc_by_job"]["nb02"] = None
        new_state["paused"] = False
        new_state["pause_reason"] = ""
        new_state["consecutive_errors"]["nb02"] = 0
        new_state["last_action"] = "manual_reset_nb02"
        return new_state, True, "Reset to DAILY_SEQUENCE targeting nb02 next (respecting mutex and min launch interval)."

    if action == "reset-nb09":
        new_state["phase"] = "DAILY_SEQUENCE"
        new_state["nb09_done"] = False
        new_state["active_job"] = None
        new_state["last_launched_job"] = "nb_protein"
        new_state["last_launched_utc_by_job"]["nb09"] = None
        new_state["paused"] = False
        new_state["pause_reason"] = ""
        new_state["consecutive_errors"]["nb09"] = 0
        new_state["last_action"] = "manual_reset_nb09"
        return new_state, True, "Reset to DAILY_SEQUENCE targeting nb09 next (respecting mutex and min launch interval)."

    raise ValueError(f"Unsupported manual action: {action}")


def write_step_summary(
    action: str,
    state: dict[str, Any],
    statuses: dict[str, str],
    message: str,
    state_changed: bool,
) -> None:
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return
    runs = state.get("runs_launched", {})
    last_by_job = state.get("last_launched_utc_by_job", {})
    lines = [
        "### Kaggle Sequential Scheduler Summary",
        "",
        "| Field | Value |",
        "| --- | --- |",
        f"| Action | `{action}` |",
        f"| Phase | `{state.get('phase')}` |",
        f"| Active Job | `{state.get('active_job')}` |",
        f"| Last Launched Job | `{state.get('last_launched_job')}` |",
        f"| `nb_protein` | `{statuses.get('nb_protein', 'N/A')}` (runs={runs.get('nb_protein', 0)}, done={state.get('nb_protein_done')}, last={last_by_job.get('nb_protein') or '-'}) |",
        f"| `nb02` | `{statuses.get('nb02', 'N/A')}` (runs={runs.get('nb02', 0)}, completed={state.get('nb02_completed')}, last={last_by_job.get('nb02') or '-'}) |",
        f"| `nb09` | `{statuses.get('nb09', 'N/A')}` (runs={runs.get('nb09', 0)}, done={state.get('nb09_done')}, last={last_by_job.get('nb09') or '-'}) |",
        f"| Paused | `{state.get('paused')}` (`{state.get('pause_reason') or '-'}`) |",
        f"| State Changed | `{state_changed}` |",
        f"| Message | {message} |",
        "",
    ]
    with open(summary_path, "a", encoding="utf-8") as fh:
        fh.write("\n".join(lines))


def load_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def save_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Strict sequential Kaggle notebook scheduler for nb_protein, nb02, and nb09."
    )
    parser.add_argument("--config", default="config/schedule.json", help="Path to schedule config JSON.")
    parser.add_argument("--state", default="state/queue_state.json", help="Path to queue state JSON.")
    parser.add_argument(
        "--action",
        default="tick",
        choices=("tick", "dry-run", *MANUAL_ACTIONS),
        help="Action to perform.",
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
        write_step_summary(args.action, new_state, {}, message, changed)
        return 0

    dry_run = args.action == "dry-run"
    client = RealKaggleClient()
    result = step(
        state=state,
        config=config,
        client=client,
        now=utc_now(),
        dry_run=dry_run,
        repo_root=repo_root,
    )

    state_changed = bool(result["state_changed"])
    if state_changed and not dry_run:
        save_json(state_path, result["state"])

    print(
        f"[{args.action}] phase={result['state'].get('phase')} "
        f"statuses={result['statuses']} launched={result['launched']} "
        f"state_changed={state_changed} | {result['message']}"
    )
    write_step_summary(
        args.action,
        result["state"],
        result["statuses"],
        result["message"],
        state_changed and not dry_run,
    )
    return int(result["exit_code"])


if __name__ == "__main__":
    sys.exit(main())
