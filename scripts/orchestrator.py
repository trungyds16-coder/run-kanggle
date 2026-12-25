#!/usr/bin/env python3
"""2-lane Kaggle scheduler for tlabtool.

Lane 1 (`protein`): `nb_protein` runs independently with self-mutex only (2x/day).
Lane 2 (`mrna`):    `nb02` -> `nb09` enforces a strict 2-way mutual-exclusion lock
                    between `nb02` and `nb09` ONLY (can run in parallel with
                    `nb_protein`). `nb09` is capped at strictly 1x/day via
                    `min_launch_interval_hours`.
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
LANES = ("protein", "mrna")
LANE_JOBS: dict[str, tuple[str, ...]] = {
    "protein": ("nb_protein",),
    "mrna": ("nb02", "nb09"),
}
JOB_TO_LANE: dict[str, str] = {
    "nb_protein": "protein",
    "nb02": "mrna",
    "nb09": "mrna",
}
DEFAULT_MAX_RUNS = {"nb_protein": 30, "nb02": 2, "nb09": 90}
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


def _ensure_state_maps(state: dict[str, Any]) -> None:
    active_jobs = state.setdefault("active_jobs", {})
    lane_last_launched = state.setdefault("lane_last_launched_utc", {})
    lane_last_launched_job = state.setdefault("lane_last_launched_job", {})
    lane_last_finished = state.setdefault("lane_last_finished_utc", {})
    last_by_job = state.setdefault("last_launched_utc_by_job", {})
    runs = state.setdefault("runs_launched", {})
    errs = state.setdefault("consecutive_errors", {})
    lane_paused = state.setdefault("lane_paused", {})
    lane_pause_reason = state.setdefault("lane_pause_reason", {})

    for lane in LANES:
        active_jobs.setdefault(lane, None)
        lane_last_launched.setdefault(lane, None)
        lane_last_launched_job.setdefault(lane, None)
        lane_last_finished.setdefault(lane, None)
        lane_paused.setdefault(lane, False)
        lane_pause_reason.setdefault(lane, "")
        if active_jobs.get(lane) and not lane_last_launched_job.get(lane):
            lane_last_launched_job[lane] = active_jobs[lane]

    for name in MANAGED_JOBS:
        last_by_job.setdefault(name, None)
        runs.setdefault(name, 0)
        errs.setdefault(name, 0)

    state.setdefault("paused", False)
    state.setdefault("pause_reason", "")
    state.setdefault("nb_protein_done", False)
    state.setdefault("nb02_completed", False)
    state.setdefault("nb09_done", False)

    # Smoothly backfill from older single-lane state format if present.
    legacy_active = state.get("active_job")
    if legacy_active in JOB_TO_LANE:
        lane = JOB_TO_LANE[legacy_active]
        if active_jobs.get(lane) is None:
            active_jobs[lane] = legacy_active

    legacy_last_job = state.get("last_launched_job")
    legacy_last_utc = state.get("last_launched_utc")
    if legacy_last_job in JOB_TO_LANE and legacy_last_utc:
        lane = JOB_TO_LANE[legacy_last_job]
        if not last_by_job.get(legacy_last_job):
            last_by_job[legacy_last_job] = legacy_last_utc
        if not lane_last_launched.get(lane):
            lane_last_launched[lane] = legacy_last_utc

    legacy_finished = state.get("last_finished_utc")
    if legacy_last_job in JOB_TO_LANE and legacy_finished:
        lane = JOB_TO_LANE[legacy_last_job]
        if not lane_last_finished.get(lane):
            lane_last_finished[lane] = legacy_finished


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


def _lane_cooldown_remaining_minutes(
    lane: str,
    state: dict[str, Any],
    config: dict[str, Any],
    now: datetime,
) -> float:
    cooldown_min = float(config.get("cooldown_minutes", 0))
    min_interval_min = float(config.get("min_launch_interval_minutes", 20))
    remaining = 0.0

    last_finished = parse_utc(state.get("lane_last_finished_utc", {}).get(lane))
    if last_finished is not None:
        elapsed_min = (now - last_finished).total_seconds() / 60.0
        remaining = max(remaining, cooldown_min - elapsed_min)

    last_launched = parse_utc(state.get("lane_last_launched_utc", {}).get(lane))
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


def _record_lane_error(
    lane: str,
    new_state: dict[str, Any],
    job_name: str,
    job_status: str,
    max_errors: int,
) -> str:
    count = int(new_state["consecutive_errors"].get(job_name, 0)) + 1
    new_state["consecutive_errors"][job_name] = count
    msg = (
        f"[{lane}] {job_name} ended with {job_status} "
        f"(consecutive_errors={count}/{max_errors})."
    )
    if count >= max_errors:
        reason = f"{job_name}_{job_status.lower()}_x{count}"
        new_state["lane_paused"][lane] = True
        new_state["lane_pause_reason"][lane] = reason
        msg += f" Circuit breaker triggered: lane PAUSED ({reason})."
    return msg


def _next_job_for_lane(lane: str, state: dict[str, Any]) -> str | None:
    if lane == "protein":
        return None if state.get("nb_protein_done") else "nb_protein"
    nb02_rem = not state.get("nb02_completed")
    nb09_rem = not state.get("nb09_done")
    if nb02_rem and nb09_rem:
        last_mrna = state.get("lane_last_launched_job", {}).get("mrna")
        return "nb09" if last_mrna == "nb02" else "nb02"
    if nb02_rem:
        return "nb02"
    if nb09_rem:
        return "nb09"
    return None


def _step_lane(
    lane: str,
    new_state: dict[str, Any],
    config: dict[str, Any],
    client: KaggleClient,
    current_time: datetime,
    now_iso: str,
    statuses: dict[str, str],
    status_errors: dict[str, str],
    dry_run: bool,
    repo_root: Path | None,
) -> tuple[bool, str | None, str, int]:
    """Advance one independent lane (`protein` or `mrna`).

    Returns `(state_changed, launched_job_or_none, message, exit_code)`.
    """
    jobs = config["jobs"]
    lane_job_names = LANE_JOBS[lane]

    # a. Lane-scoped fail-closed API error check.
    lane_api_errors = {j: status_errors[j] for j in lane_job_names if j in status_errors}
    if lane_api_errors:
        return (
            False,
            None,
            f"[{lane}] FAIL-CLOSED: status lookup error(s) {lane_api_errors}. No kernel launched.",
            2,
        )

    # b. Lane-scoped mutual-exclusion lock (`protein`: self; `mrna`: nb02 <-> nb09 ONLY).
    lane_statuses = {j: statuses[j] for j in lane_job_names}
    non_terminal = {j: st for j, st in lane_statuses.items() if st not in TERMINAL_STATUSES}
    if non_terminal:
        return (
            False,
            None,
            f"[{lane}] MUTEX HOLD: active/non-terminal {non_terminal} (statuses={lane_statuses}).",
            0,
        )

    # c. Lane-scoped launch-grace race guard.
    active_job = new_state["active_jobs"].get(lane)
    grace_min = float(config.get("launch_grace_minutes", 5))
    lane_last_launched = parse_utc(new_state["lane_last_launched_utc"].get(lane))
    if active_job and lane_last_launched is not None:
        elapsed_since_launch = (current_time - lane_last_launched).total_seconds() / 60.0
        if elapsed_since_launch < grace_min:
            wait_min = grace_min - elapsed_since_launch
            return (
                False,
                None,
                f"[{lane}] GRACE HOLD: {active_job} launched {elapsed_since_launch:.1f}m ago "
                f"(< {grace_min:.1f}m grace, {wait_min:.1f}m left).",
                0,
            )

    # d. Lane pause check.
    if new_state["lane_paused"].get(lane):
        reason = new_state["lane_pause_reason"].get(lane) or "manual"
        return (
            False,
            None,
            f"[{lane}] PAUSED ({reason}). Statuses={lane_statuses}.",
            0,
        )

    max_errors = int(config.get("max_consecutive_errors", 1))
    state_changed = False
    notes: list[str] = []

    # e. Finalize active job in this lane if it has reached a terminal status.
    if active_job in lane_job_names:
        st_active = statuses[active_job]
        new_state["active_jobs"][lane] = None
        new_state["lane_last_finished_utc"][lane] = now_iso
        if st_active != "COMPLETE":
            err_msg = _record_lane_error(lane, new_state, active_job, st_active, max_errors)
            return True, None, err_msg, 0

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
                notes.append(f"nb_protein DONE ({log_note})")
            else:
                notes.append(f"nb_protein chunk COMPLETE ({log_note})")
        elif active_job == "nb02":
            nb02_pattern = jobs["nb02"].get("done_log_regex")
            if nb02_pattern:
                is_done, log_note = _check_log_done(
                    client,
                    jobs["nb02"]["slug"],
                    nb02_pattern,
                )
                if is_done:
                    new_state["nb02_completed"] = True
                    notes.append(f"nb02 DONE ({log_note})")
                else:
                    notes.append(f"nb02 chunk COMPLETE ({log_note})")
            else:
                new_state["nb02_completed"] = True
                notes.append("nb02 COMPLETE")
        elif active_job == "nb09":
            is_done, log_note = _check_log_done(
                client,
                jobs["nb09"]["slug"],
                jobs["nb09"].get("done_log_regex"),
            )
            if is_done:
                new_state["nb09_done"] = True
                notes.append(f"nb09 DONE ({log_note})")
            else:
                notes.append(f"nb09 chunk COMPLETE ({log_note})")

    # f. Select next job in this lane.
    next_job = _next_job_for_lane(lane, new_state)
    if next_job is None:
        prefix = f"{'; '.join(notes)}. " if notes else ""
        return state_changed, None, f"[{lane}] {prefix}DONE.", 0

    # g. Enforce max_runs, lane cooldown, and per-job daily interval cap.
    runs_launched = int(new_state["runs_launched"].get(next_job, 0))
    max_runs = _job_max_runs(jobs, next_job, DEFAULT_MAX_RUNS[next_job])
    if runs_launched >= max_runs:
        new_state["lane_paused"][lane] = True
        new_state["lane_pause_reason"][lane] = f"{next_job}_max_runs_reached"
        prefix = f"{'; '.join(notes)}. " if notes else ""
        return (
            True,
            None,
            f"[{lane}] {prefix}PAUSED: {next_job} runs_launched={runs_launched} reached max_runs={max_runs}.",
            0,
        )

    rem = _lane_cooldown_remaining_minutes(lane, new_state, config, current_time)
    if rem > 0:
        prefix = f"{'; '.join(notes)}. " if notes else ""
        return (
            state_changed,
            None,
            f"[{lane}] {prefix}COOLDOWN: waiting {rem:.1f}m before launching {next_job}.",
            0,
        )

    job_rem = _job_interval_remaining_minutes(next_job, new_state, config, current_time)
    if job_rem > 0:
        prefix = f"{'; '.join(notes)}. " if notes else ""
        return (
            state_changed,
            None,
            f"[{lane}] {prefix}DAILY_CAP: {next_job} waiting {job_rem / 60.0:.1f}h "
            f"({job_rem:.0f}m) before next allowed run.",
            0,
        )

    # h. Launch next_job.
    raw_folder = jobs[next_job]["folder"]
    folder = str((repo_root / raw_folder).resolve()) if repo_root is not None else raw_folder
    if not dry_run:
        client.push_kernel(folder)

    new_runs = runs_launched + 1
    new_state["active_jobs"][lane] = next_job
    new_state["lane_last_launched_job"][lane] = next_job
    new_state["lane_last_launched_utc"][lane] = now_iso
    new_state["last_launched_utc_by_job"][next_job] = now_iso
    new_state["runs_launched"][next_job] = new_runs

    action_verb = "DRY-RUN: would launch" if dry_run else "LAUNCHED"
    launch_msg = f"{action_verb} {next_job} ({jobs[next_job]['slug']}) run #{new_runs}."
    prefix = f"{'; '.join(notes)}. " if notes else ""
    return True, (None if dry_run else next_job), f"[{lane}] {prefix}{launch_msg}", 0


def step(
    state: dict[str, Any],
    config: dict[str, Any],
    client: KaggleClient,
    now: datetime | None = None,
    dry_run: bool = False,
    repo_root: Path | None = None,
) -> dict[str, Any]:
    """Run one deterministic scheduler tick across independent `protein` and `mrna` lanes."""
    current_time = now or utc_now()
    now_iso = format_utc(current_time)
    new_state = copy.deepcopy(state)
    _ensure_state_maps(new_state)
    jobs = config["jobs"]

    # Query status of all 3 managed notebooks independently.
    statuses: dict[str, str] = {}
    status_errors: dict[str, str] = {}
    for job_name in MANAGED_JOBS:
        slug = jobs[job_name]["slug"]
        try:
            raw_status = client.get_status(slug)
            statuses[job_name] = normalize_status(raw_status)
        except Exception as exc:
            status_errors[job_name] = f"{type(exc).__name__}: {exc}"

    if new_state.get("paused"):
        msg = (
            f"PAUSED ({new_state.get('pause_reason') or 'manual'}). "
            f"Statuses={statuses}. Errors={status_errors or '-'}."
        )
        return {
            "state": new_state,
            "state_changed": False,
            "launched": [],
            "statuses": statuses,
            "message": msg,
            "exit_code": 0,
        }

    if new_state.get("phase") == "ALL_DONE":
        return {
            "state": new_state,
            "state_changed": False,
            "launched": [],
            "statuses": statuses,
            "message": f"ALL_DONE. Statuses={statuses}. No further runs scheduled.",
            "exit_code": 0,
        }

    any_changed = False
    launched: list[str] = []
    messages: list[str] = []
    max_exit_code = 0

    for lane in LANES:
        changed, l_job, l_msg, l_rc = _step_lane(
            lane=lane,
            new_state=new_state,
            config=config,
            client=client,
            current_time=current_time,
            now_iso=now_iso,
            statuses=statuses,
            status_errors=status_errors,
            dry_run=dry_run,
            repo_root=repo_root,
        )
        any_changed = any_changed or changed
        if l_job is not None:
            launched.append(l_job)
        messages.append(l_msg)
        max_exit_code = max(max_exit_code, l_rc)

    if (
        new_state.get("nb_protein_done")
        and new_state.get("nb02_completed")
        and new_state.get("nb09_done")
    ):
        new_state["phase"] = "ALL_DONE"
        new_state["last_action"] = "all_done"
        any_changed = True
    else:
        new_state["phase"] = "PARALLEL_LANES"
        if launched:
            new_state["last_action"] = "launched_" + "_and_".join(launched)
        elif any_changed:
            new_state["last_action"] = "lanes_updated"

    return {
        "state": new_state,
        "state_changed": any_changed,
        "launched": launched,
        "statuses": statuses,
        "message": " | ".join(messages),
        "exit_code": max_exit_code,
    }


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
        return new_state, True, "Scheduler paused manually (both lanes)."

    if action == "resume":
        new_state["paused"] = False
        new_state["pause_reason"] = ""
        new_state["lane_paused"] = {lane: False for lane in LANES}
        new_state["lane_pause_reason"] = {lane: "" for lane in LANES}
        new_state["consecutive_errors"] = {name: 0 for name in MANAGED_JOBS}
        new_state["last_action"] = "manual_resume"
        return new_state, True, "Scheduler resumed (both lanes) and consecutive error counters reset."

    if action == "reset-protein":
        new_state["phase"] = "PARALLEL_LANES"
        new_state["nb_protein_done"] = False
        new_state["active_jobs"]["protein"] = None
        new_state["lane_last_launched_utc"]["protein"] = None
        new_state["last_launched_utc_by_job"]["nb_protein"] = None
        new_state["lane_paused"]["protein"] = False
        new_state["lane_pause_reason"]["protein"] = ""
        new_state["paused"] = False
        new_state["pause_reason"] = ""
        new_state["consecutive_errors"]["nb_protein"] = 0
        new_state["last_action"] = "manual_reset_protein"
        return new_state, True, "Reset `protein` lane to run nb_protein next (self-mutex enforced)."

    if action == "reset-nb02":
        new_state["phase"] = "PARALLEL_LANES"
        new_state["nb02_completed"] = False
        new_state["active_jobs"]["mrna"] = None
        new_state["lane_last_launched_job"]["mrna"] = "nb09"
        new_state["lane_last_launched_utc"]["mrna"] = None
        new_state["last_launched_utc_by_job"]["nb02"] = None
        new_state["lane_paused"]["mrna"] = False
        new_state["lane_pause_reason"]["mrna"] = ""
        new_state["paused"] = False
        new_state["pause_reason"] = ""
        new_state["consecutive_errors"]["nb02"] = 0
        new_state["last_action"] = "manual_reset_nb02"
        return new_state, True, "Reset `mrna` lane to run nb02 next (nb02 <-> nb09 mutex enforced)."

    if action == "reset-nb09":
        new_state["phase"] = "PARALLEL_LANES"
        new_state["nb09_done"] = False
        new_state["active_jobs"]["mrna"] = None
        new_state["lane_last_launched_job"]["mrna"] = "nb02"
        new_state["lane_last_launched_utc"]["mrna"] = None
        new_state["last_launched_utc_by_job"]["nb09"] = None
        new_state["lane_paused"]["mrna"] = False
        new_state["lane_pause_reason"]["mrna"] = ""
        new_state["paused"] = False
        new_state["pause_reason"] = ""
        new_state["consecutive_errors"]["nb09"] = 0
        new_state["last_action"] = "manual_reset_nb09"
        return new_state, True, "Reset `mrna` lane to run nb09 next (nb02 <-> nb09 mutex enforced)."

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
    active = state.get("active_jobs", {})
    last_job = state.get("lane_last_launched_job", {})
    lp = state.get("lane_paused", {})
    lpr = state.get("lane_pause_reason", {})
    lines = [
        "### Kaggle 2-Lane Scheduler Summary",
        "",
        "| Field | Value |",
        "| --- | --- |",
        f"| Action | `{action}` |",
        f"| Phase | `{state.get('phase')}` |",
        f"| Global Paused | `{state.get('paused')}` (`{state.get('pause_reason') or '-'}`) |",
        f"| Lane `protein` | active=`{active.get('protein')}`, last_job=`{last_job.get('protein')}`, paused=`{lp.get('protein')}` (`{lpr.get('protein') or '-'}`) |",
        f"| Lane `mrna` (`nb02`↔`nb09`) | active=`{active.get('mrna')}`, last_job=`{last_job.get('mrna')}`, paused=`{lp.get('mrna')}` (`{lpr.get('mrna') or '-'}`) |",
        f"| `nb_protein` | `{statuses.get('nb_protein', 'N/A')}` (runs={runs.get('nb_protein', 0)}, done={state.get('nb_protein_done')}, last={last_by_job.get('nb_protein') or '-'}) |",
        f"| `nb02` | `{statuses.get('nb02', 'N/A')}` (runs={runs.get('nb02', 0)}, completed={state.get('nb02_completed')}, last={last_by_job.get('nb02') or '-'}) |",
        f"| `nb09` | `{statuses.get('nb09', 'N/A')}` (runs={runs.get('nb09', 0)}, done={state.get('nb09_done')}, last={last_by_job.get('nb09') or '-'}) |",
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
        description="2-lane Kaggle scheduler (`protein` independent; `nb02` <-> `nb09` strict sequential)."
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
