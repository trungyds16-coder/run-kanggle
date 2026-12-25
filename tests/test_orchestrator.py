from __future__ import annotations

import copy
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import orchestrator  # noqa: E402

NB09_SLUG = "tlabtool/nb09-final-msa-deep-clean-pure"
NB02_SLUG = "tlabtool/notebook26dc1c1597"


class FakeKaggleClient:
    def __init__(
        self,
        statuses: dict[str, object] | None = None,
        logs: dict[str, str] | None = None,
        status_errors: dict[str, Exception] | None = None,
        log_errors: dict[str, Exception] | None = None,
    ) -> None:
        self.statuses = statuses or {NB09_SLUG: "COMPLETE", NB02_SLUG: "COMPLETE"}
        self.logs = logs or {}
        self.status_errors = status_errors or {}
        self.log_errors = log_errors or {}
        self.pushed: list[str] = []

    def get_status(self, slug: str) -> object:
        if slug in self.status_errors:
            raise self.status_errors[slug]
        return self.statuses[slug]

    def get_logs(self, slug: str) -> str:
        if slug in self.log_errors:
            raise self.log_errors[slug]
        return self.logs.get(slug, "")

    def push_kernel(self, folder: str) -> dict[str, str]:
        self.pushed.append(folder)
        return {"status": "pushed", "folder": folder}


def make_config() -> dict:
    return {
        "jobs": {
            "nb09": {
                "slug": NB09_SLUG,
                "folder": "kernels/nb09",
                "done_log_regex": r"\[PHA 2 XONG\]\s+status=DONE",
            },
            "nb02": {
                "slug": NB02_SLUG,
                "folder": "kernels/nb02",
                "done_log_regex": None,
            },
        },
        "cooldown_minutes": 10,
        "min_launch_interval_minutes": 20,
        "launch_grace_minutes": 5,
        "max_consecutive_errors": 2,
        "max_nb09_runs": 20,
    }


def make_state(**overrides) -> dict:
    base = {
        "phase": "WAIT_INITIAL_NB09",
        "nb02_completed": False,
        "nb09_done": False,
        "active_job": "nb09",
        "last_launched_job": "nb09",
        "last_launched_utc": "2026-12-25T10:00:00Z",
        "last_finished_utc": None,
        "nb09_runs_launched": 0,
        "nb02_runs_launched": 0,
        "consecutive_errors": {"nb09": 0, "nb02": 0},
        "paused": False,
        "pause_reason": "",
        "last_action": "init",
    }
    base.update(overrides)
    return base


T0 = datetime(2026, 12, 25, 12, 0, 0, tzinfo=timezone.utc)


def test_normalize_status_variants() -> None:
    assert orchestrator.normalize_status("KernelWorkerStatus.RUNNING") == "RUNNING"
    assert orchestrator.normalize_status({"status": "complete"}) == "COMPLETE"
    assert orchestrator.normalize_status(SimpleNamespace(status=SimpleNamespace(name="QUEUED"))) == "QUEUED"
    assert orchestrator.normalize_status(None) == "UNKNOWN"


@pytest.mark.parametrize("active_status", ["RUNNING", "QUEUED", "NEW", "CANCEL_REQUESTED", "UNKNOWN"])
def test_mutex_holds_when_either_managed_job_non_terminal(active_status: str) -> None:
    cfg = make_config()
    st = make_state(phase="RUN_NB02", active_job=None, last_finished_utc="2026-12-25T11:00:00Z")

    client_nb09_active = FakeKaggleClient({NB09_SLUG: f"KernelWorkerStatus.{active_status}", NB02_SLUG: "COMPLETE"})
    r1 = orchestrator.step(st, cfg, client_nb09_active, now=T0)
    assert r1["exit_code"] == 0
    assert r1["launched"] is None
    assert r1["state_changed"] is False
    assert client_nb09_active.pushed == []

    client_nb02_active = FakeKaggleClient({NB09_SLUG: "COMPLETE", NB02_SLUG: active_status})
    r2 = orchestrator.step(st, cfg, client_nb02_active, now=T0)
    assert r2["exit_code"] == 0
    assert r2["launched"] is None
    assert r2["state_changed"] is False
    assert client_nb02_active.pushed == []


def test_fail_closed_on_status_api_error() -> None:
    cfg = make_config()
    st = make_state(phase="RUN_NB02", active_job=None, last_finished_utc="2026-12-25T11:00:00Z")
    client = FakeKaggleClient(status_errors={NB09_SLUG: RuntimeError("503 Service Unavailable")})

    res = orchestrator.step(st, cfg, client, now=T0)
    assert res["exit_code"] != 0
    assert res["launched"] is None
    assert res["state_changed"] is False
    assert client.pushed == []


def test_wait_initial_nb09_soft_stop_and_done_detection() -> None:
    cfg = make_config()
    st = make_state()

    # Still running -> hold without mutating state.
    c_run = FakeKaggleClient({NB09_SLUG: "RUNNING", NB02_SLUG: "COMPLETE"})
    r_run = orchestrator.step(st, cfg, c_run, now=T0)
    assert r_run["state_changed"] is False
    assert c_run.pushed == []

    # With non-zero cooldown, transition happens and waits before pushing.
    c_soft = FakeKaggleClient(
        {NB09_SLUG: "COMPLETE", NB02_SLUG: "COMPLETE"},
        logs={NB09_SLUG: "[PHA 2 XONG] status=SOFT_STOP | staged=100"},
    )
    r_soft = orchestrator.step(st, cfg, c_soft, now=T0)
    assert r_soft["state_changed"] is True
    assert r_soft["launched"] is None
    assert r_soft["state"]["phase"] == "RUN_NB02"
    assert r_soft["state"]["nb09_done"] is False
    assert r_soft["state"]["active_job"] is None
    assert c_soft.pushed == []

    # Complete with DONE -> RUN_NB02, nb09_done becomes True.
    c_done = FakeKaggleClient(
        {NB09_SLUG: "COMPLETE", NB02_SLUG: "COMPLETE"},
        logs={NB09_SLUG: "ok\n[PHA 2 XONG] status=DONE | staged=500"},
    )
    r_done = orchestrator.step(st, cfg, c_done, now=T0)
    assert r_done["state"]["phase"] == "RUN_NB02"
    assert r_done["state"]["nb09_done"] is True


def test_direct_handoff_when_cooldown_zero() -> None:
    cfg = make_config()
    cfg["cooldown_minutes"] = 0
    cfg["max_consecutive_errors"] = 1

    # 1. WAIT_INITIAL_NB09 -> transitions and launches nb02 on the same tick.
    st = make_state(last_launched_utc="2026-12-25T10:00:00Z")
    c_soft = FakeKaggleClient(
        {NB09_SLUG: "CANCEL_ACKNOWLEDGED", NB02_SLUG: "COMPLETE"},
        logs={NB09_SLUG: "[PHA 2 XONG] status=SOFT_STOP | remaining=5000"},
    )
    r1 = orchestrator.step(st, cfg, c_soft, now=T0, repo_root=REPO_ROOT)
    assert r1["state_changed"] is True
    assert r1["launched"] == "nb02"
    assert r1["state"]["phase"] == "RUN_NB02"
    assert r1["state"]["active_job"] == "nb02"
    assert len(c_soft.pushed) == 1
    assert c_soft.pushed[0].endswith(str(Path("kernels/nb02")))

    # 2. RUN_NB02 COMPLETE -> transitions to LOOP_NB09 and launches nb09 on the same tick.
    c_ok = FakeKaggleClient({NB09_SLUG: "COMPLETE", NB02_SLUG: "COMPLETE"})
    r2 = orchestrator.step(r1["state"], cfg, c_ok, now=T0 + timedelta(hours=1), repo_root=REPO_ROOT)
    assert r2["state_changed"] is True
    assert r2["launched"] == "nb09"
    assert r2["state"]["phase"] == "LOOP_NB09"
    assert r2["state"]["nb02_completed"] is True
    assert r2["state"]["active_job"] == "nb09"
    assert r2["state"]["nb09_runs_launched"] == 1

    # 3. LOOP_NB09 SOFT_STOP -> launches next nb09 chunk on the same tick.
    r3 = orchestrator.step(r2["state"], cfg, c_soft_done := FakeKaggleClient(
        {NB09_SLUG: "COMPLETE", NB02_SLUG: "COMPLETE"},
        logs={NB09_SLUG: "[PHA 2 XONG] status=SOFT_STOP | remaining=2000"},
    ), now=T0 + timedelta(hours=12), repo_root=REPO_ROOT)
    assert r3["state_changed"] is True
    assert r3["launched"] == "nb09"
    assert r3["state"]["phase"] == "LOOP_NB09"
    assert r3["state"]["nb09_runs_launched"] == 2
    assert len(c_soft_done.pushed) == 1

    # 4. LOOP_NB09 DONE -> ALL_DONE, no launch.
    c_done = FakeKaggleClient(
        {NB09_SLUG: "COMPLETE", NB02_SLUG: "COMPLETE"},
        logs={NB09_SLUG: "[PHA 2 XONG] status=DONE | staged=12000"},
    )
    r4 = orchestrator.step(r3["state"], cfg, c_done, now=T0 + timedelta(hours=24), repo_root=REPO_ROOT)
    assert r4["state"]["phase"] == "ALL_DONE"
    assert r4["state"]["nb09_done"] is True
    assert r4["launched"] is None
    assert c_done.pushed == []


def test_immediate_pause_on_first_error_when_max_consecutive_errors_is_one() -> None:
    cfg = make_config()
    cfg["cooldown_minutes"] = 0
    cfg["max_consecutive_errors"] = 1

    c_err = FakeKaggleClient({NB09_SLUG: "ERROR", NB02_SLUG: "CANCEL_ACKNOWLEDGED"})

    st2 = make_state(phase="RUN_NB02", active_job="nb02", last_launched_utc="2026-12-25T11:00:00Z")
    r2 = orchestrator.step(st2, cfg, c_err, now=T0)
    assert r2["exit_code"] == 0
    assert r2["launched"] is None
    assert r2["state"]["paused"] is True
    assert r2["state"]["pause_reason"] == "nb02_cancel_acknowledged_x1"

    st9 = make_state(phase="LOOP_NB09", nb02_completed=True, active_job="nb09", last_launched_utc="2026-12-25T11:00:00Z")
    r9 = orchestrator.step(st9, cfg, c_err, now=T0)
    assert r9["exit_code"] == 0
    assert r9["launched"] is None
    assert r9["state"]["paused"] is True
    assert r9["state"]["pause_reason"] == "nb09_error_x1"


def test_direct_handoff_still_respects_min_launch_interval() -> None:
    cfg = make_config()
    cfg["cooldown_minutes"] = 0
    cfg["min_launch_interval_minutes"] = 20
    st = make_state(last_launched_utc="2026-12-25T11:50:00Z")  # 10m ago (< 20m min interval)
    client = FakeKaggleClient({NB09_SLUG: "CANCEL_ACKNOWLEDGED", NB02_SLUG: "COMPLETE"})

    res = orchestrator.step(st, cfg, client, now=T0, repo_root=REPO_ROOT)
    assert res["state_changed"] is True
    assert res["state"]["phase"] == "RUN_NB02"
    assert res["launched"] is None
    assert client.pushed == []
    assert "Cooldown waiting 10.0m" in res["message"]


def test_cooldown_and_min_launch_interval_enforced() -> None:
    cfg = make_config()
    client = FakeKaggleClient({NB09_SLUG: "COMPLETE", NB02_SLUG: "COMPLETE"})

    # Finished 5m ago (< 10m cooldown) -> wait.
    st_cool = make_state(
        phase="RUN_NB02",
        active_job=None,
        last_finished_utc="2026-12-25T11:55:00Z",
        last_launched_utc="2026-12-25T10:00:00Z",
    )
    r1 = orchestrator.step(st_cool, cfg, client, now=T0)
    assert r1["launched"] is None
    assert r1["state_changed"] is False

    # Finished 12m ago (>= 10m), but launched 15m ago (< 20m min interval) -> wait.
    st_interval = make_state(
        phase="RUN_NB02",
        active_job=None,
        last_finished_utc="2026-12-25T11:48:00Z",
        last_launched_utc="2026-12-25T11:45:00Z",
    )
    r2 = orchestrator.step(st_interval, cfg, client, now=T0)
    assert r2["launched"] is None
    assert r2["state_changed"] is False
    assert client.pushed == []


def test_launch_grace_guard_ignores_stale_complete() -> None:
    cfg = make_config()
    client = FakeKaggleClient({NB09_SLUG: "COMPLETE", NB02_SLUG: "COMPLETE"})
    st = make_state(
        phase="RUN_NB02",
        active_job="nb02",
        last_launched_job="nb02",
        last_launched_utc="2026-12-25T11:57:00Z",  # 3m ago (< 5m grace)
    )
    res = orchestrator.step(st, cfg, client, now=T0)
    assert res["launched"] is None
    assert res["state_changed"] is False
    assert res["state"]["active_job"] == "nb02"
    assert client.pushed == []


def test_run_nb02_transitions_to_loop_nb09_or_all_done() -> None:
    cfg = make_config()
    st = make_state(
        phase="RUN_NB02",
        active_job=None,
        last_finished_utc="2026-12-25T11:00:00Z",
        last_launched_utc="2026-12-25T10:00:00Z",
    )
    client = FakeKaggleClient({NB09_SLUG: "COMPLETE", NB02_SLUG: "COMPLETE"})

    # Launch NB02.
    r_launch = orchestrator.step(st, cfg, client, now=T0, repo_root=REPO_ROOT)
    assert r_launch["launched"] == "nb02"
    assert r_launch["state"]["active_job"] == "nb02"
    assert r_launch["state"]["nb02_runs_launched"] == 1
    assert len(client.pushed) == 1
    assert client.pushed[0].endswith(str(Path("kernels/nb02")))

    # Finish NB02 after grace period when nb09_done is False -> LOOP_NB09.
    r_done_loop = orchestrator.step(r_launch["state"], cfg, client, now=T0 + timedelta(minutes=30))
    assert r_done_loop["state"]["phase"] == "LOOP_NB09"
    assert r_done_loop["state"]["nb02_completed"] is True
    assert r_done_loop["state"]["active_job"] is None

    # If nb09_done was already True -> ALL_DONE.
    st_nb09_done = copy.deepcopy(r_launch["state"])
    st_nb09_done["nb09_done"] = True
    r_all_done = orchestrator.step(st_nb09_done, cfg, client, now=T0 + timedelta(minutes=30))
    assert r_all_done["state"]["phase"] == "ALL_DONE"
    assert r_all_done["state"]["nb02_completed"] is True


def test_loop_nb09_continues_on_soft_stop_and_finishes_on_done() -> None:
    cfg = make_config()
    st = make_state(
        phase="LOOP_NB09",
        nb02_completed=True,
        active_job=None,
        last_finished_utc="2026-12-25T11:00:00Z",
        last_launched_utc="2026-12-25T10:00:00Z",
    )

    c1 = FakeKaggleClient(
        {NB09_SLUG: "COMPLETE", NB02_SLUG: "COMPLETE"},
        logs={NB09_SLUG: "[PHA 2 XONG] status=SOFT_STOP | remaining=5000"},
    )
    # Launch chunk 1.
    r1 = orchestrator.step(st, cfg, c1, now=T0, repo_root=REPO_ROOT)
    assert r1["launched"] == "nb09"
    assert r1["state"]["nb09_runs_launched"] == 1

    # Chunk 1 finishes with SOFT_STOP -> stays in LOOP_NB09.
    r2 = orchestrator.step(r1["state"], cfg, c1, now=T0 + timedelta(hours=11))
    assert r2["state"]["phase"] == "LOOP_NB09"
    assert r2["state"]["nb09_done"] is False
    assert r2["state"]["active_job"] is None

    # Launch chunk 2 after cooldown.
    c2 = FakeKaggleClient(
        {NB09_SLUG: "COMPLETE", NB02_SLUG: "COMPLETE"},
        logs={NB09_SLUG: "[PHA 2 XONG] status=DONE | staged=12000"},
    )
    r3 = orchestrator.step(r2["state"], cfg, c2, now=T0 + timedelta(hours=11, minutes=15), repo_root=REPO_ROOT)
    assert r3["launched"] == "nb09"
    assert r3["state"]["nb09_runs_launched"] == 2

    # Chunk 2 finishes with DONE -> ALL_DONE.
    r4 = orchestrator.step(r3["state"], cfg, c2, now=T0 + timedelta(hours=15))
    assert r4["state"]["phase"] == "ALL_DONE"
    assert r4["state"]["nb09_done"] is True


def test_circuit_breaker_pauses_after_two_consecutive_errors() -> None:
    cfg = make_config()
    c_err = FakeKaggleClient({NB09_SLUG: "ERROR", NB02_SLUG: "ERROR"})

    # NB02 error #1 -> not paused yet.
    st2 = make_state(phase="RUN_NB02", active_job="nb02", last_launched_utc="2026-12-25T11:00:00Z")
    r1 = orchestrator.step(st2, cfg, c_err, now=T0)
    assert r1["state"]["paused"] is False
    assert r1["state"]["consecutive_errors"]["nb02"] == 1

    # NB02 error #2 -> paused!
    st2b = copy.deepcopy(r1["state"])
    st2b["active_job"] = "nb02"
    st2b["last_launched_utc"] = "2026-12-25T11:00:00Z"
    r2 = orchestrator.step(st2b, cfg, c_err, now=T0 + timedelta(minutes=30))
    assert r2["state"]["paused"] is True
    assert r2["state"]["pause_reason"] == "nb02_error_x2"

    # NB09 error #1 -> #2 -> paused!
    st9 = make_state(phase="LOOP_NB09", nb02_completed=True, active_job="nb09", last_launched_utc="2026-12-25T11:00:00Z")
    r3 = orchestrator.step(st9, cfg, c_err, now=T0)
    assert r3["state"]["paused"] is False
    assert r3["state"]["consecutive_errors"]["nb09"] == 1

    st9b = copy.deepcopy(r3["state"])
    st9b["active_job"] = "nb09"
    st9b["last_launched_utc"] = "2026-12-25T11:00:00Z"
    r4 = orchestrator.step(st9b, cfg, c_err, now=T0 + timedelta(minutes=30))
    assert r4["state"]["paused"] is True
    assert r4["state"]["pause_reason"] == "nb09_error_x2"


def test_pause_resume_dry_run_and_max_nb09_runs_cap() -> None:
    cfg = make_config()
    client = FakeKaggleClient({NB09_SLUG: "COMPLETE", NB02_SLUG: "COMPLETE"})
    st = make_state(
        phase="LOOP_NB09",
        nb02_completed=True,
        active_job=None,
        last_finished_utc="2026-12-25T11:00:00Z",
        last_launched_utc="2026-12-25T10:00:00Z",
    )

    # Pause blocks launches.
    paused, changed, _ = orchestrator.apply_manual_action(st, "pause")
    assert changed is True
    assert paused["paused"] is True
    rp = orchestrator.step(paused, cfg, client, now=T0)
    assert rp["launched"] is None
    assert rp["state_changed"] is False

    # Resume clears pause and error counters.
    paused["consecutive_errors"] = {"nb09": 1, "nb02": 1}
    resumed, changed, _ = orchestrator.apply_manual_action(paused, "resume")
    assert changed is True
    assert resumed["paused"] is False
    assert resumed["consecutive_errors"] == {"nb09": 0, "nb02": 0}

    # Dry-run never calls push_kernel.
    r_dry = orchestrator.step(resumed, cfg, client, now=T0, dry_run=True)
    assert r_dry["launched"] is None
    assert client.pushed == []
    assert "DRY-RUN" in r_dry["message"]

    # max_nb09_runs cap pauses instead of launching.
    st_cap = copy.deepcopy(resumed)
    st_cap["nb09_runs_launched"] = 20
    r_cap = orchestrator.step(st_cap, cfg, client, now=T0)
    assert r_cap["launched"] is None
    assert r_cap["state"]["paused"] is True
    assert r_cap["state"]["pause_reason"] == "nb09_max_runs_reached"
    assert client.pushed == []
