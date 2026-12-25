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

PROT_SLUG = "tlabtool/notebookb1de757e8c"
NB02_SLUG = "tlabtool/notebook26dc1c1597"
NB09_SLUG = "tlabtool/nb09-final-msa-deep-clean-pure"


class FakeKaggleClient:
    def __init__(
        self,
        statuses: dict[str, object] | None = None,
        logs: dict[str, str] | None = None,
        status_errors: dict[str, Exception] | None = None,
    ) -> None:
        self.statuses = statuses or {
            PROT_SLUG: "COMPLETE",
            NB02_SLUG: "COMPLETE",
            NB09_SLUG: "COMPLETE",
        }
        self.logs = logs or {}
        self.status_errors = status_errors or {}
        self.pushed: list[str] = []

    def get_status(self, slug: str) -> object:
        if slug in self.status_errors:
            raise self.status_errors[slug]
        return self.statuses[slug]

    def get_logs(self, slug: str) -> str:
        return self.logs.get(slug, "")

    def push_kernel(self, folder: str) -> dict[str, str]:
        self.pushed.append(folder)
        return {"status": "pushed", "folder": folder}


def make_config() -> dict:
    return {
        "jobs": {
            "nb_protein": {
                "slug": PROT_SLUG,
                "folder": "kernels/nb_protein",
                "done_log_regex": r"(\[DONE\]\s+Toàn bộ kho FULL Human Swiss-Prot|\[COMPLETE\s*\|\s*completed\])",
                "max_runs": 30,
            },
            "nb02": {
                "slug": NB02_SLUG,
                "folder": "kernels/nb02",
                "done_log_regex": None,
                "max_runs": 2,
            },
            "nb09": {
                "slug": NB09_SLUG,
                "folder": "kernels/nb09",
                "done_log_regex": r"\[PHA 2 XONG\]\s+status=DONE",
                "max_runs": 90,
            },
        },
        "cooldown_minutes": 0,
        "min_launch_interval_minutes": 20,
        "launch_grace_minutes": 5,
        "max_consecutive_errors": 1,
    }


def make_state(**overrides) -> dict:
    base = {
        "phase": "LOOP_PROTEIN",
        "nb_protein_done": False,
        "nb02_completed": False,
        "nb09_done": False,
        "active_job": None,
        "last_launched_job": None,
        "last_launched_utc": None,
        "last_finished_utc": None,
        "runs_launched": {"nb_protein": 0, "nb02": 0, "nb09": 0},
        "consecutive_errors": {"nb_protein": 0, "nb02": 0, "nb09": 0},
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


@pytest.mark.parametrize("busy_slug", [PROT_SLUG, NB02_SLUG, NB09_SLUG])
@pytest.mark.parametrize("active_status", ["RUNNING", "QUEUED", "NEW", "CANCEL_REQUESTED", "UNKNOWN"])
def test_3way_mutex_holds_when_any_managed_job_non_terminal(busy_slug: str, active_status: str) -> None:
    cfg = make_config()
    st = make_state()
    statuses = {PROT_SLUG: "COMPLETE", NB02_SLUG: "COMPLETE", NB09_SLUG: "COMPLETE"}
    statuses[busy_slug] = f"KernelWorkerStatus.{active_status}"
    client = FakeKaggleClient(statuses)

    res = orchestrator.step(st, cfg, client, now=T0)
    assert res["exit_code"] == 0
    assert res["launched"] is None
    assert res["state_changed"] is False
    assert client.pushed == []


def test_fail_closed_on_status_api_error() -> None:
    cfg = make_config()
    st = make_state()
    client = FakeKaggleClient(status_errors={NB09_SLUG: RuntimeError("503 Service Unavailable")})

    res = orchestrator.step(st, cfg, client, now=T0)
    assert res["exit_code"] != 0
    assert res["launched"] is None
    assert res["state_changed"] is False
    assert client.pushed == []


@pytest.mark.parametrize(
    "done_log",
    [
        "[DONE] Toàn bộ kho FULL Human Swiss-Prot (50-3000 aa) đã có MSA trên Drive!",
        "[COMPLETE | completed] Mới=42 | Uploaded=42 | Còn=0",
    ],
)
def test_full_3nb_pipeline_protein_to_nb02_to_nb09_to_all_done(done_log: str) -> None:
    cfg = make_config()
    st = make_state()

    # 1. Launch nb_protein run #1.
    c_soft_prot = FakeKaggleClient(logs={PROT_SLUG: "[COMPLETE | soft_stop_11h_resume_next_session] Còn=1000"})
    r1 = orchestrator.step(st, cfg, c_soft_prot, now=T0, repo_root=REPO_ROOT)
    assert r1["launched"] == "nb_protein"
    assert r1["state"]["runs_launched"]["nb_protein"] == 1
    assert c_soft_prot.pushed[0].endswith(str(Path("kernels/nb_protein")))

    # 2. nb_protein soft-stop -> relaunch run #2 on same tick.
    r2 = orchestrator.step(r1["state"], cfg, c_soft_prot, now=T0 + timedelta(hours=12), repo_root=REPO_ROOT)
    assert r2["launched"] == "nb_protein"
    assert r2["state"]["phase"] == "LOOP_PROTEIN"
    assert r2["state"]["runs_launched"]["nb_protein"] == 2

    # 3. nb_protein DONE -> hand off directly to nb02 on same tick.
    c_done_prot = FakeKaggleClient(logs={PROT_SLUG: done_log})
    r3 = orchestrator.step(r2["state"], cfg, c_done_prot, now=T0 + timedelta(hours=24), repo_root=REPO_ROOT)
    assert r3["launched"] == "nb02"
    assert r3["state"]["nb_protein_done"] is True
    assert r3["state"]["phase"] == "RUN_NB02"
    assert r3["state"]["runs_launched"]["nb02"] == 1
    assert c_done_prot.pushed[0].endswith(str(Path("kernels/nb02")))

    # 4. nb02 COMPLETE -> hand off directly to nb09 run #1 on same tick.
    c_soft_nb09 = FakeKaggleClient(logs={NB09_SLUG: "[PHA 2 XONG] status=SOFT_STOP | remaining=5000"})
    r4 = orchestrator.step(r3["state"], cfg, c_soft_nb09, now=T0 + timedelta(hours=36), repo_root=REPO_ROOT)
    assert r4["launched"] == "nb09"
    assert r4["state"]["nb02_completed"] is True
    assert r4["state"]["phase"] == "LOOP_NB09"
    assert r4["state"]["runs_launched"]["nb09"] == 1
    assert c_soft_nb09.pushed[0].endswith(str(Path("kernels/nb09")))

    # 5. nb09 SOFT_STOP -> relaunch nb09 run #2.
    r5 = orchestrator.step(r4["state"], cfg, c_soft_nb09, now=T0 + timedelta(hours=48), repo_root=REPO_ROOT)
    assert r5["launched"] == "nb09"
    assert r5["state"]["runs_launched"]["nb09"] == 2

    # 6. nb09 DONE -> ALL_DONE, zero push.
    c_done_nb09 = FakeKaggleClient(logs={NB09_SLUG: "[PHA 2 XONG] status=DONE | staged=12000"})
    r6 = orchestrator.step(r5["state"], cfg, c_done_nb09, now=T0 + timedelta(hours=60), repo_root=REPO_ROOT)
    assert r6["state"]["phase"] == "ALL_DONE"
    assert r6["state"]["nb09_done"] is True
    assert r6["launched"] is None
    assert c_done_nb09.pushed == []


@pytest.mark.parametrize(
    "phase,job_name,err_status",
    [
        ("LOOP_PROTEIN", "nb_protein", "ERROR"),
        ("RUN_NB02", "nb02", "CANCEL_ACKNOWLEDGED"),
        ("LOOP_NB09", "nb09", "ERROR"),
    ],
)
def test_immediate_pause_on_first_error_for_all_3_jobs(phase: str, job_name: str, err_status: str) -> None:
    cfg = make_config()
    st = make_state(
        phase=phase,
        active_job=job_name,
        last_launched_job=job_name,
        last_launched_utc="2026-12-25T11:00:00Z",
    )
    statuses = {PROT_SLUG: "COMPLETE", NB02_SLUG: "COMPLETE", NB09_SLUG: "COMPLETE"}
    slug = cfg["jobs"][job_name]["slug"]
    statuses[slug] = err_status
    client = FakeKaggleClient(statuses)

    res = orchestrator.step(st, cfg, client, now=T0)
    assert res["exit_code"] == 0
    assert res["launched"] is None
    assert res["state"]["paused"] is True
    assert res["state"]["pause_reason"] == f"{job_name}_{err_status.lower()}_x1"
    assert client.pushed == []


def test_max_runs_caps_for_protein_and_nb09() -> None:
    cfg = make_config()
    client = FakeKaggleClient()

    st_prot = make_state(phase="LOOP_PROTEIN", runs_launched={"nb_protein": 30, "nb02": 0, "nb09": 0})
    r1 = orchestrator.step(st_prot, cfg, client, now=T0)
    assert r1["launched"] is None
    assert r1["state"]["paused"] is True
    assert r1["state"]["pause_reason"] == "nb_protein_max_runs_reached"

    st_nb09 = make_state(
        phase="LOOP_NB09",
        nb_protein_done=True,
        nb02_completed=True,
        runs_launched={"nb_protein": 10, "nb02": 1, "nb09": 90},
    )
    r2 = orchestrator.step(st_nb09, cfg, client, now=T0)
    assert r2["launched"] is None
    assert r2["state"]["paused"] is True
    assert r2["state"]["pause_reason"] == "nb09_max_runs_reached"
    assert client.pushed == []


def test_grace_min_interval_dry_run_and_manual_actions() -> None:
    cfg = make_config()
    client = FakeKaggleClient()

    # Launch grace guard.
    st_grace = make_state(
        active_job="nb_protein",
        last_launched_utc="2026-12-25T11:57:00Z",  # 3m ago < 5m grace
    )
    rg = orchestrator.step(st_grace, cfg, client, now=T0)
    assert rg["launched"] is None
    assert rg["state_changed"] is False

    # Min launch interval guard.
    st_int = make_state(last_launched_utc="2026-12-25T11:50:00Z")  # 10m ago < 20m min interval
    ri = orchestrator.step(st_int, cfg, client, now=T0)
    assert ri["launched"] is None
    assert ri["state_changed"] is False
    assert "COOLDOWN" in ri["message"]

    # Dry-run never pushes.
    st_ok = make_state()
    rd = orchestrator.step(st_ok, cfg, client, now=T0, dry_run=True)
    assert rd["launched"] is None
    assert "DRY-RUN: would launch nb_protein" in rd["message"]
    assert client.pushed == []

    # Manual actions.
    paused, ch, _ = orchestrator.apply_manual_action(st_ok, "pause")
    assert ch and paused["paused"] is True
    paused["consecutive_errors"] = {"nb_protein": 1, "nb02": 1, "nb09": 1}
    resumed, ch, _ = orchestrator.apply_manual_action(paused, "resume")
    assert ch and resumed["paused"] is False
    assert resumed["consecutive_errors"] == {"nb_protein": 0, "nb02": 0, "nb09": 0}

    rp, ch, _ = orchestrator.apply_manual_action(copy.deepcopy(paused), "reset-protein")
    assert ch and rp["phase"] == "LOOP_PROTEIN" and rp["paused"] is False
    r2, ch, _ = orchestrator.apply_manual_action(copy.deepcopy(paused), "reset-nb02")
    assert ch and r2["phase"] == "RUN_NB02" and r2["nb02_completed"] is False
    r9, ch, _ = orchestrator.apply_manual_action(copy.deepcopy(paused), "reset-nb09")
    assert ch and r9["phase"] == "LOOP_NB09" and r9["nb09_done"] is False
