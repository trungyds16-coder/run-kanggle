from __future__ import annotations

import ast
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import tpu_scaling_orchestrator as tpu  # noqa: E402


class FakeKaggleClient:
    def __init__(self, status: Any = "COMPLETE", logs: str = "", status_exc: Exception | None = None) -> None:
        self.status = status
        self.logs = logs
        self.status_exc = status_exc
        self.pushed: list[str] = []

    def get_status(self, slug: str) -> Any:
        if self.status_exc is not None:
            raise self.status_exc
        return self.status

    def get_logs(self, slug: str) -> str:
        return self.logs

    def push_kernel(self, folder: str) -> Any:
        self.pushed.append(folder)
        return {"ok": True}


def _cfg() -> dict[str, Any]:
    return json.loads((REPO_ROOT / "config" / "tpu_scaling_schedule.json").read_text(encoding="utf-8"))


def _state(**overrides: Any) -> dict[str, Any]:
    base = {
        "all_done": False,
        "active": False,
        "runs_launched": 0,
        "consecutive_errors": 0,
        "last_launched_utc": None,
        "last_finished_utc": None,
        "paused": False,
        "pause_reason": "",
        "last_action": "init",
    }
    base.update(overrides)
    return base


def test_off_peak_hold_vs_launch_window() -> None:
    cfg = _cfg()
    client = FakeKaggleClient(status="COMPLETE")

    # Outside window (14:15 UTC = 21:15 UTC+7) -> hold
    r_hold = tpu.step_tpu(
        _state(), cfg, client, now=datetime(2026, 12, 25, 14, 15, tzinfo=timezone.utc), repo_root=REPO_ROOT
    )
    assert r_hold["launched"] is False
    assert "OFF_PEAK_HOLD" in r_hold["message"]
    assert client.pushed == []

    # Inside window (04:15 UTC = 11:15 UTC+7) -> launch
    r_go = tpu.step_tpu(
        _state(), cfg, client, now=datetime(2026, 12, 26, 4, 15, tzinfo=timezone.utc), repo_root=REPO_ROOT
    )
    assert r_go["launched"] is True
    assert r_go["state"]["active"] is True
    assert r_go["state"]["runs_launched"] == 1
    assert len(client.pushed) == 1


def test_launch_now_bypasses_off_peak_but_respects_mutex_and_done() -> None:
    cfg = _cfg()
    peak_now = datetime(2026, 12, 25, 15, 0, tzinfo=timezone.utc)

    # Bypass off-peak window when idle
    c1 = FakeKaggleClient(status="COMPLETE")
    r1 = tpu.step_tpu(_state(), cfg, c1, now=peak_now, force_now=True, repo_root=REPO_ROOT)
    assert r1["launched"] is True
    assert len(c1.pushed) == 1

    # Still respects RUNNING / QUEUED mutex
    c2 = FakeKaggleClient(status="QUEUED")
    r2 = tpu.step_tpu(_state(), cfg, c2, now=peak_now, force_now=True, repo_root=REPO_ROOT)
    assert r2["launched"] is False
    assert "MUTEX HOLD" in r2["message"]

    # Still respects all_done & paused
    c3 = FakeKaggleClient(status="COMPLETE")
    r3 = tpu.step_tpu(_state(all_done=True), cfg, c3, now=peak_now, force_now=True, repo_root=REPO_ROOT)
    assert r3["launched"] is False
    r4 = tpu.step_tpu(_state(paused=True, pause_reason="manual"), cfg, c3, now=peak_now, force_now=True, repo_root=REPO_ROOT)
    assert r4["launched"] is False


def test_mutex_holds_running_and_queued() -> None:
    cfg = _cfg()
    off_peak = datetime(2026, 12, 26, 4, 15, tzinfo=timezone.utc)
    for st in ("RUNNING", "QUEUED"):
        c = FakeKaggleClient(status=f"KernelWorkerStatus.{st}")
        res = tpu.step_tpu(_state(active=True, runs_launched=1), cfg, c, now=off_peak, repo_root=REPO_ROOT)
        assert res["launched"] is False
        assert "MUTEX HOLD" in res["message"]
        assert c.pushed == []


def test_complete_respects_18h_cap_and_all_done_marker() -> None:
    cfg = _cfg()

    # Partial COMPLETE 2h later -> daily cap holds next launch
    st_partial = _state(active=True, runs_launched=1, last_launched_utc="2026-12-26T04:15:00Z")
    c_partial = FakeKaggleClient(
        status="COMPLETE",
        logs="[EVOMRNA_V4_SCALING_PARTIAL] status=RESUME_NEXT_SESSION completed=2/4",
    )
    r_partial = tpu.step_tpu(
        st_partial, cfg, c_partial, now=datetime(2026, 12, 26, 6, 15, tzinfo=timezone.utc), repo_root=REPO_ROOT
    )
    assert r_partial["launched"] is False
    assert r_partial["state"]["active"] is False
    assert r_partial["state"]["all_done"] is False
    assert "DAILY_CAP" in r_partial["message"]

    # After 24h -> launches run #2
    c_next = FakeKaggleClient(status="COMPLETE")
    r_next = tpu.step_tpu(
        r_partial["state"], cfg, c_next, now=datetime(2026, 12, 27, 4, 15, tzinfo=timezone.utc), repo_root=REPO_ROOT
    )
    assert r_next["launched"] is True
    assert r_next["state"]["runs_launched"] == 2

    # COMPLETE with DONE marker -> marks all_done=True and never launches again
    c_done = FakeKaggleClient(
        status="COMPLETE",
        logs="[EVOMRNA_V4_SCALING_ALL_DONE] status=DONE completed=4/4",
    )
    r_done = tpu.step_tpu(
        r_next["state"], cfg, c_done, now=datetime(2026, 12, 27, 8, 15, tzinfo=timezone.utc), repo_root=REPO_ROOT
    )
    assert r_done["launched"] is False
    assert r_done["state"]["all_done"] is True
    c_after = FakeKaggleClient(status="COMPLETE")
    r_after = tpu.step_tpu(
        r_done["state"], cfg, c_after, now=datetime(2026, 12, 28, 4, 15, tzinfo=timezone.utc), repo_root=REPO_ROOT
    )
    assert r_after["launched"] is False
    assert c_after.pushed == []


def test_queue_timeout_retries_in_same_offpeak_window_then_pauses() -> None:
    cfg = _cfg()
    # Error #1 at 06:15 UTC (2h after 04:15 launch) -> immediately retries run #2
    s0 = _state(active=True, runs_launched=1, last_launched_utc="2026-12-26T04:15:00Z")
    c1 = FakeKaggleClient(status="CANCEL_ACKNOWLEDGED")
    r1 = tpu.step_tpu(s0, cfg, c1, now=datetime(2026, 12, 26, 6, 15, tzinfo=timezone.utc), repo_root=REPO_ROOT)
    assert r1["launched"] is True
    assert r1["state"]["consecutive_errors"] == 1
    assert r1["state"]["runs_launched"] == 2

    # Error #2 at 08:15 UTC -> immediately retries run #3
    c2 = FakeKaggleClient(status="ERROR")
    r2 = tpu.step_tpu(r1["state"], cfg, c2, now=datetime(2026, 12, 26, 8, 15, tzinfo=timezone.utc), repo_root=REPO_ROOT)
    assert r2["launched"] is True
    assert r2["state"]["consecutive_errors"] == 2
    assert r2["state"]["runs_launched"] == 3

    # Error #3 -> circuit breaker pauses
    c3 = FakeKaggleClient(status="ERROR")
    r3 = tpu.step_tpu(r2["state"], cfg, c3, now=datetime(2026, 12, 27, 4, 15, tzinfo=timezone.utc), repo_root=REPO_ROOT)
    assert r3["launched"] is False
    assert r3["state"]["paused"] is True
    assert r3["state"]["consecutive_errors"] == 3


def test_404_bootstrap_before_first_launch_only() -> None:
    cfg = _cfg()
    off_peak = datetime(2026, 12, 26, 4, 15, tzinfo=timezone.utc)

    # First-ever launch tolerates 404
    c_new = FakeKaggleClient(status_exc=RuntimeError("404 Client Error: Not Found"))
    r_new = tpu.step_tpu(_state(), cfg, c_new, now=off_peak, repo_root=REPO_ROOT)
    assert r_new["launched"] is True
    assert r_new["exit_code"] == 0

    # After launch has occurred, 404 fails closed
    c_old = FakeKaggleClient(status_exc=RuntimeError("404 Client Error: Not Found"))
    r_old = tpu.step_tpu(_state(runs_launched=1), cfg, c_old, now=off_peak, repo_root=REPO_ROOT)
    assert r_old["launched"] is False
    assert r_old["exit_code"] == 2


def test_manual_actions() -> None:
    s1, changed, _ = tpu.apply_manual_action(_state(), "pause")
    assert changed is True and s1["paused"] is True
    s2, changed, _ = tpu.apply_manual_action(s1, "resume")
    assert changed is True and s2["paused"] is False and s2["consecutive_errors"] == 0
    s3, changed, _ = tpu.apply_manual_action(
        _state(all_done=True, active=True, runs_launched=4, consecutive_errors=2, paused=True), "reset"
    )
    assert changed is True
    assert s3["all_done"] is False and s3["active"] is False and s3["runs_launched"] == 0 and s3["paused"] is False


def test_tpu_kernel_metadata_and_notebook_ast() -> None:
    kdir = REPO_ROOT / "kernels" / "nb_evomrna_tpu_scaling"
    meta = json.loads((kdir / "kernel-metadata.json").read_text(encoding="utf-8"))
    assert meta["id"] == "tlabtool/evomrna-v4-tpu-scaling-law"
    assert meta["enable_tpu"] is True
    assert meta["enable_gpu"] is False
    assert meta["machine_shape"] == "TpuV5E8"
    assert "tlabtool/tlabtool-rclone-private-cfg" in meta["dataset_sources"]

    nb_path = kdir / meta["code_file"]
    nb = json.loads(nb_path.read_text(encoding="utf-8"))
    assert nb["nbformat"] == 4
    code_cells = [c for c in nb["cells"] if c["cell_type"] == "code"]
    assert len(code_cells) == 4

    joined_parts = []
    for idx, cell in enumerate(code_cells, start=1):
        assert cell.get("outputs") == []
        src = "".join(cell["source"]) if isinstance(cell["source"], list) else cell["source"]
        ast.parse(src, filename=f"nb_evomrna_cell_{idx}.py")
        joined_parts.append(src)

    joined = "\n".join(joined_parts)
    for cfg_name in (
        "02_configs/v4_0_scale_12M_boltzmann_jepa.yaml",
        "02_configs/v4_0_scale_28M_boltzmann_jepa.yaml",
        "02_configs/v4_0_scale_50M_boltzmann_jepa.yaml",
        "02_configs/v4_0_flagship_91M_boltzmann_jepa.yaml",
    ):
        assert cfg_name in joined
    assert 'startswith("v4_0_")' in joined
    assert "[EVOMRNA_V4_SCALING_ALL_DONE] status=DONE" in joined
    assert "--include\", \"v4_0_*/**" in joined
    assert "tlabtool-rclone-private-cfg" in joined
    # Ensure no raw secrets are embedded
    for forbidden in ("KGAT_", "GOCSPX-", "refresh_token", "client_secret", "1//0"):
        assert forbidden not in joined
