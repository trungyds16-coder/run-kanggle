from __future__ import annotations

import ast
import copy
import json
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
RCLONE_DATASET = "tlabtool/tlabtool-rclone-private-cfg"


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
                "min_launch_interval_hours": 11,
            },
            "nb02": {
                "slug": NB02_SLUG,
                "folder": "kernels/nb02",
                "done_log_regex": None,
                "max_runs": 2,
                "min_launch_interval_hours": 0,
            },
            "nb09": {
                "slug": NB09_SLUG,
                "folder": "kernels/nb09",
                "done_log_regex": r"\[PHA 2 XONG\]\s+status=DONE",
                "max_runs": 90,
                "min_launch_interval_hours": 20,
            },
        },
        "cooldown_minutes": 0,
        "min_launch_interval_minutes": 20,
        "launch_grace_minutes": 5,
        "max_consecutive_errors": 1,
    }


def make_state(**overrides) -> dict:
    base = {
        "phase": "DAILY_SEQUENCE",
        "nb_protein_done": False,
        "nb02_completed": False,
        "nb09_done": False,
        "active_job": None,
        "last_launched_job": None,
        "last_launched_utc": None,
        "last_launched_utc_by_job": {
            "nb_protein": None,
            "nb02": None,
            "nb09": None,
        },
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
def test_full_alternating_daily_sequence_and_nb09_once_per_day_cap(done_log: str) -> None:
    cfg = make_config()
    st = make_state()

    # T0: Launch nb_protein #1 (Track 1).
    c_soft = FakeKaggleClient(
        logs={
            PROT_SLUG: "[COMPLETE | soft_stop_11h_resume_next_session] Còn=1000",
            NB09_SLUG: "[PHA 2 XONG] status=SOFT_STOP | remaining=5000",
        }
    )
    r1 = orchestrator.step(st, cfg, c_soft, now=T0, repo_root=REPO_ROOT)
    assert r1["launched"] == "nb_protein"
    assert r1["state"]["runs_launched"]["nb_protein"] == 1
    assert c_soft.pushed[-1].endswith(str(Path("kernels/nb_protein")))

    # T0+12h: nb_protein #1 soft-stop -> Track 2 launches nb02 (NEVER nb09 before nb02!).
    r2 = orchestrator.step(r1["state"], cfg, c_soft, now=T0 + timedelta(hours=12), repo_root=REPO_ROOT)
    assert r2["launched"] == "nb02"
    assert r2["state"]["nb02_completed"] is False
    assert r2["state"]["runs_launched"]["nb02"] == 1
    assert r2["state"]["runs_launched"]["nb09"] == 0
    assert c_soft.pushed[-1].endswith(str(Path("kernels/nb02")))

    # T0+24h: nb02 COMPLETE -> Track 1 launches nb_protein #2.
    r3 = orchestrator.step(r2["state"], cfg, c_soft, now=T0 + timedelta(hours=24), repo_root=REPO_ROOT)
    assert r3["launched"] == "nb_protein"
    assert r3["state"]["nb02_completed"] is True
    assert r3["state"]["runs_launched"]["nb_protein"] == 2
    assert c_soft.pushed[-1].endswith(str(Path("kernels/nb_protein")))

    # T0+36h: nb_protein #2 soft-stop -> Track 2 launches nb09 #1 (strictly AFTER nb02!).
    r4 = orchestrator.step(r3["state"], cfg, c_soft, now=T0 + timedelta(hours=36), repo_root=REPO_ROOT)
    assert r4["launched"] == "nb09"
    assert r4["state"]["runs_launched"]["nb09"] == 1
    assert c_soft.pushed[-1].endswith(str(Path("kernels/nb09")))

    # T0+48h: nb09 #1 soft-stop -> Track 1 launches nb_protein #3.
    r5 = orchestrator.step(r4["state"], cfg, c_soft, now=T0 + timedelta(hours=48), repo_root=REPO_ROOT)
    assert r5["launched"] == "nb_protein"
    assert r5["state"]["runs_launched"]["nb_protein"] == 3
    assert c_soft.pushed[-1].endswith(str(Path("kernels/nb_protein")))

    # T0+60h: nb_protein #3 DONE -> nb_protein_done=True -> launches nb09 #2 (24h after nb09 #1 >= 20h).
    c_prot_done = FakeKaggleClient(
        logs={
            PROT_SLUG: done_log,
            NB09_SLUG: "[PHA 2 XONG] status=SOFT_STOP | remaining=4000",
        }
    )
    r6 = orchestrator.step(r5["state"], cfg, c_prot_done, now=T0 + timedelta(hours=60), repo_root=REPO_ROOT)
    assert r6["launched"] == "nb09"
    assert r6["state"]["nb_protein_done"] is True
    assert r6["state"]["runs_launched"]["nb09"] == 2
    assert c_prot_done.pushed[-1].endswith(str(Path("kernels/nb09")))

    # T0+72h: nb09 #2 soft-stop only 12h after launch (< 20h cap) -> DAILY_CAP hold (NEVER 2x/day!).
    c_cap = FakeKaggleClient(logs={NB09_SLUG: "[PHA 2 XONG] status=SOFT_STOP | remaining=3000"})
    r7 = orchestrator.step(r6["state"], cfg, c_cap, now=T0 + timedelta(hours=72), repo_root=REPO_ROOT)
    assert r7["exit_code"] == 0
    assert r7["launched"] is None
    assert r7["state"]["active_job"] is None
    assert r7["state"]["runs_launched"]["nb09"] == 2
    assert "DAILY_CAP: nb09" in r7["message"]
    assert c_cap.pushed == []

    # T0+84h: 24h after nb09 #2 launched (>= 20h) -> launches nb09 #3.
    r8 = orchestrator.step(r7["state"], cfg, c_cap, now=T0 + timedelta(hours=84), repo_root=REPO_ROOT)
    assert r8["launched"] == "nb09"
    assert r8["state"]["runs_launched"]["nb09"] == 3
    assert c_cap.pushed[-1].endswith(str(Path("kernels/nb09")))

    # T0+96h: nb09 #3 DONE -> ALL_DONE, zero push.
    c_all_done = FakeKaggleClient(logs={NB09_SLUG: "[PHA 2 XONG] status=DONE | staged=12000"})
    r9 = orchestrator.step(r8["state"], cfg, c_all_done, now=T0 + timedelta(hours=96), repo_root=REPO_ROOT)
    assert r9["state"]["phase"] == "ALL_DONE"
    assert r9["state"]["nb09_done"] is True
    assert r9["launched"] is None
    assert c_all_done.pushed == []


@pytest.mark.parametrize(
    "job_name,err_status",
    [
        ("nb_protein", "ERROR"),
        ("nb02", "CANCEL_ACKNOWLEDGED"),
        ("nb09", "ERROR"),
    ],
)
def test_immediate_pause_on_first_error_for_all_3_jobs(job_name: str, err_status: str) -> None:
    cfg = make_config()
    st = make_state(
        active_job=job_name,
        last_launched_job=job_name,
        last_launched_utc="2026-12-25T11:00:00Z",
    )
    statuses = {PROT_SLUG: "COMPLETE", NB02_SLUG: "COMPLETE", NB09_SLUG: "COMPLETE"}
    statuses[cfg["jobs"][job_name]["slug"]] = err_status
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

    st_prot = make_state(
        nb02_completed=True,
        nb09_done=True,
        runs_launched={"nb_protein": 30, "nb02": 1, "nb09": 10},
    )
    r1 = orchestrator.step(st_prot, cfg, client, now=T0)
    assert r1["launched"] is None
    assert r1["state"]["paused"] is True
    assert r1["state"]["pause_reason"] == "nb_protein_max_runs_reached"

    st_nb09 = make_state(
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
    assert ch and rp["phase"] == "DAILY_SEQUENCE" and rp["last_launched_job"] == "nb09" and rp["paused"] is False
    r2, ch, _ = orchestrator.apply_manual_action(copy.deepcopy(paused), "reset-nb02")
    assert ch and r2["phase"] == "DAILY_SEQUENCE" and r2["last_launched_job"] == "nb_protein" and r2["nb02_completed"] is False
    r9, ch, _ = orchestrator.apply_manual_action(copy.deepcopy(paused), "reset-nb09")
    assert ch and r9["phase"] == "DAILY_SEQUENCE" and r9["last_launched_job"] == "nb_protein" and r9["nb09_done"] is False


def test_legacy_state_backfills_last_launched_utc_by_job() -> None:
    cfg = make_config()
    st_legacy = {
        "phase": "LOOP_NB09",
        "nb_protein_done": True,
        "nb02_completed": True,
        "nb09_done": False,
        "active_job": "nb09",
        "last_launched_job": "nb09",
        "last_launched_utc": "2026-12-25T00:00:00Z",
        "last_finished_utc": None,
        "runs_launched": {"nb_protein": 5, "nb02": 1, "nb09": 1},
        "consecutive_errors": {"nb_protein": 0, "nb02": 0, "nb09": 0},
        "paused": False,
        "pause_reason": "",
        "last_action": "legacy",
    }
    c_soft = FakeKaggleClient(logs={NB09_SLUG: "[PHA 2 XONG] status=SOFT_STOP | remaining=100"})
    res = orchestrator.step(st_legacy, cfg, c_soft, now=T0)  # 12h after nb09 launch
    assert res["launched"] is None
    assert "DAILY_CAP: nb09" in res["message"]
    assert res["state"]["last_launched_utc_by_job"]["nb09"] == "2026-12-25T00:00:00Z"


def test_notebooks_metadata_and_nb09_scientific_guardrails() -> None:
    kernel_dirs = [
        REPO_ROOT / "kernels" / "nb_protein",
        REPO_ROOT / "kernels" / "nb02",
        REPO_ROOT / "kernels" / "nb09",
    ]
    for kdir in kernel_dirs:
        meta = json.loads((kdir / "kernel-metadata.json").read_text(encoding="utf-8"))
        assert RCLONE_DATASET in meta["dataset_sources"], f"Missing rclone dataset in {kdir.name}"
        assert meta["enable_internet"] is True, f"Internet disabled in {kdir.name}"

        nb_path = kdir / meta["code_file"]
        nb = json.loads(nb_path.read_text(encoding="utf-8"))
        code_src_parts: list[str] = []
        for idx, cell in enumerate(nb["cells"]):
            if cell["cell_type"] != "code":
                continue
            src = "".join(cell["source"]) if isinstance(cell["source"], list) else cell["source"]
            ast.parse(src, filename=f"{nb_path.name}#cell{idx}")
            code_src_parts.append(src)
        full_src = "\n".join(code_src_parts)
        assert "_read_rclone_conf_from_kaggle_input" in full_src, f"Missing input fallback in {nb_path.name}"
        assert "ConfigParser(interpolation=None)" in full_src, f"Missing interpolation=None in {nb_path.name}"

    # Verify NB02 hardening helpers are present.
    nb02_src = "\n".join(
        "".join(c["source"]) if isinstance(c["source"], list) else c["source"]
        for c in json.loads((REPO_ROOT / "kernels" / "nb02" / "notebook26dc1c1597.ipynb").read_text(encoding="utf-8"))["cells"]
        if c["cell_type"] == "code"
    )
    assert "def _rclone_base_cmd(" in nb02_src
    assert "def cleanup_temp_secrets(" in nb02_src
    assert '"--tpslimit", "16"' in nb02_src
    assert "os.chmod(RCLONE_CONF_PATH, 0o600)" in nb02_src
    assert "DEBIAN_FRONTEND" in nb02_src

    # Verify NB09 preserves pure EMBL-EBI blastn methodology (no megablast, no mapping, no tiling).
    nb09_src = "\n".join(
        "".join(c["source"]) if isinstance(c["source"], list) else c["source"]
        for c in json.loads((REPO_ROOT / "kernels" / "nb09" / "nb09-final-msa-deep-clean-pure.ipynb").read_text(encoding="utf-8"))["cells"]
        if c["cell_type"] == "code"
    )
    for expected in (
        'EBI_DATABASE = "em_std_vrt"',
        'EBI_PROGRAM = "blastn"',
        'EBI_TASK = "blastn"',
        'EBI_WORDSIZE = "11"',
        "DIVERSITY_ID_CAP = 0.98",
        "MAX_NEAR_QUERY_HITS = 25",
    ):
        assert expected in nb09_src, f"NB09 scientific guardrail missing: {expected}"
    assert 'EBI_TASK = "megablast"' not in nb09_src
    assert 'EBI_TASK = "dc-megablast"' not in nb09_src
