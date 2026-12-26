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
                "done_log_regex": r"\[NB02 v8\.0 XONG\]\s+status=DONE",
                "max_runs": 90,
                "min_launch_interval_hours": 20,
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
        "phase": "PARALLEL_LANES",
        "nb_protein_done": False,
        "nb02_completed": False,
        "nb09_done": False,
        "active_jobs": {"protein": None, "mrna": None},
        "lane_last_launched_job": {"protein": None, "mrna": None},
        "lane_last_launched_utc": {"protein": None, "mrna": None},
        "lane_last_finished_utc": {"protein": None, "mrna": None},
        "last_launched_utc_by_job": {
            "nb_protein": None,
            "nb02": None,
            "nb09": None,
        },
        "runs_launched": {"nb_protein": 0, "nb02": 0, "nb09": 0},
        "consecutive_errors": {"nb_protein": 0, "nb02": 0, "nb09": 0},
        "paused": False,
        "pause_reason": "",
        "lane_paused": {"protein": False, "mrna": False},
        "lane_pause_reason": {"protein": "", "mrna": ""},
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


def test_lanes_run_independently_protein_running_allows_nb02_launch() -> None:
    cfg = make_config()
    st = make_state(
        active_jobs={"protein": "nb_protein", "mrna": None},
        lane_last_launched_job={"protein": "nb_protein", "mrna": None},
        lane_last_launched_utc={"protein": "2026-12-25T11:00:00Z", "mrna": None},
        last_launched_utc_by_job={"nb_protein": "2026-12-25T11:00:00Z", "nb02": None, "nb09": None},
        runs_launched={"nb_protein": 1, "nb02": 0, "nb09": 0},
    )
    client = FakeKaggleClient(
        {
            PROT_SLUG: "KernelWorkerStatus.RUNNING",
            NB02_SLUG: "KernelWorkerStatus.ERROR",
            NB09_SLUG: "KernelWorkerStatus.CANCEL_ACKNOWLEDGED",
        }
    )

    res = orchestrator.step(st, cfg, client, now=T0, repo_root=REPO_ROOT)
    assert res["exit_code"] == 0
    assert res["launched"] == ["nb02"]
    assert res["state"]["active_jobs"] == {"protein": "nb_protein", "mrna": "nb02"}
    assert res["state"]["lane_last_launched_job"]["mrna"] == "nb02"
    assert "protein] MUTEX HOLD" in res["message"]
    assert len(client.pushed) == 1
    assert client.pushed[0].endswith(str(Path("kernels/nb02")))


@pytest.mark.parametrize("busy_slug", [NB02_SLUG, NB09_SLUG])
@pytest.mark.parametrize("active_status", ["RUNNING", "QUEUED", "NEW", "CANCEL_REQUESTED", "UNKNOWN"])
def test_mrna_2way_mutex_holds_but_protein_still_runs(busy_slug: str, active_status: str) -> None:
    cfg = make_config()
    st = make_state()
    statuses = {PROT_SLUG: "COMPLETE", NB02_SLUG: "COMPLETE", NB09_SLUG: "COMPLETE"}
    statuses[busy_slug] = f"KernelWorkerStatus.{active_status}"
    client = FakeKaggleClient(statuses)

    res = orchestrator.step(st, cfg, client, now=T0, repo_root=REPO_ROOT)
    assert res["exit_code"] == 0
    assert res["launched"] == ["nb_protein"]
    assert res["state"]["active_jobs"]["mrna"] is None
    assert "mrna] MUTEX HOLD" in res["message"]
    assert len(client.pushed) == 1
    assert client.pushed[0].endswith(str(Path("kernels/nb_protein")))


def test_both_lanes_launch_on_same_tick_when_idle() -> None:
    cfg = make_config()
    st = make_state()
    client = FakeKaggleClient()

    res = orchestrator.step(st, cfg, client, now=T0, repo_root=REPO_ROOT)
    assert res["exit_code"] == 0
    assert res["launched"] == ["nb_protein", "nb02"]
    assert res["state"]["active_jobs"] == {"protein": "nb_protein", "mrna": "nb02"}
    assert len(client.pushed) == 2


@pytest.mark.parametrize(
    "done_log",
    [
        "[DONE] Toàn bộ kho FULL Human Swiss-Prot (50-3000 aa) đã có MSA trên Drive!",
        "[COMPLETE | completed] Mới=42 | Uploaded=42 | Còn=0",
    ],
)
def test_full_2lane_lifecycle_with_nb02_nb09_strict_daily_alternation(done_log: str) -> None:
    cfg = make_config()
    st = make_state()
    c_soft = FakeKaggleClient(
        logs={
            PROT_SLUG: "[COMPLETE | soft_stop_11h_resume_next_session] Còn=1000",
            NB02_SLUG: "[NB02 v8.0 XONG] status=SOFT_STOP | staged=40 | remaining=6511",
            NB09_SLUG: "[PHA 2 XONG] status=SOFT_STOP | remaining=5000",
        }
    )

    # T0: Launch nb_protein #1 AND nb02 #1.
    r1 = orchestrator.step(st, cfg, c_soft, now=T0, repo_root=REPO_ROOT)
    assert r1["launched"] == ["nb_protein", "nb02"]

    # T0+12h: nb_protein #1 soft-stop -> #2; nb02 #1 soft-stop -> alternates to nb09 #1!
    r2 = orchestrator.step(r1["state"], cfg, c_soft, now=T0 + timedelta(hours=12), repo_root=REPO_ROOT)
    assert r2["launched"] == ["nb_protein", "nb09"]
    assert r2["state"]["nb02_completed"] is False
    assert r2["state"]["runs_launched"] == {"nb_protein": 2, "nb02": 1, "nb09": 1}

    # T0+24h: nb_protein #2 soft-stop -> #3; nb09 #1 soft-stop -> alternates back to nb02 #2 (24h >= 20h)!
    r3 = orchestrator.step(r2["state"], cfg, c_soft, now=T0 + timedelta(hours=24), repo_root=REPO_ROOT)
    assert r3["launched"] == ["nb_protein", "nb02"]
    assert r3["state"]["runs_launched"] == {"nb_protein": 3, "nb02": 2, "nb09": 1}

    # T0+36h: nb_protein #3 DONE; nb02 #2 COMPLETED -> nb02_completed=True -> launches nb09 #2 (24h >= 20h)!
    c_mid_done = FakeKaggleClient(
        logs={
            PROT_SLUG: done_log,
            NB02_SLUG: "[NB02 v8.0 XONG] status=DONE | staged=100 | remaining=0",
            NB09_SLUG: "[PHA 2 XONG] status=SOFT_STOP | remaining=4000",
        }
    )
    r4 = orchestrator.step(r3["state"], cfg, c_mid_done, now=T0 + timedelta(hours=36), repo_root=REPO_ROOT)
    assert r4["launched"] == ["nb09"]
    assert r4["state"]["nb_protein_done"] is True
    assert r4["state"]["nb02_completed"] is True
    assert r4["state"]["runs_launched"]["nb09"] == 2

    # T0+48h: nb09 #2 soft-stop only 12h after launch (< 20h) -> DAILY_CAP hold (NEVER 2x/day!).
    r5 = orchestrator.step(r4["state"], cfg, c_soft, now=T0 + timedelta(hours=48), repo_root=REPO_ROOT)
    assert r5["launched"] == []
    assert r5["state"]["active_jobs"]["mrna"] is None
    assert r5["state"]["runs_launched"]["nb09"] == 2
    assert "DAILY_CAP: nb09" in r5["message"]

    # T0+60h: 24h after nb09 #2 (>= 20h) -> launches nb09 #3!
    r6 = orchestrator.step(r5["state"], cfg, c_soft, now=T0 + timedelta(hours=60), repo_root=REPO_ROOT)
    assert r6["launched"] == ["nb09"]
    assert r6["state"]["runs_launched"]["nb09"] == 3

    # T0+72h: nb09 #3 DONE -> ALL_DONE!
    c_nb09_done = FakeKaggleClient(logs={NB09_SLUG: "[PHA 2 XONG] status=DONE | staged=12000"})
    r7 = orchestrator.step(r6["state"], cfg, c_nb09_done, now=T0 + timedelta(hours=72), repo_root=REPO_ROOT)
    assert r7["state"]["phase"] == "ALL_DONE"
    assert r7["state"]["nb09_done"] is True
    assert r7["launched"] == []


def test_per_lane_fail_closed_and_circuit_breaker_isolation() -> None:
    cfg = make_config()

    # API error on nb09 fails closed ONLY for mrna lane; protein lane still runs.
    st_clean = make_state()
    c_api_err = FakeKaggleClient(status_errors={NB09_SLUG: RuntimeError("503 Unavailable")})
    r_api = orchestrator.step(st_clean, cfg, c_api_err, now=T0, repo_root=REPO_ROOT)
    assert r_api["exit_code"] == 2
    assert r_api["launched"] == ["nb_protein"]
    assert "mrna] FAIL-CLOSED" in r_api["message"]

    # Runtime error on nb_protein pauses ONLY protein lane; mrna lane still launches nb02.
    st_prot_err = make_state(
        active_jobs={"protein": "nb_protein", "mrna": None},
        lane_last_launched_utc={"protein": "2026-12-25T11:00:00Z", "mrna": None},
    )
    c_prot_err = FakeKaggleClient({PROT_SLUG: "ERROR", NB02_SLUG: "COMPLETE", NB09_SLUG: "COMPLETE"})
    r_pe = orchestrator.step(st_prot_err, cfg, c_prot_err, now=T0, repo_root=REPO_ROOT)
    assert r_pe["exit_code"] == 0
    assert r_pe["state"]["lane_paused"] == {"protein": True, "mrna": False}
    assert r_pe["state"]["lane_pause_reason"]["protein"] == "nb_protein_error_x1"
    assert r_pe["launched"] == ["nb02"]

    # Runtime error on nb02 pauses ONLY mrna lane; protein lane still launches nb_protein.
    st_mrna_err = make_state(
        active_jobs={"protein": None, "mrna": "nb02"},
        lane_last_launched_utc={"protein": None, "mrna": "2026-12-25T11:00:00Z"},
    )
    c_mrna_err = FakeKaggleClient({PROT_SLUG: "COMPLETE", NB02_SLUG: "CANCEL_ACKNOWLEDGED", NB09_SLUG: "COMPLETE"})
    r_me = orchestrator.step(st_mrna_err, cfg, c_mrna_err, now=T0, repo_root=REPO_ROOT)
    assert r_me["exit_code"] == 0
    assert r_me["state"]["lane_paused"] == {"protein": False, "mrna": True}
    assert r_me["state"]["lane_pause_reason"]["mrna"] == "nb02_cancel_acknowledged_x1"
    assert r_me["launched"] == ["nb_protein"]


def test_max_runs_caps_grace_cooldown_dry_run_and_manual_actions() -> None:
    cfg = make_config()
    client = FakeKaggleClient()

    # Max runs cap pauses only that lane.
    st_cap = make_state(
        runs_launched={"nb_protein": 30, "nb02": 1, "nb09": 90},
        nb02_completed=True,
    )
    rc = orchestrator.step(st_cap, cfg, client, now=T0)
    assert rc["launched"] == []
    assert rc["state"]["lane_paused"] == {"protein": True, "mrna": True}
    assert rc["state"]["lane_pause_reason"]["protein"] == "nb_protein_max_runs_reached"
    assert rc["state"]["lane_pause_reason"]["mrna"] == "nb09_max_runs_reached"

    # Launch grace guard per lane.
    st_grace = make_state(
        active_jobs={"protein": "nb_protein", "mrna": None},
        lane_last_launched_utc={"protein": "2026-12-25T11:57:00Z", "mrna": None},
    )
    rg = orchestrator.step(st_grace, cfg, client, now=T0, repo_root=REPO_ROOT)
    assert rg["launched"] == ["nb02"]
    assert "protein] GRACE HOLD" in rg["message"]

    # Min launch interval per lane.
    st_int = make_state(lane_last_launched_utc={"protein": "2026-12-25T11:50:00Z", "mrna": None})
    ri = orchestrator.step(st_int, cfg, client, now=T0, repo_root=REPO_ROOT)
    assert ri["launched"] == ["nb02"]
    assert "protein] COOLDOWN" in ri["message"]

    # Dry-run never pushes.
    client_dr = FakeKaggleClient()
    st_ok = make_state()
    rd = orchestrator.step(st_ok, cfg, client_dr, now=T0, dry_run=True)
    assert rd["launched"] == []
    assert "DRY-RUN: would launch nb_protein" in rd["message"]
    assert "DRY-RUN: would launch nb02" in rd["message"]
    assert client_dr.pushed == []

    # Manual actions.
    paused, ch, _ = orchestrator.apply_manual_action(st_ok, "pause")
    assert ch and paused["paused"] is True
    paused["lane_paused"] = {"protein": True, "mrna": True}
    paused["consecutive_errors"] = {"nb_protein": 1, "nb02": 1, "nb09": 1}
    resumed, ch, _ = orchestrator.apply_manual_action(paused, "resume")
    assert ch and resumed["paused"] is False
    assert resumed["lane_paused"] == {"protein": False, "mrna": False}
    assert resumed["consecutive_errors"] == {"nb_protein": 0, "nb02": 0, "nb09": 0}

    rp, ch, _ = orchestrator.apply_manual_action(copy.deepcopy(paused), "reset-protein")
    assert ch and rp["lane_paused"]["protein"] is False and rp["active_jobs"]["protein"] is None
    r2, ch, _ = orchestrator.apply_manual_action(copy.deepcopy(paused), "reset-nb02")
    assert ch and r2["lane_paused"]["mrna"] is False and r2["nb02_completed"] is False and r2["lane_last_launched_job"]["mrna"] == "nb09"
    r9, ch, _ = orchestrator.apply_manual_action(copy.deepcopy(paused), "reset-nb09")
    assert ch and r9["lane_paused"]["mrna"] is False and r9["nb09_done"] is False and r9["lane_last_launched_job"]["mrna"] == "nb02"


def test_legacy_state_backfills_into_2_lanes() -> None:
    cfg = make_config()
    st_legacy = {
        "phase": "DAILY_SEQUENCE",
        "nb_protein_done": False,
        "nb02_completed": False,
        "nb09_done": False,
        "active_job": "nb_protein",
        "last_launched_job": "nb_protein",
        "last_launched_utc": "2026-12-25T11:00:00Z",
        "last_finished_utc": None,
        "runs_launched": {"nb_protein": 1, "nb02": 0, "nb09": 0},
        "consecutive_errors": {"nb_protein": 0, "nb02": 0, "nb09": 0},
        "paused": False,
        "pause_reason": "",
        "last_action": "legacy",
    }
    client = FakeKaggleClient({PROT_SLUG: "RUNNING", NB02_SLUG: "ERROR", NB09_SLUG: "CANCEL_ACKNOWLEDGED"})
    res = orchestrator.step(st_legacy, cfg, client, now=T0, repo_root=REPO_ROOT)
    assert res["launched"] == ["nb02"]
    assert res["state"]["active_jobs"] == {"protein": "nb_protein", "mrna": "nb02"}


def test_notebooks_metadata_and_pure_blastn_scientific_guardrails() -> None:
    kernel_dirs = [
        REPO_ROOT / "kernels" / "nb_protein",
        REPO_ROOT / "kernels" / "nb02",
        REPO_ROOT / "kernels" / "nb09",
        REPO_ROOT / "kernels" / "nb10",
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

    # Verify BOTH NB02 v8.0 and NB09 v2.6 share the FULL Q1 EvoMRNA standard with NO megablast calls.
    q1_markers = (
        'EBI_DATABASE = "em_std_vrt"',
        'EBI_PROGRAM = "blastn"',
        'EBI_TASK = "blastn"',
        'EBI_WORDSIZE = "11"',
        'EBI_FETCH_ALIGNMENTS = "500"',
        "MAX_MSA_SEQS = 150",
        "DIVERSITY_ID_CAP = 0.98",
        "MAX_NEAR_QUERY_HITS = 25",
        "MIN_HIT_Q_COV = 0.25",
        "MIN_STAGE_VALID_DEPTH = 4",
        "MAX_HIT_AMBIG_FRAC = 0.05",
        '"NEW_ZERO_HOMOLOGS"',
        "def load_frozen_splits(",
        "def select_diverse_hits(",
        "def select_and_merge_colinear_hsps_dp(",
        "def is_contaminated_header(",
    )
    for rel_nb in (
        Path("kernels/nb02/notebook26dc1c1597.ipynb"),
        Path("kernels/nb09/nb09-final-msa-deep-clean-pure.ipynb"),
    ):
        nb_src = "\n".join(
            "".join(c["source"]) if isinstance(c["source"], list) else c["source"]
            for c in json.loads((REPO_ROOT / rel_nb).read_text(encoding="utf-8"))["cells"]
            if c["cell_type"] == "code"
        )
        for expected in q1_markers:
            assert expected in nb_src, f"{rel_nb} missing Q1 guardrail: {expected}"
        for forbidden in (
            'EBI_TASK = "megablast"',
            'EBI_TASK = "dc-megablast"',
            '"megablast"',
            "'megablast'",
        ):
            assert forbidden not in nb_src.lower(), f"{rel_nb} must not invoke megablast ({forbidden})!"

    # Verify NB02 v8.0 targets the >4,000 nt partition into unified staging + hard-reject log + long timeout cap.
    nb02_src = "\n".join(
        "".join(c["source"]) if isinstance(c["source"], list) else c["source"]
        for c in json.loads((REPO_ROOT / "kernels/nb02/notebook26dc1c1597.ipynb").read_text(encoding="utf-8"))["cells"]
        if c["cell_type"] == "code"
    )
    for gt4k_marker in (
        "nb09_skipped_gt4000nt.csv",
        "MIN_API_LEN_NT = 4001",
        "02b_msa_nb09_pure_blastn_staging",
        "nb02_v8_0_gt4000nt_ebi_hard_rejects.csv",
        "JOB_TIMEOUT_LONG_SEC = 2700",
        "MAX_TIMEOUT_RETRIES_LONG = 1",
    ):
        assert gt4k_marker in nb02_src, f"NB02 v8.0 missing marker: {gt4k_marker}"

    # Verify both NB02 and NB09 guard against silent EBI ConnectionResetError submit loops.
    for rel_nb in (
        "kernels/nb02/notebook26dc1c1597.ipynb",
        "kernels/nb09/nb09-final-msa-deep-clean-pure.ipynb",
    ):
        src_nb = "\n".join(
            "".join(c["source"]) if isinstance(c["source"], list) else c["source"]
            for c in json.loads((REPO_ROOT / rel_nb).read_text(encoding="utf-8"))["cells"]
            if c["cell_type"] == "code"
        )
        for guard_tok in (
            "submit_attempts_now",
            "consec_submit_conn_err",
            "[EBI IP-BLOCK SOFT-STOP]",
        ):
            assert guard_tok in src_nb, f"{rel_nb} missing EBI submit guard: {guard_tok}"
