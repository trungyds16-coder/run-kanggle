# run-kanggle — 2-Lane Kaggle Scheduler (`tlabtool`)

Low-frequency fire-and-exit GitHub Actions scheduler managing **3 CPU notebooks** in **2 independent lanes** on Kaggle account `tlabtool` (**2 ticks/day**: `23 */12 * * *` = 00:23 & 12:23 UTC / 07:23 & 19:23 UTC+7, ~15–22s per check then exits immediately).

## Full 100% Coverage of EvoMRNA Human MANE 20K (`19,606` mRNAs)

All 3 kernels attach the **private** Kaggle dataset `tlabtool/tlabtool-rclone-private-cfg` (`rclone.conf` containing only `[gdrive_trung]`) as a `/kaggle/input` fallback for `RCLONE_CONF`, because `kaggle kernels push` does not attach `UserSecretsClient` secrets on API-pushed versions. Zero secrets live in this public repo.

| Lane | Job | Kaggle Slug | Target Subset | Cadence | Max Runs | Min Interval | Mutex Scope |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `protein` | `nb_protein` | `tlabtool/notebookb1de757e8c` (`v4.2`) | Human Swiss-Prot 20K (`50–3,000 aa`) | Up to 2×/day (11h) | `30` | `11h` | Self only |
| `mrna` | `nb02` | `tlabtool/notebook26dc1c1597` (**`NB02 v8.0 StrictGold`**) | **`6,551` mRNAs `> 4,000 nt`** (`4,001–109,224 nt`: `1,706` `MISSING` + `3,574` `FALSE_DEEP_MEGABLAST` + `1,271` `SHALLOW`) | **Strictly 1×/day** alternating with `nb09` | `90` | `20h` | `nb02` ↔ `nb09` |
| `mrna` | `nb09` | `tlabtool/nb09-final-msa-deep-clean-pure` (**`NB09 v2.6 StrictGold`**) | **`12,935` mRNAs `<= 4,000 nt`** (`39–4,000 nt`: `8,308` `FALSE_DEEP_MEGABLAST` + `4,627` `SHALLOW`) | **Strictly 1×/day** alternating with `nb02` | `90` | `20h` | `nb02` ↔ `nb09` |

`12,935` (`NB09 v2.6`) + `6,551` (`NB02 v8.0`) + `120` (already `CLEAN_DEEP`) = **`19,606 / 19,606` (100.0%)**, all writing cleanly to `02b_msa_nb09_pure_blastn_staging/`.

## 2 Independent Lanes (`23 */12 * * *`)

```text
Lane 1 (protein):  nb_protein (11h chunks, 2x/day, self-mutex only)  ─────────▶ DONE
Lane 2 (mrna):     nb02 v8.0 (1x/day, >4k nt) ◀──▶ nb09 v2.6 (1x/day, <=4k)  ─▶ DONE
                   ▲ strict 2-way mutex ONLY between nb02 & nb09 ▲
```

- `nb_protein` runs independently in parallel with either `nb02` or `nb09`.
- `nb02` and `nb09` **never** overlap — they alternate strictly **12h + 12h = 24h/day** (**1×/day each**, enforced by `min_launch_interval_hours: 20`).
- Even after one finishes, the remaining one stays capped at **1×/day** (`DAILY_CAP` holds the +12h tick).
- A failure or API error in one lane pauses **only that lane**.

## Unified Q1 Scientific Standard (`NB02 v8.0` & `NB09 v2.6`)

Both mRNA notebooks share the **exact same audited Q1 engine** — **zero mapping, zero tiling, zero cropping, zero megablast**:
- `EBI_DATABASE = "em_std_vrt"`, `EBI_PROGRAM = "blastn"`, `EBI_TASK = "blastn"`, `EBI_WORDSIZE = "11"`, `EBI_FILTER = "T"`
- Evolutionary diversity: `EBI_FETCH_ALIGNMENTS = "500"` → `MAX_MSA_SEQS = 150`, `DIVERSITY_ID_CAP = 0.98`, `MAX_NEAR_QUERY_HITS = 25`
- Strict alignment & purity: `select_and_merge_colinear_hsps_dp`, `MIN_HIT_Q_COV = 0.25`, `MAX_HIT_AMBIG_FRAC = 0.05`, `is_contaminated_header` (Holdout/Synthetic/Vector/Antisense), and fail-closed `load_frozen_splits()` (`frozen_splits.json`)
- Extreme-length honesty: any transcript rejected by EBI's server (`HTTP 400`/`413`, e.g., `109,224 nt` `TTN`) is logged cleanly to `04_logs_summary/nb02_v8_0_gt4000nt_ebi_hard_rejects.csv` for local `blastn` rather than tiled or cropped.

## Important Kaggle UI Reminder

Disable Kaggle's built-in **Schedule** toggle on **both**:
- `tlabtool/notebookb1de757e8c` (`nb_protein`)
- `tlabtool/nb09-final-msa-deep-clean-pure` (`nb09`)

## Manual Controls (`Actions -> Kaggle Sequential Scheduler -> Run workflow`)

- `tick`, `dry-run`, `pause`, `resume`, `reset-protein`, `reset-nb02`, `reset-nb09`.

## Local Testing

```bash
pip install -r requirements.txt
pytest -v
python scripts/orchestrator.py --action dry-run
```

## Off-Peak Kaggle TPU Scaling Scheduler (EvoMRNA v4.0.0)

Completely isolated workflow (`.github/workflows/kaggle_tpu_scaling_scheduler.yml`) targeting Kaggle's global TPU off-peak trough (**`03:00–09:59 UTC` = `10:00–16:59 UTC+7`**, **2 probes/day** at **`03:23` & `08:23 UTC`** = **`10:23` & `15:23 UTC+7`**, cron `23 3,8 * * *`).

- **Kernel**: `tlabtool/evomrna-v4-tpu-scaling-law` (`TpuV5E8`, private dataset `tlabtool/tlabtool-rclone-private-cfg` attached)
- **Scaling Ladder**: `12M → 28M → 50M → 91M` (`02_configs/v4_0_*_boltzmann_jepa.yaml`), isolated output in `05_runs/v4_0_*`
- **Summary & Curve**: `05_runs/v4_0_scaling_law_summary/` (`scaling_law_table.csv`, `scaling_law_fit.json`, `evomrna_v4_0_scaling_law_curve.png` at 300 DPI)
- **Long-Horizon Scarce-TPU Resilience**: `max_runs: 60` (30+ days of patient hunting), `max_completed_sessions: 10`, `min_launch_interval_hours: 18` after a successful `COMPLETE` session. Queue drops (`CANCEL_ACKNOWLEDGED`) increment `queue_cancels` without tripping the error circuit breaker (`max_consecutive_errors: 3` applies only to genuine `ERROR` crashes), and `MUTEX HOLD` never cancels/resubmits an active `QUEUED` or `RUNNING` slot.
- **CPU Prebuild Kernel**: `tlabtool/evomrna-v4-cpu-prebuild-tar` (`kernels/nb_evomrna_prebuild_tar/`) audits all `.a3m.gz` files, overlays verified `>=4`-seq pure-`blastn` files from `02b_msa_nb09_pure_blastn_staging`, rebuilds & verifies `msa_banks_bundle.tar` (incl. `05`/`06`/`07` supp banks) + fresh v4.0.0 `06_cache/delta_records.pkl` on Drive so TPU sessions boot in ~30s.
- **Manual Controls (`Actions -> Kaggle Off-Peak TPU Scaling Scheduler -> Run workflow`)**: `tick`, `dry-run`, `launch-now`, `pause`, `resume`, `reset`.
