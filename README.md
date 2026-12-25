# run-kanggle — 2-Lane Kaggle Scheduler (`tlabtool`)

Low-frequency fire-and-exit GitHub Actions scheduler managing **3 CPU notebooks** in **2 independent lanes** on Kaggle account `tlabtool` (**2 ticks/day**: `30 */12 * * *` = 00:30 & 12:30 UTC / 07:30 & 19:30 UTC+7, ~15–22s per check then exits immediately).

## Managed Notebooks

All 3 kernels attach the **private** Kaggle dataset `tlabtool/tlabtool-rclone-private-cfg` (`rclone.conf` containing only `[gdrive_trung]`) as a `/kaggle/input` fallback for `RCLONE_CONF`, because `kaggle kernels push` does not attach `UserSecretsClient` secrets on API-pushed versions. Zero secrets live in this public repo.

| Lane | Job | Kaggle Slug | Cadence | Max Runs | Min Interval | Mutex Scope |
| --- | --- | --- | --- | --- | --- | --- |
| `protein` | `nb_protein` | `tlabtool/notebookb1de757e8c` (`NB_Protein_MSA_Bank_FULL_Human20k_VetCan_v4_2`) | Up to 2×/day (11h chunks until DONE) | `30` | `11h` | Self only |
| `mrna` | `nb02` | `tlabtool/notebook26dc1c1597` (`NB02 v7.9 MANE 20K`, **pure `blastn`**, >109k nt full-length) | **Strictly 1×/day** alternating with `nb09` | `30` | `20h` | `nb02` ↔ `nb09` |
| `mrna` | `nb09` | `tlabtool/nb09-final-msa-deep-clean-pure` (`NB09 v2.6`, **pure `blastn`**) | **Strictly 1×/day** alternating with `nb02` | `90` | `20h` | `nb02` ↔ `nb09` |

## 2 Independent Lanes (`30 */12 * * *`)

Because Protein MSA (ColabFold) and mRNA MSA (EMBL-EBI `em_std_vrt`) do not share rate limits:

```text
Lane 1 (protein):  nb_protein (11h chunks, 2x/day, self-mutex only)  ─────────▶ DONE
Lane 2 (mrna):     nb02 (1x/day, 10.5h) ◀──▶ nb09 (1x/day, 11h)  ────────────▶ DONE
                   ▲ strict 2-way mutex ONLY between nb02 & nb09 ▲
```

- `nb_protein` runs independently in parallel with either `nb02` or `nb09`.
- `nb02` (`NB02 v7.9 MANE 20K`) and `nb09` (`NB09 v2.6`) **never** overlap — they alternate strictly **12h + 12h = 24h/day** (**1×/day each**, enforced by `min_launch_interval_hours: 20`).
- Even after one of `nb02` or `nb09` completes, the remaining one stays capped at **1×/day** (the +12h tick hits `DAILY_CAP`).
- A failure or API error in one lane pauses **only that lane** — it never blocks the other lane.
- Once all 3 jobs finish, the scheduler transitions to `ALL_DONE` and stops.

## Scientific Methodology Guarantee (`NB02 v7.9` & `NB09 v2.6`)

Both mRNA notebooks are locked to pure full-length **EMBL-EBI** `em_std_vrt` search — **no mapping, no tiling, no cropping, no megablast**:
- `EBI_DATABASE = "em_std_vrt"`, `EBI_TASK = "blastn"`, `EBI_WORDSIZE = "11"`, `EBI_FILTER = "T"`
- Zero `megablast` references in executable code (guarded by automated `pytest` checks).
- `NB09 v2.6` evolutionary diversity filtering: `EBI_FETCH_ALIGNMENTS = "500"` → `MAX_MSA_SEQS = 150`, `DIVERSITY_ID_CAP = 0.98`, `MAX_NEAR_QUERY_HITS = 25`.

## Safety Guarantees

- **Strict 2-way `mrna` mutex (`nb02` ↔ `nb09`):** Lane 2 checks status of both `nb02` and `nb09`; if either is `RUNNING`, `QUEUED`, `NEW`, `CANCEL_REQUESTED`, or unknown, nothing in Lane 2 launches.
- **Self-mutex on `protein`:** Lane 1 never launches a second concurrent `nb_protein`.
- **Per-lane fail-closed & circuit breaker:** API errors or `max_consecutive_errors: 1` failures pause only the affected lane with zero retry spam.
- **Fire-and-exit (no spam):** Runs twice daily (~15–22s each) and exits immediately. Pushes to `main` (ignoring `state/queue_state.json`) run read-only `dry-run` only.
- **Launch-grace guard (5 min) & min interval (20 min):** Prevents stale `COMPLETE` races and rapid relaunches.
- **Daily caps (`nb02: 20h`, `nb09: 20h`):** Guarantees neither mRNA notebook ever runs twice in one day.

## Important Kaggle UI Reminder

Disable Kaggle's built-in **Schedule** toggle on **both**:
- `tlabtool/notebookb1de757e8c` (`nb_protein`)
- `tlabtool/nb09-final-msa-deep-clean-pure` (`nb09`)

so Kaggle never launches duplicate runs outside this scheduler.

## Manual Controls (`Actions -> Kaggle Sequential Scheduler -> Run workflow`)

- `tick`: run one live check now.
- `dry-run`: read-only status preview (zero pushes, zero state changes).
- `pause` / `resume`: manually pause or resume both lanes (resets error counters).
- `reset-protein` / `reset-nb02` / `reset-nb09`: reset a single job/lane (still respects mutex and min launch interval).

## Local Testing

```bash
pip install -r requirements.txt
pytest -v
python scripts/orchestrator.py --action dry-run
```
