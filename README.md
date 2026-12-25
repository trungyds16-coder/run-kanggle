# run-kanggle — Strict Sequential Kaggle Scheduler (`tlabtool`)

Low-frequency fire-and-exit GitHub Actions scheduler that runs **3 CPU notebooks** strictly one at a time on Kaggle account `tlabtool` (**2 ticks/day**: `30 */12 * * *` = 00:30 & 12:30 UTC / 07:30 & 19:30 UTC+7, ~22s per check then exits immediately).

## Managed Notebooks

All 3 kernels attach the **private** Kaggle dataset `tlabtool/tlabtool-rclone-private-cfg` (`rclone.conf` containing only `[gdrive_trung]`) as a `/kaggle/input` fallback for `RCLONE_CONF`, because `kaggle kernels push` does not attach `UserSecretsClient` secrets on API-pushed versions. Zero secrets live in this public repo.

| Track | Job | Kaggle Slug | Cadence | Max Runs | Min Interval |
| --- | --- | --- | --- | --- | --- |
| Track 1 (12h slot) | `nb_protein` | `tlabtool/notebookb1de757e8c` (`NB_Protein_MSA_Bank_FULL_Human20k_VetCan_v4_2`) | 1x/day alternating (until DONE) | `30` | `11h` |
| Track 2 (12h slot, first) | `nb02` | `tlabtool/notebook26dc1c1597` (`NB02_Viral_v2_1`, hardened `rclone`/NCBI/MAFFT) | Single run | `2` | `0h` |
| Track 2 (12h slot, after `nb02`) | `nb09` | `tlabtool/nb09-final-msa-deep-clean-pure` (`NB09 v2.6`, pure EMBL-EBI `blastn`) | **Strictly 1x/day** (never 2x/day) | `90` | `20h` |

## Daily 12h + 12h Alternating Sequence (`30 */12 * * *`)

Two sequential 11–12h Kaggle runs fill a 24h day with **zero overlap** and **zero single-email API rate-limit conflict**:

```text
Cycle A (12h): Track 1 -> nb_protein (11h chunk)
Cycle B (12h): Track 2 -> nb02 (once until COMPLETE) -> then nb09 (11h chunk, strictly 1x/day)
```

- **While both tracks remain:** `nb_protein` -> `nb02` -> `nb_protein` -> `nb09` -> `nb_protein` -> `nb09` ...
- **After `nb_protein` finishes:** `nb09` is still capped at **`min_launch_interval_hours: 20`**, so the +12h tick returns `DAILY_CAP` hold and `nb09` runs **strictly 1x/day** (never 2x/day).
- **Once `nb_protein`, `nb02`, and `nb09` are all complete:** transitions to `ALL_DONE` and stops.

## Scientific Methodology Guarantee (`NB09 v2.6`)

`kernels/nb09/nb09-final-msa-deep-clean-pure.ipynb` is locked to pure full-length **EMBL-EBI** `em_std_vrt` search — **no mapping, no tiling, no megablast**:
- `EBI_DATABASE = "em_std_vrt"`, `EBI_PROGRAM = "blastn"`, `EBI_TASK = "blastn"`, `EBI_WORDSIZE = "11"`
- Evolutionary diversity filtering: `EBI_FETCH_ALIGNMENTS = "500"` -> `MAX_MSA_SEQS = 150`, `DIVERSITY_ID_CAP = 0.98`, `MAX_NEAR_QUERY_HITS = 25`

## Safety Guarantees

- **Hard 3-way mutual-exclusion lock:** Every tick queries status of **all 3** managed notebooks (`nb_protein`, `nb02`, `nb09`) first. If ANY is `RUNNING`, `QUEUED`, `NEW`, `CANCEL_REQUESTED`, or unknown, nothing is launched.
- **Scoped lock:** Does not block unrelated GPU/TPU notebooks (e.g. `novartis-breastcancer`).
- **Fire-and-exit (no spam):** Runs twice daily (~22s each) and exits immediately. Pushes to `main` (ignoring `state/queue_state.json`) run read-only `dry-run` only.
- **Fail-closed on API errors:** Exits non-zero without launching if any status lookup fails.
- **Launch-grace guard (5 min) & min interval (20 min):** Prevents stale `COMPLETE` races and rapid relaunches.
- **Per-job daily cap (`nb09: 20h`):** Prevents `nb09` from ever running twice in one day even after `nb_protein` completes.
- **Immediate pause on first error:** `max_consecutive_errors: 1` pauses cleanly (exit `0`) on the first `ERROR`/`CANCEL_ACKNOWLEDGED` — zero retry spam.

## Important Kaggle UI Reminder

Disable Kaggle's built-in **Schedule** toggle on **both**:
- `tlabtool/notebookb1de757e8c` (`nb_protein`)
- `tlabtool/nb09-final-msa-deep-clean-pure` (`nb09`)

so Kaggle never launches duplicate runs outside this scheduler.

## Manual Controls (`Actions -> Kaggle Sequential Scheduler -> Run workflow`)

- `tick`: run one live check now.
- `dry-run`: read-only status preview (zero pushes, zero state changes).
- `pause` / `resume`: manually pause or resume (resets error counters).
- `reset-protein` / `reset-nb02` / `reset-nb09`: jump to a specific job next (still respects 3-way mutex and min launch interval).

## Local Testing

```bash
pip install -r requirements.txt
pytest -v
python scripts/orchestrator.py --action dry-run
```
