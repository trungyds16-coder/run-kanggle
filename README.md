# run-kanggle — Strict Sequential Kaggle Scheduler (`tlabtool`)

Low-frequency fire-and-exit GitHub Actions scheduler that runs **3 CPU notebooks** strictly one at a time on Kaggle account `tlabtool` (**2 runs/day**: `0 */12 * * *` = 00:00 & 12:00 UTC / 07:00 & 19:00 UTC+7, ~22s per check then exits immediately).

## Managed Notebooks

All 3 kernels attach the **private** Kaggle dataset `tlabtool/tlabtool-rclone-private-cfg` (`rclone.conf` containing only `[gdrive_trung]`) as a `/kaggle/input` fallback for `RCLONE_CONF`, because `kaggle kernels push` does not attach `UserSecretsClient` secrets on API-pushed versions. Zero secrets live in this public repo.

| Order | Job | Kaggle Slug | Typical Duration | Max Runs |
| --- | --- | --- | --- | --- |
| 1 | `nb_protein` | `tlabtool/notebookb1de757e8c` (`NB_Protein_MSA_Bank_FULL_Human20k_VetCan_v4_2`) | ~1 week (11h chunks, 2x/day) | `30` |
| 2 | `nb02` | `tlabtool/notebook26dc1c1597` (`NB02_Viral_v2_1`) | Single run | `2` |
| 3 | `nb09` | `tlabtool/nb09-final-msa-deep-clean-pure` (`NB09 v2.6`) | ~1+ month (11h chunks, 2x/day) | `90` |

## Execution Sequence (`0 */12 * * *`)

```text
LOOP_PROTEIN (11h chunks, 2x/day)
        │  when log matches "[DONE] Toàn bộ kho FULL Human Swiss-Prot" or "[COMPLETE | completed]"
        ▼
RUN_NB02 (runs NB02 once -> COMPLETE)
        │
        ▼
LOOP_NB09 (11h chunks, 2x/day)
        │  when log matches "[PHA 2 XONG] status=DONE"
        ▼
ALL_DONE (stops)
```

## Safety Guarantees

- **Hard 3-way mutual-exclusion lock:** Every tick queries status of **all 3** managed notebooks (`nb_protein`, `nb02`, `nb09`) first. If ANY is `RUNNING`, `QUEUED`, `NEW`, `CANCEL_REQUESTED`, or unknown, nothing is launched.
- **Scoped lock:** Does not block unrelated GPU/TPU notebooks (e.g. `novartis-breastcancer`).
- **Fire-and-exit (no spam):** Runs twice daily (~22s each) and exits immediately. Pushes to `main` (ignoring `state/queue_state.json`) run read-only `dry-run` only.
- **Fail-closed on API errors:** Exits non-zero without launching if any status lookup fails.
- **Launch-grace guard (5 min) & min interval (20 min):** Prevents stale `COMPLETE` races and rapid relaunches.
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
- `reset-protein` / `reset-nb02` / `reset-nb09`: jump to a specific stage (still respects 3-way mutex and min launch interval).

## Local Testing

```bash
pip install -r requirements.txt
pytest -v
python scripts/orchestrator.py --action dry-run
```
