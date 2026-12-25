# run-kanggle — Strict Sequential Kaggle Scheduler (`tlabtool`)

Low-frequency fire-and-exit GitHub Actions scheduler that runs **NB09 v2.6** and **NB02 v2.1** strictly one at a time on Kaggle account `tlabtool` so they can **never** overlap — and runs only **2 times/day** (~20s each, immediately exits) to avoid GitHub Actions spam or alerts.

## Managed Notebooks (existing slugs preserve attached `RCLONE_CONF` secret)

| Job | Kaggle Slug | Kernel Title | Source |
| --- | --- | --- | --- |
| `nb09` | `tlabtool/nb09-final-msa-deep-clean-pure` | `NB09 — Final MSA Deep-Clean& Pure` | Live v2.6 pulled from Kaggle |
| `nb02` | `tlabtool/notebook26dc1c1597` | `notebook26dc1c1597` | NB02 v2.1 (matches Drive `1HDmk0A_nmrr1p-CyjGURoZOSg59ZyBZc`) |

## Execution Sequence (`0 */12 * * *` — 00:00 & 12:00 UTC / 07:00 & 19:00 UTC+7)

```text
WAIT_INITIAL_NB09 (live run finishes)
        │  (same tick when cooldown_minutes=0 & min_launch_interval=20m met)
        ▼
RUN_NB02 (launches NB02 once -> COMPLETE)
        │  (next 12h slot after NB02 finishes)
        ▼
LOOP_NB09 (11h chunks, one at a time)
        │  when log matches "[PHA 2 XONG] status=DONE"
        ▼
ALL_DONE (stops)
```

## Safety Guarantees

- **Fire-and-exit (no polling spam):** Only runs twice daily (`0 */12 * * *`), finishes in ~20 seconds, and exits immediately while Kaggle runs the notebook on Kaggle's servers.
- **Read-only push validation:** Pushes to `main` (except `state/queue_state.json`) automatically run `dry-run` only — never launches a notebook.
- **Hard mutual-exclusion lock:** Every tick queries **both** `nb09` and `nb02` statuses first. If either is `RUNNING`, `QUEUED`, `NEW`, `CANCEL_REQUESTED`, or unknown, nothing is launched.
- **Scoped lock:** Only locks between `nb09` and `nb02` (does not block unrelated GPU/TPU notebooks such as `novartis-breastcancer`).
- **Fail-closed on API errors:** If Kaggle status check fails, the workflow exits non-zero and launches nothing.
- **Launch-grace guard (5 min):** Ignores stale `COMPLETE` statuses immediately after pushing a new version.
- **Immediate pause on first error:** `max_consecutive_errors: 1` pauses the scheduler on the first `ERROR`/`CANCEL_ACKNOWLEDGED` (no blind retries or email spam), exiting cleanly with code `0`. Also caps `max_nb09_runs = 20`.
- **Workflow concurrency:** GitHub Actions `concurrency: group: kaggle-tlabtool-sequential` ensures two scheduler ticks never race.
- **Public-repo safety:** Zero secrets committed (`kaggle.json`, API keys, and `rclone.conf` stay in GitHub/Kaggle Secrets).

## Required 2-Step Setup

1. **Add GitHub Actions secrets** in this repository (`Settings -> Secrets and variables -> Actions`):
   - **Option A (token):** `KAGGLE_API_TOKEN` (`KGAT_...`)
   - **Option B (legacy key):** `KAGGLE_USERNAME` (`tlabtool`) + `KAGGLE_KEY` (from `kaggle.json`)
2. **Disable Kaggle's native schedule toggle** on `tlabtool/nb09-final-msa-deep-clean-pure` so Kaggle does not auto-trigger it outside this scheduler.

## Manual Controls (`Actions -> Kaggle Sequential Scheduler -> Run workflow`)

- `tick`: run one live scheduler check now (without waiting for the next 00:00/12:00 UTC slot).
- `dry-run`: query live Kaggle statuses and print what would happen without pushing or modifying state.
- `pause`: manually pause launching new runs.
- `resume`: clear pause state and reset consecutive error counters.
- `reset-nb02`: jump back to `RUN_NB02` (still respects mutex and min launch interval).
- `reset-nb09`: jump back to `LOOP_NB09` (still respects mutex and min launch interval).

## Local Testing

```bash
pip install -r requirements.txt
pytest -v
python scripts/orchestrator.py --action dry-run
```
