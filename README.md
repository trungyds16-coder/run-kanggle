# run-kanggle — Strict Sequential Kaggle Scheduler (`tlabtool`)

Automated GitHub Actions scheduler that runs **NB09 v2.6** and **NB02 v2.1** strictly one at a time on Kaggle account `tlabtool` so they can **never** overlap.

## Managed Notebooks (existing slugs preserve attached `RCLONE_CONF` secret)

| Job | Kaggle Slug | Kernel Title | Source |
| --- | --- | --- | --- |
| `nb09` | `tlabtool/nb09-final-msa-deep-clean-pure` | `NB09 — Final MSA Deep-Clean& Pure` | Live v2.6 pulled from Kaggle |
| `nb02` | `tlabtool/notebook26dc1c1597` | `notebook26dc1c1597` | NB02 v2.1 (matches Drive `1HDmk0A_nmrr1p-CyjGURoZOSg59ZyBZc`) |

## Execution Sequence

```text
WAIT_INITIAL_NB09 (live run finishes)
        │  (10 min cooldown)
        ▼
RUN_NB02 (launches NB02 once -> COMPLETE)
        │  (10 min cooldown)
        ▼
LOOP_NB09 (11h chunks, one at a time)
        │  when log matches "[PHA 2 XONG] status=DONE"
        ▼
ALL_DONE (stops)
```

## Safety Guarantees

- **Hard mutual-exclusion lock:** Every tick queries **both** `nb09` and `nb02` statuses first. If either is `RUNNING`, `QUEUED`, `NEW`, `CANCEL_REQUESTED`, or unknown, nothing is launched.
- **Scoped lock:** Only locks between `nb09` and `nb02` (does not block unrelated GPU/TPU notebooks such as `novartis-breastcancer`).
- **Fail-closed on API errors:** If Kaggle status check fails, the workflow exits non-zero and launches nothing.
- **Launch-grace guard (5 min):** Ignores stale `COMPLETE` statuses immediately after pushing a new version.
- **Cooldown & rate limiting:** Waits `10 min` after completion and at least `20 min` between launches.
- **Circuit breaker:** Automatically pauses after `2` consecutive `ERROR`/`CANCEL_ACKNOWLEDGED` runs on either job, or after `max_nb09_runs = 20`.
- **Workflow concurrency:** GitHub Actions `concurrency: group: kaggle-tlabtool-sequential` ensures two scheduler ticks never race.
- **Public-repo safety:** Zero secrets committed (`kaggle.json`, API keys, and `rclone.conf` stay in GitHub/Kaggle Secrets).

## Required 2-Step Setup

1. **Add GitHub Actions secrets** in this repository (`Settings -> Secrets and variables -> Actions`):
   - `KAGGLE_USERNAME`: `tlabtool`
   - `KAGGLE_KEY`: your Kaggle API key from `kaggle.json`
2. **Disable Kaggle's native schedule toggle** on `tlabtool/nb09-final-msa-deep-clean-pure` so Kaggle does not auto-trigger it outside this scheduler.

## Manual Controls (`Actions -> Kaggle Sequential Scheduler -> Run workflow`)

- `tick`: run one normal scheduler check (same as the 30-minute cron).
- `dry-run`: query live Kaggle statuses and print what would happen without pushing or modifying state.
- `pause`: manually pause launching new runs.
- `resume`: clear pause state and reset consecutive error counters.
- `reset-nb02`: jump back to `RUN_NB02` (still respects mutex and cooldown).
- `reset-nb09`: jump back to `LOOP_NB09` (still respects mutex and cooldown).

## Local Testing

```bash
pip install -r requirements.txt
pytest -v
python scripts/orchestrator.py --action dry-run
```
