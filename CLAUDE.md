# scheduled-jobs

Python scripts that collect public data on a schedule (GitHub Actions) and save
timestamped snapshots to the private S3 bucket `egw-data-dumps`. Most sources
only show what's true right now, so these files are the history; never lose or
silently corrupt them.

## Layout

- `jobs/` — one script per job, plus `common.py` (shared helpers) and
  `freshness-check.py` (the daily monitor, itself a job).
- `jobs.yml` — the one list of jobs: script, workflow, frequency, step timeout,
  secrets, S3 output stems, README description. **Source of truth.**
- `tools/run_log.py` — the gate and record steps every scheduled workflow runs
  (see Run tracking).
- `tools/cronjob_sync.py` — makes cron-job.org's jobs match each workflow's
  `external_cron` in `jobs.yml` (see Schedules). The `cronjob_sync` workflow
  runs it on pushes to main that touch `jobs.yml`.
- `tools/manifest.py` — generates `.github/workflows/job_*.yml`,
  `job_test_python.yml` and the README tables from `jobs.yml`. Run
  `python tools/manifest.py` after editing `jobs.yml`; `--check` validates (CI
  runs it in `checks.yml`). Never hand-edit the generated files.
- `site/` — the GitHub Pages summary (https://erikgregorywebb.github.io/scheduled-jobs/),
  built by `site/build.py` from the workflows, README tables, `jobs.yml` and git
  history, and deployed by `pages.yml` on pushes to main. It reads the README's
  Active table by column position, which `manifest.py` keeps stable.
- `archive/` — retired scripts, including the R originals of jobs ported to
  Python in 2026-11. Not scheduled; R is no longer used.

## Writing a job

Use `jobs/common.py`; don't re-implement its pieces:

- `get` / `get_json` / `post` / `request`: timeout plus retries on connection
  errors, timeouts, 5xx and 429 (after 10, 30, 60s by default; `delays=` to
  change). Any other 4xx raises straight away. `session=` takes a
  `requests.Session`.
- `save_csv(df, key)` / `save_bytes(body, key)`: write to S3, or under `out/`
  when `DRY_RUN=1`. CSVs have a header and no index.
- `RUN_DATETIME` (a `datetime` column value) and `RUN_LABEL` (the timestamp in
  keys): one UTC timestamp per run. Never use naive `datetime.now()`. All
  timestamps are UTC unless the column name says otherwise (e.g. `_et`).
- `s3()`, `list_objects`, `latest_object`, `object_exists`, `same_as_latest`:
  reading the bucket, e.g. to skip saving a file that hasn't changed (Zillow,
  FAA registry).

Conventions (see `.github/pull_request_template.md` for the full checklist):

- S3 key: `<prefix>/<name>-<RUN_LABEL>.csv`. Its stem (the key up to the
  timestamp) goes in the job's `outputs` in `jobs.yml`, so the freshness check
  watches it. Don't change an existing job's keys or columns without saying so
  plainly: analyses read them across years of files.
- Fail loudly on bad data (error page, empty or truncated response) rather
  than saving it; a quiet run should still write a file (header only) so it can
  be told apart from a missed one.
- Secrets come from environment variables listed under the job's `secrets` in
  `jobs.yml`. `manifest.py --check` fails if a script reads an env var that
  isn't declared.
- New packages: pin in `requirements.txt`, check they install on Python 3.10.
  `boto3==1.24.0` caps urllib3 below 1.27; bumping boto3 lifts that.
- Be polite to sources: keep existing sleeps and concurrency limits, set a
  descriptive User-Agent where a site needs one, and check robots.txt or terms
  for new sources.

## Testing

- Local: `DRY_RUN=1 python jobs/<script>.py` writes under `out/` (gitignored)
  and never uploads. Compare its columns with the newest real file for the same
  stem before calling a change done. Python 3.10 matches the runners.
- Runner: the `job_test_python` workflow (manual) runs named scripts on a
  branch with every secret. With `dry_run` ticked, files go to an Actions
  artifact instead of S3. Without it, it writes real snapshots, the usual way
  to test scripts that need secrets.
- Scripts needing secrets (PRAW_*, NEWSAPI_KEY, TMDB_API_KEY,
  NYC_OPEN_DATA_APP_TOKEN, GIFTFUL_USERNAMES) can only be fully tested on a runner.

## Schedules

GitHub delays and drops scheduled runs (this repo's daily crons have started
~10 hours late, and most hourly ones never fired), so each workflow is tried
several times per period: an hour, a 4-hour block (00, 04, ... UTC) or a UTC
day, set by its jobs' frequency, which they must share. The first attempt to
start in a period runs the scripts; later ones run only those that haven't
succeeded that period, usually none (`tools/run_log.py gate`). Manual runs
always run everything and count towards the period. Attempts queue rather than
overlap (`concurrency`).

| Workflow | Period | Tried at (UTC) | What |
| --- | --- | --- | --- |
| job_1 | day | 08:13, then every 3h to 23:13 | most daily jobs (AAA gas prices takes ~17 min at its crawl delay) |
| job_2 | 4 hours | hourly at :17 | Reddit comments |
| job_3 | day | 08:29, then every 3h to 23:29 | the jobs ported from R |
| job_4 | day | 08:43, then every 3h to 23:43 | Pinal County parcels (slow) |
| job_5 | day | :11, :31, :51 (every hour) | weather, Citi Bike, FAA status, Metro-North, Polymarket, subway, Con Ed outages (hourly until 2026-12-05) |
| job_6 | day | 06:23, then every 3h to 21:23 | previous day's weather |
| job_7 | day | 14:37, then every 2h to 22:37 | Ski Utah snow reports (after resorts post) |
| job_8 | day | 11:47, then every 3h to 23:47 | freshness check, run summary |

job_5 was hourly until 2026-12-05. GitHub started only 1 to 4 of its 72 daily
attempts, so its jobs are daily until the outside scheduler proves reliable.

Outside scheduler: cron-job.org starts each workflow on its `external_cron`
(UTC, in `jobs.yml`) by POSTing to GitHub's `workflow_dispatch` API with the
input `scheduled=true`. The gate treats those runs like scheduled ones, and
they're recorded with event `external`. GitHub's own cron stays as a backup.
`tools/cronjob_sync.py` owns the cron-job.org jobs titled
`scheduled-jobs/<workflow>`: change schedules in `jobs.yml`, never in the
cron-job.org console. It needs the repository secrets `CRON_JOB_ORG_API_KEY`
and `GH_DISPATCH_TOKEN` (a fine-grained token for this repo with Actions: read
and write, which cron-job.org stores). Without them it only prints what it
would set. Locally: `python tools/cronjob_sync.py --dry-run`.

Crons sit off the top of the hour, when GitHub's queue is busiest. The
freshness limits (Hourly 4h, Every 4 Hours 9h, Daily 26h) leave slack.

## Run tracking

Every run of a scheduled workflow, scheduled or manual, ends with
`tools/run_log.py record`, which writes one row per script (period, event,
cron slot, minutes late (event `schedule` or `external`), outcome: success / failure / cancelled / skipped /
already_done / not_run) to
`data-pipeline-logs/runs/<workflow>/runs-<workflow>-<ts>.csv`. The gate reads
these to decide what to skip. `jobs/run-summary.py` (job_8) rolls the last week
into `data-pipeline-logs/run-summary/`: per workflow and day, periods due,
started and complete, runs, no-op runs, failures and lateness. A period with no
run at all is one GitHub dropped every attempt for. Locally:
`DRY_RUN=1 python jobs/run-summary.py` prints the table. A run killed by its
workflow timeout writes no record.

## Bucket notes

- `data-pipeline-logs/s3-changes/`: daily list of objects added, modified or
  removed (s3-snapshots). `data-pipeline-logs/s3-snapshot-state.csv` is the
  current full listing. The old daily full listings
  (`data-pipeline-logs/s3-snapshot-<ts>.csv`) stop on 2026-11-27.
- `data-pipeline-logs/freshness/`: the freshness check's daily report.
- `data-pipeline-logs/runs/`, `data-pipeline-logs/run-summary/`: run records and
  their daily summary (see Run tracking).
- `byu/backfill/`: one-off backfill of past BYU calendar events (2017 on) by
  `tools/byu-calendar-backfill.py`. The daily job (`archive/byu-calendar-events.py`)
  is paused: calendar.byu.edu returns 403 to GitHub's runners.
- `zillow/`: deduplicated on 2026-11-27, keeping the first copy of each of the
  44 distinct files. `data-pipeline-logs/zillow-dedupe/` maps every removed key
  to the kept copy. Bucket versioning is off, so deletes are permanent: list and
  verify before deleting anything.
