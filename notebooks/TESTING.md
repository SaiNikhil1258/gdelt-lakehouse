# Testing guide: is everything working?

Run all commands from the project root. Steps 1-2 need no running stack; the rest need `make up`.
Each step says what a good result looks like. Do them in order: later steps assume the earlier ones pass.

## 1. Unit tests and lint (no Docker, about 4 minutes)

```
make install-dev
make lint
make test
```

Good: `All checks passed!`, then a line like `289 passed`. Needs Java 17
(PySpark). The tests in `tests/test_verify_all.py` each run about 35 small Spark queries, which is most of
the time.

## 2. The stack is up and the new code loaded

```
make up
docker compose ps
docker compose exec dagster-user-code python -W ignore -c "from gdelt_pipeline.definitions import defs; print(sorted(defs.get_repository_def().job_names))"
```

Good: every service `running`/`healthy`, and the job list is
`['__ASSET_JOB', 'gdelt_gkg_ingest', 'gdelt_main_cycle', 'gdelt_maintenance_daily', 'gdelt_verify_daily']`.

Then open http://localhost:3000 -> Deployment: the code location `gdelt_lakehouse` should show no error.
Automation tab: `gdelt_health_sensor` running, `gdelt_maintenance_daily` schedule **stopped** (on purpose).

Check the container sees your alert settings (prints names only, not the password):

```
docker compose exec dagster-user-code env | grep -E "^(SMTP_HOST|SMTP_USER|ALERT_EMAIL_TO)="
```

Nothing printed means the compose lines from `MONITORING.md` section 2 are missing or you did not run
`make recreate-code` after editing `.env`.

## 3. What the alert sensor sees right now (sends nothing)

```
make health
```

Good: a report with every table `OK`, `0 missing` for each stream, the latest run per job, and
`Alerts that would fire right now: none`. Exit code is 1 only if a high-severity alert would fire.

- `STALE` or `NO SNAPSHOT` means the pipeline is not writing, check Dagster runs first.
- `N missing` means landing files are absent: run the `scripts/backfill.py` command shown in the alert,
  or put slots GDELT never published into `ALERT_IGNORE_SLOTS`.
- `UNAVAILABLE` means the sensor could not reach the catalog / MinIO / Dagster, which is itself an alert.

Expect the first run to show missing slots if your data has holes (your notebook showed some).

## 4. Does an e-mail actually arrive?

```
make alert-test
```

Good: `[('email', None)]` (and `('slack', None)` if configured) and a mail titled `[GDELT][HIGH] Test alert`
in your inbox within a minute. Check spam once. An error text instead of `None` is the SMTP or Slack error:
`535` from Gmail means a wrong app password; a timeout means the container cannot reach the SMTP host.

## 5. Fire drills: prove the sensor alerts and recovers

### 5a. A failed run (takes about 10 minutes, harmless)

Dagster UI -> Jobs -> `gdelt_gkg_ingest` -> Launchpad. Paste this config (a timestamp from 1999 cannot
exist at GDELT) and launch:

```yaml
ops:
  bronze_gkg:
    config:
      timestamp: "19990101000000"
```

It fails after its retries (a few minutes) without touching any data. Within about 5 minutes after that
you should get `[GDELT][HIGH] Run failed: gdelt_gkg_ingest` with a link to the run. The alert clears by
itself when the next normal GKG run succeeds (within about 30 minutes), and you get
`[GDELT] RESOLVED: Run failed: gdelt_gkg_ingest`. Wait for that mail: it proves recovery works.

### 5b. Stale data (optional, about 50 minutes)

Dagster UI -> Automation -> turn **off** the `gdelt_main_cycle` schedule. After about 40 minutes:
`Bronze data is stale`. Turn the schedule back on: the next successful cycle sends `RESOLVED`.

### 5c. The daily digest right now

Digest goes out once a day at 03:00 UTC. To see one now: `date -u +%H`, put that hour in `.env` as
`DIGEST_HOUR_UTC=<hour>`, run `make recreate-code`, and wait up to 5 minutes for `Daily digest: all OK`
(or the list of active alerts). Then remove the line and `make recreate-code` again. A digest is sent at
most once per UTC day, so doing this skips that day's 03:00 one.

### 5d. The dead-man's switch (if you set `HEARTBEAT_URL`)

```
docker compose exec dagster-user-code python -W ignore -c "import os; from gdelt_pipeline import monitoring as m; print(m.ping_heartbeat(os.environ['HEARTBEAT_URL'], True))"
```

Good: `True`, and the check on healthchecks.io shows a fresh ping. To test the alarm itself, run
`docker compose stop dagster-daemon`, wait past the check's period + grace (about 20 minutes): healthchecks.io
mails you. Then `docker compose start dagster-daemon`.

## 6. Daily lakehouse checks

Read-only, safe to run any time. First from the command line (yesterday, UTC):

```
make verify
```

or a range: `make verify START=20261001 END=20261020`. Good: 25 `PASS` lines and
`SUMMARY: 25 passed, 0 failed`. A `FAIL` line says what differs and the numbers on both sides.

Then as the Dagster job: Jobs -> `gdelt_verify_daily` -> Launchpad -> Launch run (no config needed).
Good: run succeeds, the log has 25 `PASS` lines, and each asset's page (Assets -> click an asset -> Events)
shows an observation with its checks. If any check fails the run is marked failed, you get
`Run failed: gdelt_verify_daily`, and the run's failure message lists which checks and why.

Expect the first real run to flag existing problems rather than pass cleanly. That is the checks working.
Typical causes: missing slots (fix with `scripts/backfill.py`, or tolerate with `VERIFY_MAX_MISSING_SLOTS`),
or a Bronze -> Silver count mismatch if it happened to run mid-cycle (it retries once after 5 minutes).

## 7. Iceberg maintenance: staged first run (this one deletes files)

The schedule is off and the SQL has only been tested against fakes, so go step by step. Compaction does
not change data. Expiry permanently removes snapshots older than the retention (default 3 days), so
time travel to older states stops working.

**a. See exactly what it would run (touches nothing):**

```
make maintenance-plan
```

Good: 3 `compact` statements (Bronze tables, `where` = before today UTC) and 8 `expire` statements.

**b. Baseline (read-only), save this output:**

```
docker compose exec -T spark-master spark-submit --master spark://spark-master:7077 /opt/jobs/table_health.py
```

Note `files`, `avg_file_mb` and `snapshots` per table.

**c. Try one expiry by hand on the smallest table** (a real deletion, but of one small table only):

```
docker compose exec -T spark-master spark-sql --master spark://spark-master:7077 -e "CALL local.system.expire_snapshots(table => 'gold.india_event_mention_counts', older_than => TIMESTAMP '$(date -u -d '3 days ago' '+%Y-%m-%d %H:%M:%S')+00:00', retain_last => 10)"
```

Good: one row with `deleted_data_files_count` etc. and no error. If `spark-sql` is not found in that
container, skip to d: the job reports each step's result the same way.

**d. Run the job once from the UI:** Jobs -> `gdelt_maintenance_daily` -> Launchpad -> Launch run.
Good: the log shows `OK` for every step, then a "Table health after maintenance" block. Compare with b:
Bronze `files` drop a lot and `avg_file_mb` rises, `snapshots` drop to roughly the retention, Silver/Gold
`size_mb` falls. A `FAIL` line shows the Iceberg error for that step; the other steps still ran.

**e. Confirm nothing was damaged:**

```
make verify
make health
```

Good: still 25 `PASS`, and no alerts.

**f. Switch the schedule on:** Automation -> `gdelt_maintenance_daily` -> turn on. It then runs daily at
03:41 UTC (09:11 IST). Leave `MAINT_REMOVE_ORPHANS=false` until you have seen a few clean runs.

## 8. CI on GitHub

Push a branch and open a pull request: the `lint-and-test` job and the `pipeline-test` job must both go
green. The nightly run (02:00 IST) also executes on `main`; if it fails you get an issue labelled
`ci-nightly`. Check recent runs with `gh run list --limit 5`.

## 8b. New monitoring and deploy pieces

```
make test                      # includes test_health_extras, test_metrics_exporter, test_monitoring_configs
make monitoring-up
make metrics | head            # Good: gdelt_table_rows{...}, gdelt_exporter_source_up{...} 1 for catalog, landing, spark
```

Open http://localhost:3001: every panel should have data after about 2 minutes. Fire drill for the new alerts:
`docker compose stop spark-worker`, wait for the next sensor tick (5 min): `Spark has no alive workers`; start it
again: `RESOLVED`. The volume alerts need real history; `make health` does not include them.

Deploy: run `make deploy-dry-run` first. The real `make deploy` has not been run against your stack: do the first
one while you are at the machine, with the stack idle (no backfill running).

## What a healthy day looks like

One e-mail: the digest at 08:30 IST. Anything else means something needs a look. If you get nothing at all
for two days, test step 4 again and check healthchecks.io: silence is only good news while the alert path
itself works.

## Changing settings later

| What | Where | Apply with |
|---|---|---|
| SMTP, recipient, heartbeat, digest hour, ignored slots | `.env` (+ compose lines, `MONITORING.md` section 2) | `make recreate-code` |
| Verify and maintenance tunables | `dagster/dagster.yaml` -> `run_launcher.env_vars` (`NAME=value`) | `docker compose up -d --build` |
| Stale limits, cooldowns | `dagster/gdelt_pipeline/monitoring.py` | `docker compose up -d --build` |

