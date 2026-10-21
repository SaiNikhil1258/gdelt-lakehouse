# Monitoring and alerts: setup

The code is in `dagster/gdelt_pipeline/monitoring.py` (logic) and `alert_sensor.py` (the Dagster
sensor `gdelt_health_sensor`, evaluated every 5 minutes).

## What it alerts on

| Alert | Fires when | Severity | Re-sent after |
|---|---|---|---|
| `Bronze data is stale` | no new snapshot for 35 min (events, mentions) / 60 min (gkg) | high | 6 h |
| `Silver/Gold data is stale` | no new snapshot for 45-60 min | medium | 24 h |
| `N missing <stream> slot(s)` | a 15-min file is missing from the landing bucket (last 48 h, ignoring the newest 60 min) | high | 6 h |
| `Run failed: <job>` | the latest finished run of `gdelt_main_cycle`, `gdelt_gkg_ingest`, `gdelt_verify_daily`, `gdelt_maintenance_daily` or `__ASSET_JOB` failed (within 24 h) | high | 6 h |
| `Run failed: gdelt_verify_daily` | one of the 25 daily lakehouse checks failed (section 6) | high | 6 h |
| `Run failed: gdelt_maintenance_daily` | a compaction/expiry step failed, or snapshots are not being expired (section 7) | high | 6 h |
| `Iceberg catalog unreachable` / `Landing bucket unreachable` | the check itself cannot run | high | 6 h |
| `RESOLVED: ...` | an alert's condition cleared | - | once |
| `Daily digest` | once a day at 03:00 UTC (08:30 IST), even when everything is fine | - | daily |

Stale checks read the **Iceberg REST catalog** (last snapshot time), so no Spark job is started.
Failed runs alert within about 5 minutes (sensor interval). A failed delivery (SMTP down) is retried on
the next tick instead of being marked as sent.

## 1. Add the settings to `.env`

```
SMTP_HOST=smtp.gmail.com
SMTP_PORT=465
SMTP_USER=your-sender@gmail.com
SMTP_PASSWORD=<16-character app password>
ALERT_EMAIL_TO=you@example.com
# optional
ALERT_EMAIL_FROM=
SLACK_WEBHOOK_URL=
HEARTBEAT_URL=
ALERT_IGNORE_SLOTS=
```

Gmail needs 2-step verification, then an app password (Google Account -> Security -> App passwords).
Use a throw-away sender account if you can. Port 465 uses implicit TLS; any other port uses STARTTLS
(587 works). Leave a channel's settings empty and it is skipped.

## 2. Pass them into the code-server container

In `docker-compose.yml`, under `dagster-user-code` -> `environment:` add (`SLACK_WEBHOOK_URL` is already there):

```yaml
      SMTP_HOST: ${SMTP_HOST:-}
      SMTP_PORT: ${SMTP_PORT:-465}
      SMTP_USER: ${SMTP_USER:-}
      SMTP_PASSWORD: ${SMTP_PASSWORD:-}
      ALERT_EMAIL_TO: ${ALERT_EMAIL_TO:-}
      ALERT_EMAIL_FROM: ${ALERT_EMAIL_FROM:-}
      DAGSTER_BASE_URL: ${DAGSTER_BASE_URL:-http://localhost:3000}
      ALERT_IGNORE_SLOTS: ${ALERT_IGNORE_SLOTS:-}
      DIGEST_HOUR_UTC: ${DIGEST_HOUR_UTC:-3}
      HEARTBEAT_URL: ${HEARTBEAT_URL:-}
```

The `:-` defaults keep CI working without these variables. Only `dagster-user-code` needs them: sensors
run there. (The settings for the daily jobs are different: those jobs run in their own containers, so
their settings live in `dagster/dagster.yaml`, see sections 6 and 7.) Then apply: `make recreate-code` (a plain `restart` does not re-read `.env`).

## 3. Send a test message

```
make alert-test
```

It prints one line per channel: `('email', None)` means sent; anything else shows the error.

## 4. Turn on the sensor

Dagster UI -> Automation -> `gdelt_health_sensor` should be running (it starts by default). Its latest
tick message reads like `0 active alert(s), 0 sent, 0 resolved, channels: email`. If it says
`NONE CONFIGURED`, the container does not see the SMTP variables.

## 5. Dead-man's switch (recommended)

Everything above lives inside your stack: if the Dagster daemon or the host dies, no e-mail is sent.
Create a free check on healthchecks.io (period 10 min, grace 10 min), put its ping URL in
`HEARTBEAT_URL`. The sensor pings it every tick (and `/fail` while a high alert is active), and the
service e-mails you when the pings stop.

## 6. Daily lakehouse checks (`gdelt_verify_daily`)

The 25 checks from `spark/jobs/verify_all.py` also run every day at 02:11 UTC (07:41 IST) as the
Dagster job `gdelt_verify_daily`. `verify_all.py` still works from the command line (`make verify`)
and prints the same output as before; the job calls the same `run_checks()` function.

- **Which days:** the last 3 complete UTC days, ending yesterday (`VERIFY_LOOKBACK_DAYS`). Today is
  skipped because its slots are still arriving.
- **Tolerances:** `VERIFY_MAX_MISSING_SLOTS` (default 0, raise it for slots GDELT never published) and
  `VERIFY_MAX_MALFORMED_GKG` (default 10). Edit them in `dagster/dagster.yaml` under
  `run_launcher -> env_vars` (the job runs in its own container, which only gets variables listed
  there, written as `NAME=value`). That file is baked into the image, so apply a change with
  `docker compose up -d --build`.
- **Where results show:** the run log has one PASS/FAIL line per check; each asset's page gets an
  observation event with its checks and when it was last verified.
- **Alerting:** if any check fails, the run fails after all results are recorded, and
  `gdelt_health_sensor` e-mails `Run failed: gdelt_verify_daily`; the Dagster run page lists exactly
  which checks failed and why.
- **Mid-cycle flapping:** the Bronze -> Silver -> Gold tie-outs compare whole tables, so a run that
  starts during a 15-minute cycle can see Bronze ahead of Silver. If any of those fail, the job waits
  5 minutes and re-runs them once, so only a mismatch that persists is reported.
- **Run it now:** Dagster UI -> Jobs -> `gdelt_verify_daily` -> Launchpad -> Launch run.

Why a job and not Dagster "asset checks": Dagster runs an asset's checks in every run that selects the
asset, so these whole-table checks would run inside the 15-minute cycle and inside the automation-driven
runs of `silver_mentions_enriched` and `gold_mention_counts`, which would then fail to build.

## 7. Daily Iceberg maintenance (`gdelt_maintenance_daily`)

Why it is needed: Silver and Gold are fully recomputed every 15 minutes, and every recompute leaves the
previous set of data files behind as an old snapshot, so storage grows by roughly a full copy of Silver +
Gold per cycle until snapshots are expired. Bronze adds one tiny file per 15-minute slot.

Each day at 03:41 UTC (09:11 IST) it:

1. **Compacts Bronze**, closed days only (before today UTC), so it never touches the partition the live
   pipeline is appending to.
2. **Expires snapshots** on all 8 tables: older than `MAINT_SNAPSHOT_RETAIN_DAYS` (default 3), always keeping
   the last `MAINT_RETAIN_LAST` (default 10). This is what actually frees the space. Time travel only
   reaches back as far as the retention.
3. **Removes orphan files**, only if you set `MAINT_REMOVE_ORPHANS=true` (default `false`).
4. **Checks the result** from Iceberg's metadata tables and fails if a table's oldest snapshot is far older
   than the retention (expiry is not working).

A failed step does not stop the others. Any failed step fails the run, which sends the usual
`Run failed: gdelt_maintenance_daily` e-mail. Settings are in `dagster/dagster.yaml` (see section 6 for how
to change them).

**The schedule ships switched OFF.** This job deletes files, and its SQL has only been tested against fakes,
not a real Iceberg catalog. Run the staged first-run test in `TESTING.md` (section 7) and then switch the
schedule on in the UI (Automation -> `gdelt_maintenance_daily`).

## 8. Extra alerts: volume, Spark, Iceberg health

`dagster/gdelt_pipeline/health_extras.py`, run by the same `gdelt_health_sensor` tick (same cooldown,
RESOLVED messages and heartbeat). They read Iceberg table metadata from the REST catalog and the Spark
master's `/json/` page: no Spark job is started. If these checks themselves crash, the core checks still run.

| Alert | Fires when | Severity |
|---|---|---|
| `<table>: slot volume far below normal` | the newest Bronze append wrote under 20% of the median of the previous 96 appends | medium |
| `<table>: slot volume far above normal` | over 5x that median (a bulk backfill does this, expected, clears by itself) | medium |
| `Spark master unreachable` / `Spark has no alive workers` | master JSON not answering / no registered worker | high |
| `N Spark application(s) running for over 3 h` | a hung job is holding cluster cores | medium |
| `Iceberg tables need maintenance` | a table has over 300 snapshots or 5000 data files | medium |

Volume checks need at least 25 appends of history and a median of 50+ rows, and ignore a table whose
newest append is over 2 h old (that is the stale-table alert's job). Limits are the dataclass defaults in
`health_extras.py`. `SPARK_MASTER_UI` (default `http://spark-master:8080`) is the only new setting.

## 9. Metrics dashboard (Prometheus + Grafana)

```
make monitoring-up        # exporter + Prometheus + Grafana, next to the normal stack
```

- Grafana http://localhost:3001 (login from `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` in `.env`,
  default `admin`/`admin`: change it). Dashboard "GDELT lakehouse" is provisioned automatically.
- Prometheus http://localhost:9090 (Alerts tab shows `monitoring/prometheus/rules.yml`). There is no
  Alertmanager: e-mail/Slack delivery stays with the Dagster sensor.
- `make metrics` prints what the exporter serves (`gdelt_exporter` container, port 9108, cached 30 s).
- A source the exporter cannot read shows as `gdelt_exporter_source_up{source=...} 0`; the other metrics keep working.
- Metrics: table age / rows / files / size / snapshots, rows of the newest append, missing landing files,
  Spark workers / cores / running apps.

## 10. Deploying to the local stack

```
make deploy-dry-run                 # prints the plan, changes nothing
make deploy                         # tests, rebuild, health check, rollback on failure
make deploy REF=origin/main         # fast-forward to origin/main first
```

`scripts/deploy.sh` refuses a dirty tree, only fast-forwards (never merges or force-resets forward), builds and
starts the stack, waits up to 5 min (`DEPLOY_WAIT_SECONDS`) for the catalog, a Spark worker, the Dagster UI and the
code location, then prints `make health`. If any of that fails it checks out the previous commit, rebuilds and
re-checks, and exits 1. Data volumes are never touched. Logs: `logs/deploy_<time>/`.

Automatic deploys: `.github/workflows/cd.yml` runs the same script after CI succeeds on `main` (or by hand) on a
**self-hosted runner** installed on your machine with the label `lakehouse`. Set the repository variable
`DEPLOY_DIR` to the folder that holds your live stack and `.env`, and create an Environment named `local` with
yourself as required reviewer so nothing deploys without your approval.

## Known gaps in the first alert run

- **Existing holes alert immediately.** Your notebook output shows missing days. On the first tick every
  missing slot in the last 48 h is reported. Fill them with the `scripts/backfill.py` command printed in the
  e-mail, or list slots GDELT never published in `ALERT_IGNORE_SLOTS` (comma separated).
- **Bronze gaps are not checked by the 5-minute sensor, only landing files.** A file that landed but failed
  to ingest is caught by the stale-table alert and, within a day, by the daily checks (they compare landing
  files with Bronze slots).
- **Catalog read cost.** Each check loads table metadata through the REST catalog. That stays cheap only
  while snapshots are expired, which is what the maintenance job does once you switch its schedule on.
- **The daily checks have not run on your real lakehouse.** They are tested on a small synthetic one
  (every check passes on consistent data, and each injected defect fails exactly its check). Your first real
  run may flag things the monthly `verify_all` runs never saw, such as the gaps in your notebook output.
  The checks also share the Spark cluster with the pipeline, so watch the first run's duration.
- **Not exercised against a real SMTP server or Slack.** The send functions are tested with fakes; run
  `make alert-test` once to confirm your credentials.

