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
Dagster job `gdelt_verify_daily` (its schedule starts switched on; check Automation in the UI). `verify_all.py` still works from the command line (`make verify`)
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

## 8. GKG sensor: waiting for late files, giving up on missing ones

`gkg_availability_sensor` (`dagster/gdelt_pipeline/sensors.py`) starts one `gdelt_gkg_ingest` run per
15-minute slot once GDELT has published that slot's file.

- **Late file:** the slot is *parked* and re-checked every minute. It does **not** block newer slots, which
  keep being ingested, so Silver mentions and Gold mention counts keep updating.
- **Never published:** a parked slot is retried until it is 24 hours past its slot time, then the sensor gives
  up on it, writes a warning to the sensor log and records it under `given_up` in the cursor. If the file
  appears at any point before that, it is ingested normally.
- **After an outage:** slots published while Dagster was down are caught up (12 per tick, newest 96 slots at
  most). Older gaps are filled with `scripts/backfill.py`.
- **A given-up slot is not hidden.** The 5-minute health sensor keeps reporting it as a missing slot (in the
  alert `N missing gkg slot(s)`) until you backfill it or list it in `ALERT_IGNORE_SLOTS`. Silver rows for that
  slot simply have no GKG match (the join is a LEFT JOIN); they are not dropped.
- **Change the limit:** set `GKG_GIVE_UP_HOURS` (default 24) on `dagster-user-code`:
  `GKG_GIVE_UP_HOURS: ${GKG_GIVE_UP_HOURS:-24}` in `docker-compose.yml`, then `make recreate-code`.
- **Cursor format:** `{"processed", "parked", "given_up"}`. Cursors from the previous version (`pending`, or a
  bare timestamp) are converted automatically on the first tick, nothing to reset.

Not changed: Silver mentions still run on their 15-minute cron and do not wait for GKG, so a late GKG file is
joined on the next cycle after it lands.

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
