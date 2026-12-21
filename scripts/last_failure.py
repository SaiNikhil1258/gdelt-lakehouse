"""Print why the most recent failed runs of a job failed. Read-only.
Run inside the Dagster container:
  docker compose exec -T dagster-user-code python - < scripts/last_failure.py
Optional: JOB=gdelt_verify_daily  COUNT=3  (set with  -e JOB=... on docker compose exec)
"""
import os
from datetime import datetime, timezone

from dagster import DagsterEventType, DagsterInstance, DagsterRunStatus, RunsFilter

JOB = os.environ.get("JOB", "gdelt_main_cycle")
COUNT = int(os.environ.get("COUNT", "2"))
LIMIT = 1800

instance = DagsterInstance.get()
records = instance.get_run_records(
    RunsFilter(job_name=JOB, statuses=[DagsterRunStatus.FAILURE]), limit=COUNT)
if not records:
    print(f"no failed runs of {JOB}")
for rec in records:
    run = rec.dagster_run
    ended = datetime.fromtimestamp(rec.end_time, tz=timezone.utc) if rec.end_time else None
    print("=" * 78)
    print(f"{JOB}  run {run.run_id[:8]}  ended {ended:%Y-%m-%d %H:%M} UTC" if ended else f"{JOB}  run {run.run_id[:8]}")
    failures = instance.get_records_for_run(run.run_id, of_type=DagsterEventType.STEP_FAILURE).records
    if not failures:
        run_fail = instance.get_records_for_run(run.run_id, of_type=DagsterEventType.RUN_FAILURE).records
        for r in run_fail:
            print("run failure:", (r.event_log_entry.message or "")[:LIMIT])
    for r in failures:
        event = r.event_log_entry.dagster_event
        error = event.event_specific_data.error
        print(f"failed step: {event.step_key}")
        print(f"error: {error.message.strip()[:LIMIT]}")
        cause, depth = error.cause, 0
        while cause is not None and depth < 6:           # the real error is at the end of the chain
            print(f"caused by: {cause.message.strip()[:LIMIT]}")
            cause, depth = cause.cause, depth + 1
