"""Read-only: print a sensor's status, its cursor and its last ticks.
  docker compose exec -T dagster-user-code python - < scripts/sensor_status.py
Optional:  -e SENSOR=gkg_availability_sensor   -e TICKS=8
"""
import os
from datetime import datetime, timezone

from dagster import DagsterInstance

NAME = os.environ.get("SENSOR", "gkg_availability_sensor")
TICKS = int(os.environ.get("TICKS", "8"))

instance = DagsterInstance.get()
states = [s for s in instance.all_instigator_state() if s.origin.instigator_name == NAME]
if not states:
    print(f"no sensor named {NAME}")
for state in states:
    data = state.instigator_data
    print(f"{NAME}: status={state.status.value}")
    print(f"cursor: {getattr(data, 'cursor', None)}")
    last = getattr(data, "last_tick_timestamp", None)
    if last:
        print(f"last tick: {datetime.fromtimestamp(last, tz=timezone.utc):%Y-%m-%d %H:%M:%S} UTC")
    ticks = instance.get_ticks(state.instigator_origin_id, state.selector_id, limit=TICKS)
    for tick in ticks:
        when = datetime.fromtimestamp(tick.timestamp, tz=timezone.utc)
        detail = tick.tick_data
        error = detail.error.message.strip().splitlines()[0][:200] if detail.error else ""
        print(f"  {when:%m-%d %H:%M:%S} {tick.status.value:8} runs={len(detail.run_ids)} "
              f"{(detail.skip_reason or '')[:160]} {error}")
