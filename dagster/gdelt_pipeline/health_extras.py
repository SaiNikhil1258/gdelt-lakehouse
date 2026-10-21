"""Extra health checks for the alert sensor: volume anomalies, infrastructure, Iceberg table health.

Same style as monitoring.py: plain Python, every outside call is an argument, so tests need no
cluster. All table facts come from the Iceberg REST catalog's table metadata (one HTTP call per
table, no Spark job): each Bronze slot is one `append` snapshot whose summary carries
`added-records`, and the latest snapshot's summary carries file and size totals.

Checks
  volume    the newest append of a Bronze table is far below / above the median of the previous ones
  infra     Spark master unreachable, no alive workers, an application running for hours
  iceberg   a table has too many snapshots or data files (expiry / compaction is not keeping up)

Known limitation: a bulk backfill appends one whole day in a single snapshot, which looks like a
huge spike to the `volume_high` check. It is MEDIUM severity and clears by itself on the next slot.
"""
from __future__ import annotations

import statistics
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Callable, Dict, List, Mapping, Optional, Sequence

import requests

from .monitoring import DEFAULT_STALE_MINUTES, HIGH, MEDIUM, Alert

UTC = timezone.utc
BRONZE_TABLES = ("bronze.events", "bronze.mentions", "bronze.gkg")


# ---------------------------------------------------------------------------
# Table metadata from the REST catalog
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class SnapshotInfo:
    ts: datetime
    operation: str                      # append | overwrite | replace | delete
    added_records: Optional[int]


@dataclass(frozen=True)
class TableMeta:
    snapshots: tuple                    # SnapshotInfo, oldest first
    total_records: Optional[int] = None
    total_data_files: Optional[int] = None
    total_size_bytes: Optional[int] = None

    @property
    def last_snapshot(self) -> Optional[datetime]:
        return self.snapshots[-1].ts if self.snapshots else None


def _int(value) -> Optional[int]:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def parse_table_metadata(payload: Mapping) -> TableMeta:
    metadata = payload.get("metadata") or {}
    parsed = []
    for snap in metadata.get("snapshots") or []:
        if "timestamp-ms" not in snap:
            continue
        summary = snap.get("summary") or {}
        info = SnapshotInfo(
            ts=datetime.fromtimestamp(snap["timestamp-ms"] / 1000, tz=UTC),
            operation=summary.get("operation", "unknown"),
            added_records=_int(summary.get("added-records")),
        )
        parsed.append((info, summary, snap.get("snapshot-id")))
    parsed.sort(key=lambda item: item[0].ts)
    if not parsed:
        return TableMeta(snapshots=())
    current_id = metadata.get("current-snapshot-id")
    current_summary = next((s for _, s, sid in parsed if sid == current_id), parsed[-1][1])
    return TableMeta(
        snapshots=tuple(info for info, _, _ in parsed),
        total_records=_int(current_summary.get("total-records")),
        total_data_files=_int(current_summary.get("total-data-files")),
        total_size_bytes=_int(current_summary.get("total-files-size")),
    )


def fetch_table_meta(catalog_uri: str, table: str, *, get=requests.get) -> Optional[TableMeta]:
    """None if the table does not exist; raises if the catalog cannot be reached."""
    namespace, name = table.split(".", 1)
    response = get(f"{catalog_uri.rstrip('/')}/v1/namespaces/{namespace}/tables/{name}", timeout=15)
    if response.status_code == 404:
        return None
    response.raise_for_status()
    return parse_table_metadata(response.json())


# ---------------------------------------------------------------------------
# Volume anomalies
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class VolumeSettings:
    baseline_window: int = 96           # previous appends used for the median (one day of slots)
    min_history: int = 24               # fewer appends than this: not enough to judge
    low_ratio: float = 0.2              # alert below 20% of the median
    high_ratio: float = 5.0             # alert above 5x the median
    min_baseline: int = 50              # ignore tables whose median slot is tiny
    max_age_minutes: int = 120          # an old latest append is the stale check's job


def evaluate_volume(meta_by_table: Mapping[str, Optional[TableMeta]], now: datetime,
                    settings: VolumeSettings = VolumeSettings()) -> List[Alert]:
    alerts: List[Alert] = []
    for table in sorted(meta_by_table):
        meta = meta_by_table[table]
        if meta is None:
            continue
        appends = [s for s in meta.snapshots if s.operation == "append" and s.added_records is not None]
        if len(appends) < settings.min_history + 1:
            continue
        latest = appends[-1]
        if now - latest.ts > timedelta(minutes=settings.max_age_minutes):
            continue
        history = [s.added_records for s in appends[-1 - settings.baseline_window:-1]]
        baseline = statistics.median(history)
        if baseline < settings.min_baseline:
            continue
        ratio = latest.added_records / baseline
        if ratio < settings.low_ratio:
            kind, word = "volume_low", "far below"
        elif ratio > settings.high_ratio:
            kind, word = "volume_high", "far above"
        else:
            continue
        alerts.append(Alert(
            key=f"{kind}:{table}", severity=MEDIUM,
            subject=f"{table}: slot volume {word} normal",
            body=(f"The newest append to {table} ({latest.ts:%Y-%m-%d %H:%M} UTC) wrote "
                  f"{latest.added_records} rows; the median of the previous {len(history)} appends is "
                  f"{baseline:.0f} ({ratio:.2f}x).\n"
                  "Low: GDELT may have published a truncated file, or ingestion read part of it. "
                  "Compare the landing file size and re-run `make verify`.\n"
                  "High: a bulk backfill appends a whole day at once and is expected to trigger this.")))
    return alerts


# ---------------------------------------------------------------------------
# Infrastructure (Spark)
# ---------------------------------------------------------------------------
def fetch_spark_status(ui_url: str, *, get=requests.get) -> dict:
    """The Spark master's JSON status. Raises if the master cannot be reached."""
    response = get(f"{ui_url.rstrip('/')}/json/", timeout=5)
    response.raise_for_status()
    data = response.json()
    apps = []
    for app in data.get("activeapps") or []:
        started_ms = _int(app.get("starttime"))
        apps.append({
            "id": app.get("id", "?"), "name": app.get("name", "?"),
            "started": datetime.fromtimestamp(started_ms / 1000, tz=UTC) if started_ms else None,
        })
    return {"alive_workers": _int(data.get("aliveworkers")) or 0,
            "cores": _int(data.get("cores")) or 0, "cores_used": _int(data.get("coresused")) or 0,
            "active_apps": apps}


def evaluate_infra(spark: Optional[Mapping], spark_error: Optional[str], now: datetime,
                   max_app_hours: float = 3.0) -> List[Alert]:
    if spark is None:
        return [Alert("spark_unreachable", HIGH, "Spark master unreachable",
                      f"{spark_error or 'no answer'}\nIs spark-master up? (docker compose ps)")]
    alerts: List[Alert] = []
    if spark["alive_workers"] < 1:
        alerts.append(Alert("spark_no_workers", HIGH, "Spark has no alive workers",
                            "The master is up but no worker is registered, so every Spark job will wait "
                            "forever. Check `docker compose logs spark-worker`."))
    stuck = [a for a in spark["active_apps"]
             if a["started"] is not None and now - a["started"] > timedelta(hours=max_app_hours)]
    if stuck:
        lines = [f"  {a['name']} ({a['id']}), running since {a['started']:%Y-%m-%d %H:%M} UTC" for a in stuck]
        alerts.append(Alert("spark_long_running_app", MEDIUM,
                            f"{len(stuck)} Spark application(s) running for over {max_app_hours:g} h",
                            "\n".join(lines) + "\nA hung job holds cluster cores and blocks the pipeline. "
                            "Kill it from the master UI if it is not a backfill you started."))
    return alerts


# ---------------------------------------------------------------------------
# Iceberg table health
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class IcebergHealthSettings:
    max_snapshots: int = 300            # retention keeps ~3 days; a 15-minute cycle makes ~300 in 3 days
    max_data_files: int = 5000


def evaluate_iceberg_health(meta_by_table: Mapping[str, Optional[TableMeta]],
                            settings: IcebergHealthSettings = IcebergHealthSettings()) -> List[Alert]:
    lines = []
    for table in sorted(meta_by_table):
        meta = meta_by_table[table]
        if meta is None:
            continue
        if len(meta.snapshots) > settings.max_snapshots:
            lines.append(f"{table}: {len(meta.snapshots)} snapshots (limit {settings.max_snapshots})")
        if meta.total_data_files is not None and meta.total_data_files > settings.max_data_files:
            lines.append(f"{table}: {meta.total_data_files} data files (limit {settings.max_data_files})")
    if not lines:
        return []
    return [Alert("iceberg_health", MEDIUM, "Iceberg tables need maintenance",
                  "\n".join(lines) + "\n\nThe daily gdelt_maintenance_daily job compacts and expires "
                  "snapshots. Is its schedule switched on, and did the last run succeed?")]


# ---------------------------------------------------------------------------
# Putting it together
# ---------------------------------------------------------------------------
def run_extra_checks(now: datetime, catalog_uri: str, spark_ui: str, *,
                     tables: Optional[Sequence[str]] = None,
                     fetch_meta: Callable[[str, str], Optional[TableMeta]] = fetch_table_meta,
                     fetch_spark: Callable[[str], dict] = fetch_spark_status,
                     volume: VolumeSettings = VolumeSettings(),
                     iceberg: IcebergHealthSettings = IcebergHealthSettings()) -> List[Alert]:
    tables = list(tables or DEFAULT_STALE_MINUTES)
    metas: Dict[str, Optional[TableMeta]] = {}
    try:
        for table in tables:
            metas[table] = fetch_meta(catalog_uri, table)
    except Exception:  # noqa: BLE001 - "catalog unreachable" is already alerted by run_health_checks
        metas = {}

    alerts = evaluate_volume({t: m for t, m in metas.items() if t in BRONZE_TABLES}, now, volume)
    alerts += evaluate_iceberg_health(metas, iceberg)

    try:
        spark, error = fetch_spark(spark_ui), None
    except Exception as exc:  # noqa: BLE001
        spark, error = None, f"{type(exc).__name__}: {exc}"
    alerts += evaluate_infra(spark, error, now)
    return alerts
