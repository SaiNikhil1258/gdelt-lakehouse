"""Prometheus exporter for the lakehouse (service `gdelt-exporter`, port 9108).

    python -m gdelt_pipeline.metrics_exporter

Reads the same sources as the alert sensor (Iceberg REST catalog metadata, the landing bucket
listing, the Spark master's JSON status) with plain HTTP/S3 calls, and renders them in the
Prometheus text format. No Spark job is started. Results are cached for CACHE_SECONDS so that a
fast scrape interval, or several people opening Grafana, do not hammer the catalog and MinIO.

A source that cannot be read does not break the endpoint: its metrics are left out and
gdelt_exporter_source_up{source="..."} is 0, which is what the Grafana panels and any Prometheus
alert rule should look at.
"""
from __future__ import annotations

import os
import sys
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from . import health_extras as ex
from . import monitoring as mon

UTC = timezone.utc
CACHE_SECONDS = 30


# ---------------------------------------------------------------------------
# Prometheus text format
# ---------------------------------------------------------------------------
def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


class Metrics:
    """Collects samples and renders them: one HELP/TYPE header per metric name."""

    def __init__(self):
        self._help: Dict[str, Tuple[str, str]] = {}
        self._samples: Dict[str, List[Tuple[Mapping[str, str], float]]] = {}

    def add(self, name: str, help_text: str, value: float, labels: Optional[Mapping[str, str]] = None,
            kind: str = "gauge"):
        self._help.setdefault(name, (help_text, kind))
        self._samples.setdefault(name, []).append((labels or {}, float(value)))

    def render(self) -> str:
        lines: List[str] = []
        for name in sorted(self._samples):
            help_text, kind = self._help[name]
            lines += [f"# HELP {name} {help_text}", f"# TYPE {name} {kind}"]
            for labels, value in self._samples[name]:
                label_text = ""
                if labels:
                    label_text = "{" + ",".join(f'{k}="{_escape(str(v))}"' for k, v in sorted(labels.items())) + "}"
                lines.append(f"{name}{label_text} {value:g}")
        return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# Collection
# ---------------------------------------------------------------------------
def collect(now: datetime, *, tables: Sequence[str],
            fetch_meta: Callable[[str], Optional[ex.TableMeta]],
            list_missing: Callable[[], Mapping[str, Sequence[str]]],
            fetch_spark: Callable[[], dict]) -> Metrics:
    m = Metrics()

    try:
        for table in tables:
            meta = fetch_meta(table)
            labels = {"table": table}
            if meta is None:
                m.add("gdelt_table_exists", "1 if the table is registered in the catalog.", 0, labels)
                continue
            m.add("gdelt_table_exists", "1 if the table is registered in the catalog.", 1, labels)
            m.add("gdelt_table_snapshots", "Number of snapshots kept for the table.", len(meta.snapshots), labels)
            if meta.last_snapshot is not None:
                m.add("gdelt_table_last_snapshot_age_seconds", "Seconds since the table's newest snapshot.",
                      max((now - meta.last_snapshot).total_seconds(), 0), labels)
            appends = [s for s in meta.snapshots if s.operation == "append" and s.added_records is not None]
            if appends:
                m.add("gdelt_table_last_append_rows", "Rows written by the table's newest append.",
                      appends[-1].added_records, labels)
            for name, value, help_text in (
                ("gdelt_table_rows", meta.total_records, "Total rows in the table."),
                ("gdelt_table_data_files", meta.total_data_files, "Data files in the current snapshot."),
                ("gdelt_table_size_bytes", meta.total_size_bytes, "Total size of the current data files."),
            ):
                if value is not None:
                    m.add(name, help_text, value, labels)
        m.add("gdelt_exporter_source_up", "1 if the source could be read on this scrape.", 1, {"source": "catalog"})
    except Exception:  # noqa: BLE001
        m.add("gdelt_exporter_source_up", "1 if the source could be read on this scrape.", 0, {"source": "catalog"})

    try:
        for stream, slots in list_missing().items():
            m.add("gdelt_landing_missing_slots", "15-minute landing files missing in the look-back window.",
                  len(slots), {"stream": stream})
        m.add("gdelt_exporter_source_up", "1 if the source could be read on this scrape.", 1, {"source": "landing"})
    except Exception:  # noqa: BLE001
        m.add("gdelt_exporter_source_up", "1 if the source could be read on this scrape.", 0, {"source": "landing"})

    try:
        spark = fetch_spark()
        m.add("gdelt_spark_alive_workers", "Workers registered with the Spark master.", spark["alive_workers"])
        m.add("gdelt_spark_cores", "Total cores in the cluster.", spark["cores"])
        m.add("gdelt_spark_cores_used", "Cores currently in use.", spark["cores_used"])
        m.add("gdelt_spark_active_apps", "Running Spark applications.", len(spark["active_apps"]))
        ages = [(now - a["started"]).total_seconds() for a in spark["active_apps"] if a["started"]]
        m.add("gdelt_spark_oldest_app_age_seconds", "Age of the longest-running Spark application (0 if none).",
              max(ages) if ages else 0)
        m.add("gdelt_exporter_source_up", "1 if the source could be read on this scrape.", 1, {"source": "spark"})
    except Exception:  # noqa: BLE001
        m.add("gdelt_exporter_source_up", "1 if the source could be read on this scrape.", 0, {"source": "spark"})

    m.add("gdelt_exporter_last_scrape_timestamp_seconds", "Unix time of this collection.", now.timestamp())
    return m


class CachedCollector:
    def __init__(self, collect_fn: Callable[[datetime], Metrics], ttl: float = CACHE_SECONDS,
                 clock: Callable[[], float] = time.monotonic):
        self._collect, self._ttl, self._clock = collect_fn, ttl, clock
        self._lock = threading.Lock()
        self._text: Optional[str] = None
        self._at = 0.0

    def text(self) -> str:
        with self._lock:
            if self._text is None or self._clock() - self._at >= self._ttl:
                self._text = self._collect(datetime.now(UTC)).render()
                self._at = self._clock()
            return self._text


def make_handler(collector: CachedCollector):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802 - http.server API
            if self.path.split("?")[0] == "/metrics":
                body = collector.text().encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            elif self.path == "/healthz":
                body = b"ok\n"
                self.send_response(200)
            else:
                body = b"not found\n"
                self.send_response(404)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):  # keep container logs quiet
            pass

    return Handler


def build_collector(env: Optional[Mapping[str, str]] = None) -> CachedCollector:
    env = os.environ if env is None else env
    from .gdelt_fetch import s3_client  # imported here so tests of this module need no boto3 config

    settings = mon.Settings.from_env(env)
    catalog_uri = env["CATALOG_URI"]
    spark_ui = env.get("SPARK_MASTER_UI", "http://spark-master:8080")
    s3 = s3_client()

    def list_missing(now: datetime) -> Mapping[str, Sequence[str]]:
        expected = mon.expected_slots(now, settings.gap_lookback_hours, settings.gap_grace_minutes)
        days = sorted({slot[:8] for slot in expected})
        present = {s: mon.list_landing_slots(s3, settings.landing_bucket, s, days) for s in mon.STREAMS}
        return mon.missing_by_stream(present, expected, settings.ignore_slots)

    def collect_now(now: datetime) -> Metrics:
        return collect(
            now, tables=list(mon.DEFAULT_STALE_MINUTES),
            fetch_meta=lambda t: ex.fetch_table_meta(catalog_uri, t),
            list_missing=lambda: list_missing(now),
            fetch_spark=lambda: ex.fetch_spark_status(spark_ui),
        )

    return CachedCollector(collect_now)


def main() -> int:
    port = int(os.environ.get("EXPORTER_PORT", "9108"))
    server = ThreadingHTTPServer(("0.0.0.0", port), make_handler(build_collector()))
    print(f"gdelt exporter listening on :{port}/metrics", flush=True)
    server.serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
