#!/usr/bin/env python3
"""Fire every alert type through the REAL alert logic and the REAL Slack/email channels,
using fake inputs. Run it inside the dagster-user-code container.

It calls run_tick() (the same function the health sensor uses) with a fake clock and fake
table ages / landing slots / run results, so:
  * nothing in Iceberg, MinIO or Dagster is touched or changed,
  * the real sensor's cursor (cooldown state) is not touched,
  * every message in Slack is tagged [SIM].

Usage (inside the container):
    python simulate_alerts.py all            # every scenario
    python simulate_alerts.py stale gap      # chosen scenarios
    python simulate_alerts.py all --dry      # same checks, but send nothing

Scenarios: stale, outage, gap, runs, infra, delivery, digest
"""
import os
import sys
import time
from dataclasses import replace
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.getcwd())  # same import behaviour as `python -c` in `make alert-test`

from gdelt_pipeline import monitoring as mon  # noqa: E402
from gdelt_pipeline.alert_sensor import run_tick  # noqa: E402

UTC = timezone.utc
ALL_TABLES = list(mon.DEFAULT_STALE_MINUTES)


class Sim:
    def __init__(self, notifier, dry):
        self.settings = replace(mon.Settings.from_env(), digest_hour_utc=24)  # 24 = digest off
        self.notifier = notifier
        self.dry = dry
        self.cursor = None
        self.now = datetime.now(UTC)
        self.stale = set()
        self.catalog_down = False
        self.minio_down = False
        self.hidden = {}
        self.runs = {}
        self.failures = 0

    def hide_slots(self, stream, count=3):
        s = self.settings
        expected = mon.expected_slots(self.now, s.gap_lookback_hours, s.gap_grace_minutes)
        self.hidden[stream] = expected[-(count + 3):-3]

    def run(self, job, status, ended_ago=timedelta(minutes=1)):
        self.runs[job] = mon.RunInfo(job_name=job, run_id=f"sim-{job}-{int(time.time())}",
                                     status=status, ended_at=self.now - ended_ago)

    def step(self, label, expect, minutes=5):
        self.now += timedelta(minutes=minutes)
        s = self.settings
        sent, pings = [], []

        def fetch_updated(table):
            if self.catalog_down:
                raise ConnectionError("simulated: iceberg-rest unreachable")
            return self.now - timedelta(minutes=300 if table in self.stale else 2)

        def list_slots(stream, days):
            if self.minio_down:
                raise ConnectionError("simulated: minio unreachable")
            everything = set(mon.expected_slots(self.now, s.gap_lookback_hours, s.gap_grace_minutes))
            return everything - set(self.hidden.get(stream, ()))

        def notify_fn(subject, body, cfg, severity=None):
            sent.append(subject)
            if not self.dry:
                time.sleep(1.2)  # stay under Slack's webhook rate limit
            return mon.notify(f"[SIM] {subject}", body, cfg, severity=severity)

        self.cursor, summary = run_tick(
            self.cursor, self.now, s, self.notifier,
            fetch_updated=fetch_updated, list_slots=list_slots, runs=dict(self.runs),
            heartbeat_url="sim://heartbeat", notify_fn=notify_fn,
            ping_fn=lambda url, ok: pings.append(ok),
        )
        ok = len(sent) == len(expect) and all(any(e in subj for subj in sent) for e in expect)
        self.failures += 0 if ok else 1
        beat = "n/a" if not pings else ("ok" if pings[-1] else "FAIL ping")
        print(f"  {'PASS' if ok else 'FAIL'}  {label}")
        print(f"        sent: {sent or 'nothing'}   heartbeat: {beat}")
        if not ok:
            print(f"        expected: {expect or 'nothing'}")
        print(f"        {summary}")


# --------------------------------------------------------------------------- scenarios
def sc_stale(sim):
    sim.step("healthy baseline", [])
    sim.stale = {"bronze.events", "bronze.mentions"}
    sim.step("bronze stops being written -> HIGH alert", ["Bronze data is stale"])
    sim.step("5 min later, same problem -> cooldown, no repeat", [])
    sim.step("6 h later, still broken -> re-sent", ["Bronze data is stale"], minutes=361)
    sim.stale = set()
    sim.step("data flows again -> RESOLVED", ["RESOLVED: Bronze data is stale"])
    sim.step("quiet afterwards", [])


def sc_outage(sim):
    sim.step("healthy baseline", [])
    sim.stale = set(ALL_TABLES)
    sim.step("everything stale -> one alert per layer, not 8",
             ["Bronze data is stale", "Silver data is stale", "Gold data is stale"])
    sim.stale = set()
    sim.step("recovery -> 3 RESOLVED",
             ["RESOLVED: Bronze", "RESOLVED: Silver", "RESOLVED: Gold"])


def sc_gap(sim):
    sim.step("healthy baseline", [])
    sim.hide_slots("mentions", 3)
    sim.step("3 mentions files missing from the landing bucket", ["3 missing mentions slot(s)"])
    sim.hidden = {}
    sim.step("files filled in -> RESOLVED", ["RESOLVED: 3 missing mentions slot(s)"])


def sc_runs(sim):
    sim.run("gdelt_main_cycle", "SUCCESS")
    sim.step("latest run succeeded", [])
    sim.run("gdelt_main_cycle", "FAILURE")
    sim.step("latest run failed -> HIGH alert", ["Run failed: gdelt_main_cycle"])
    sim.run("gdelt_main_cycle", "SUCCESS")
    sim.step("a later run succeeded -> RESOLVED", ["RESOLVED: Run failed: gdelt_main_cycle"])
    sim.run("gdelt_verify_daily", "FAILURE", ended_ago=timedelta(hours=30))
    sim.step("30 h old failure is ignored (retired jobs must not alert forever)", [])


def sc_infra(sim):
    sim.step("healthy baseline", [])
    sim.catalog_down = True
    sim.step("iceberg-rest unreachable", ["Iceberg catalog unreachable"])
    sim.catalog_down = False
    sim.step("catalog back -> RESOLVED", ["RESOLVED: Iceberg catalog unreachable"])
    sim.minio_down = True
    sim.step("minio unreachable", ["Landing bucket unreachable"])
    sim.minio_down = False
    sim.step("minio back -> RESOLVED", ["RESOLVED: Landing bucket unreachable"])


def sc_delivery(sim):
    real = sim.notifier
    sim.notifier = mon.NotifierConfig(slack_webhook="http://127.0.0.1:9/dead-hook")
    sim.stale = {"bronze.events"}
    sim.step("alert raised but the channel is dead -> attempted", ["Bronze data is stale"])
    sim.step("next tick: delivery failed before, so it is retried", ["Bronze data is stale"])
    sim.notifier = real
    sim.step("channel works again -> delivered", ["Bronze data is stale"])
    sim.step("delivered, so now the cooldown applies", [])
    sim.stale = set()
    sim.step("cleanup -> RESOLVED", ["RESOLVED: Bronze data is stale"])


def sc_digest(sim):
    sim.settings = replace(sim.settings, digest_hour_utc=(sim.now + timedelta(minutes=5)).hour)
    sim.step("digest hour reached -> one digest", ["Daily digest: all OK"])
    sim.step("same day again -> no second digest", [])


SCENARIOS = {"stale": sc_stale, "outage": sc_outage, "gap": sc_gap, "runs": sc_runs,
             "infra": sc_infra, "delivery": sc_delivery, "digest": sc_digest}


def main(argv):
    dry = "--dry" in argv
    names = [a for a in argv if not a.startswith("--")] or ["all"]
    if names == ["all"]:
        names = list(SCENARIOS)
    unknown = [n for n in names if n not in SCENARIOS]
    if unknown:
        sys.exit(f"unknown scenario(s): {unknown}. choose from: {', '.join(SCENARIOS)} or all")

    real = mon.NotifierConfig.from_env()
    notifier = mon.NotifierConfig() if dry else real
    channels = [n for n, on in (("email", notifier.email_enabled), ("slack", notifier.slack_enabled)) if on]
    print(f"channels: {', '.join(channels) or 'NONE (dry run or nothing configured)'}")
    if not dry and not channels:
        sys.exit("No alert channel is configured in this container (SLACK_WEBHOOK_URL empty?).")

    failures = 0
    for name in names:
        print(f"\n=== {name} ===")
        sim = Sim(notifier, dry)
        SCENARIOS[name](sim)
        failures += sim.failures

    print(f"\n{'ALL STEPS PASSED' if not failures else f'{failures} STEP(S) FAILED'}")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main(sys.argv[1:])