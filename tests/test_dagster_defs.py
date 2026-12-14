"""Guards that the Dagster code location still loads and is wired the way we expect."""
from dagster import AssetKey

from gdelt_pipeline.definitions import defs

EXPECTED_ASSETS = {
    "bronze_events", "bronze_mentions", "bronze_gkg",
    "silver_events_india", "silver_mentions_enriched",
    "gold_bilateral_sentiment", "gold_state_conflict", "gold_mention_counts",
}


def repo():
    return defs.get_repository_def()


def test_all_assets_are_registered():
    keys = {k.to_user_string() for k in repo().asset_graph.all_asset_keys}
    assert keys == EXPECTED_ASSETS


def test_jobs_schedule_and_sensors_are_registered():
    r = repo()
    assert {"gdelt_main_cycle", "gdelt_gkg_ingest", "gdelt_verify_daily",
            "gdelt_maintenance_daily"} <= set(r.job_names)
    assert {s.cron_schedule for s in r.schedule_defs} == {"*/15 * * * *", "11 2 * * *", "41 3 * * *"}
    assert {"gkg_availability_sensor", "gdelt_health_sensor"} <= {s.name for s in r.sensor_defs}


def test_health_sensor_runs_by_default_and_not_too_often():
    sensor = repo().get_sensor_def("gdelt_health_sensor")
    assert sensor.default_status.value == "RUNNING"
    assert sensor.minimum_interval_seconds >= 60


def test_mentions_and_gold_counts_are_driven_by_automation_conditions():
    graph = repo().asset_graph
    for name in ("silver_mentions_enriched", "gold_mention_counts"):
        assert graph.get(AssetKey(name)).automation_condition is not None, name


def test_main_job_does_not_include_the_automation_driven_assets():
    job = repo().get_job("gdelt_main_cycle")
    selected = {k.to_user_string() for k in job.asset_layer.executable_asset_keys}
    assert selected == {"bronze_events", "bronze_mentions", "silver_events_india",
                        "gold_bilateral_sentiment", "gold_state_conflict"}


def test_every_job_builds():
    """Adding something that breaks a job (an asset check that cannot be subset did exactly
    this) only shows up when the job is built, not when the definitions are imported."""
    r = repo()
    for name in r.job_names:
        r.get_job(name)


def test_the_runs_automation_launches_for_one_asset_still_build():
    """AutomationCondition.on_cron launches silver_mentions_enriched and gold_mention_counts on
    their own, as a subset of the implicit asset job. Anything attached to those assets (checks,
    for example) has to survive being run in that subset."""
    implicit = repo().get_job("__ASSET_JOB")
    for name in ("silver_mentions_enriched", "gold_mention_counts", "bronze_events"):
        implicit.get_subset(asset_selection={AssetKey(name)})
