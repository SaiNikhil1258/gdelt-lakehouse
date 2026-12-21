"""Guards on dagster/dagster.yaml, the instance config baked into the image."""
from pathlib import Path

import yaml

from gdelt_pipeline import maintenance, verification

CONFIG = yaml.safe_load((Path(__file__).resolve().parent.parent / "dagster" / "dagster.yaml").read_text())
ENV_VARS = CONFIG["run_launcher"]["config"]["env_vars"]


def test_tunables_are_passed_as_name_value_pairs_never_bare_names():
    """A bare NAME that is not set in the launching container makes dagster-docker raise
    ('Tried to load environment variable ... but it was not set'), which stops every run."""
    tunables = [v for v in ENV_VARS if v.split("=")[0].startswith(("VERIFY_", "MAINT_"))]
    assert len(tunables) == 9
    assert all("=" in v for v in tunables), tunables


def test_the_values_in_the_yaml_are_the_ones_the_code_treats_as_defaults():
    env = dict(v.split("=", 1) for v in ENV_VARS if "=" in v)
    assert maintenance.Settings.from_env(env) == maintenance.Settings()
    assert verification.verification_settings(env) == verification.verification_settings({})


def test_orphan_cleanup_ships_switched_off():
    assert "MAINT_REMOVE_ORPHANS=false" in ENV_VARS


def test_the_three_day_window_ships_enabled_with_short_snapshot_retention():
    assert "MAINT_RETENTION_DAYS=3" in ENV_VARS
    assert "MAINT_SNAPSHOT_RETAIN_DAYS=1" in ENV_VARS
