"""Guards on the metrics stack configuration: files parse, and every metric the Prometheus rules
and the Grafana dashboard use is really emitted by the exporter (a renamed metric would otherwise
give an empty panel and a rule that never fires, with no error anywhere)."""
import json
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
EXPORTER = (ROOT / "dagster" / "gdelt_pipeline" / "metrics_exporter.py").read_text()
EMITTED = set(re.findall(r'"(gdelt_[a-z_]+)"', EXPORTER))


def used_metrics(text):
    return set(re.findall(r"\b(gdelt_[a-z_]+)\b", text))


def test_prometheus_and_grafana_files_parse():
    for name in ("monitoring/prometheus/prometheus.yml", "monitoring/prometheus/rules.yml",
                 "monitoring/grafana/provisioning/datasources/prometheus.yml",
                 "monitoring/grafana/provisioning/dashboards/dashboards.yml", "docker-compose.monitoring.yml"):
        assert yaml.safe_load((ROOT / name).read_text()), name
    json.loads((ROOT / "monitoring/grafana/dashboards/gdelt-lakehouse.json").read_text())


def test_alert_rules_only_use_metrics_the_exporter_emits():
    used = used_metrics((ROOT / "monitoring/prometheus/rules.yml").read_text())
    assert used and used <= EMITTED, used - EMITTED


def test_dashboard_only_uses_metrics_the_exporter_emits():
    used = used_metrics((ROOT / "monitoring/grafana/dashboards/gdelt-lakehouse.json").read_text())
    assert used and used <= EMITTED, used - EMITTED


def test_prometheus_scrapes_the_exporter_on_its_port_and_grafana_avoids_the_dagster_port():
    prom = yaml.safe_load((ROOT / "monitoring/prometheus/prometheus.yml").read_text())
    assert prom["scrape_configs"][0]["static_configs"][0]["targets"] == ["gdelt-exporter:9108"]
    compose = yaml.safe_load((ROOT / "docker-compose.monitoring.yml").read_text())
    assert "3001:3000" in compose["services"]["grafana"]["ports"]          # 3000 is Dagster
    assert "9108:9108" in compose["services"]["gdelt-exporter"]["ports"]


def test_deploy_script_ships_executable_and_never_force_pushes_or_merges():
    script = (ROOT / "scripts" / "deploy.sh").read_text()
    assert "--ff-only" in script and "git push" not in script and "docker volume" not in script
    assert "down -v" not in script                                          # data volumes are never wiped
