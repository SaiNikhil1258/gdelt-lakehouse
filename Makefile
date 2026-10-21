.PHONY: up down logs reset restart-code recreate-code install-dev test lint smoke verify alert-test health maintenance-plan monitoring-up monitoring-down metrics deploy deploy-dry-run

# Date range for `make verify`: yesterday (UTC) unless you pass START=YYYYMMDD END=YYYYMMDD
START ?= $(shell date -u -d yesterday +%Y%m%d)
END   ?= $(START)

up:
	docker compose up --build -d
down:
	docker compose down
logs:
	docker compose logs -f
reset:
	docker compose down -v   # WARNING: wipes MinIO, Iceberg catalog, and Dagster volumes
restart-code:
	docker compose restart dagster-user-code   # fast dev loop, no rebuild; does NOT pick up .env changes
recreate-code:
	docker compose up -d --force-recreate dagster-user-code   # use after editing .env (e.g. SMTP settings)

install-dev:
	uv pip install -r requirements-dev.txt

test:
	pytest -q

lint:
	ruff check --select E9,F63,F7,F82,F811,F541,E711,E712,E722,E741,B006 .
	shellcheck --severity=error scripts/*.sh

# Runs against the REAL lakehouse, read-only: the same acceptance checks the daily Dagster job runs.
#   make verify                              yesterday
#   make verify START=20261001 END=20261020  a range
verify:
	docker compose exec -T spark-master spark-submit --master spark://spark-master:7077 /opt/jobs/verify_all.py --start-date $(START) --end-date $(END) < /dev/null

# Throw-away stack only: writes fake rows (see the warning in the script).
smoke:
	I_AM_ON_A_THROWAWAY_STACK=yes bash scripts/ci_pipeline_smoke.sh

# Sends one real test message through every configured alert channel.
alert-test:
	docker compose exec dagster-user-code python -c "from gdelt_pipeline import monitoring as m; print(m.notify('Test alert', 'If you can read this, alerts work.', m.NotifierConfig.from_env(), severity='high') or 'NO CHANNEL CONFIGURED')"

# What the alert sensor sees right now (freshness, missing files, latest runs). Sends nothing.
health:
	docker compose exec -T dagster-user-code python -m gdelt_pipeline.health_cli

# The Iceberg maintenance statements that would run. Prints them, touches nothing.
maintenance-plan:
	docker compose exec -T dagster-user-code python -m gdelt_pipeline.maintenance

# Prometheus + Grafana + exporter (Grafana http://localhost:3001, Prometheus http://localhost:9090).
monitoring-up:
	docker compose -f docker-compose.yml -f docker-compose.monitoring.yml up -d --build
monitoring-down:
	docker compose -f docker-compose.yml -f docker-compose.monitoring.yml stop gdelt-exporter prometheus grafana
# The raw metrics the exporter serves right now.
metrics:
	curl -sf http://localhost:9108/metrics

# Deploy the current commit to the local stack: tests, build, health check, rollback on failure.
#   make deploy                  as is        make deploy REF=origin/main   fast-forward first
deploy:
	bash scripts/deploy.sh --with-monitoring $(if $(REF),--ref $(REF),)
deploy-dry-run:
	bash scripts/deploy.sh --dry-run --skip-tests --with-monitoring
