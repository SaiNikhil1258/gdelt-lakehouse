#!/usr/bin/env bash
# Deploy the current checkout to the local Docker stack, check that it is healthy, and go back to
# the previous version if it is not.
#
#   bash scripts/deploy.sh                  deploy HEAD of the checkout as it is
#   bash scripts/deploy.sh --ref origin/main    fetch, fast-forward to that ref, then deploy
#   bash scripts/deploy.sh --with-monitoring    also (re)start Prometheus + Grafana
#   bash scripts/deploy.sh --skip-tests         skip lint + unit tests before building
#   bash scripts/deploy.sh --dry-run            print what would happen, change nothing
#   bash scripts/deploy.sh --force              deploy even if a backfill is running
#
# Environment:
#   DEPLOY_COMPOSE_EXTRA="ci/docker-compose.ci.yml"   extra compose files layered after the others
#                                                     (the source-built MinIO, while Docker Hub has none)
#   DEPLOY_WAIT_SECONDS=300                           how long to wait for the stack to become healthy
#
# What it does, in order:
#   1. refuses to run on a dirty working tree (so a rollback can never lose uncommitted work)
#      and while a backfill Spark application is running (a rebuild would kill it half-way)
#   2. optional: fast-forwards to --ref (never a merge, never a force) and checks HEAD is
#      exactly that ref afterwards
#   3. lint + unit tests (unless --skip-tests)
#   4. remembers the running commit, builds and starts the stack: docker compose up -d --build
#   5. waits until the catalog answers, a Spark worker is registered, the Dagster UI answers and
#      the code location loads
#   6. on any failure: checks out the remembered commit, rebuilds and starts it, exits 1
# Data (MinIO, Postgres volumes) is never touched. Logs: logs/deploy_<time>/
#
# Everything below is inside functions and the script ends with `main "$@"; exit $?`. Bash reads a
# script while it runs, so a plain top-level script that `git merge`s a new version of ITSELF
# half-way through can carry on with a mix of old and new lines. Parsing main() completely
# before running it avoids that.
set -uo pipefail

SPARK_UI="${SPARK_MASTER_UI:-http://localhost:8080}"
BACKFILL_APP="gdelt-backfill-ingest"       # appName in spark/jobs/backfill_ingest.py

# Absolute path, resolved before main() does `cd`, so --help and the cd below work however the
# script was called (relative path, symlink, from another directory).
SCRIPT_PATH="$(readlink -f "${BASH_SOURCE[0]}")"

usage() { sed -n '2,/^set -/{/^set -/!p}' "$SCRIPT_PATH"; }

step() { printf '\n=== %s ===\n' "$1"; }
compose() { docker compose "${FILES[@]}" "$@"; }
run() { if [[ $DRY -eq 1 ]]; then echo "[dry-run] $*"; else "$@"; fi; }

# 0 (true) when a backfill Spark application is running. An unreachable master (stack down, first
# deploy) counts as "no backfill".
backfill_running() {
  curl -sf --max-time 5 "$SPARK_UI/json/" 2> /dev/null \
    | python3 -c '
import json, sys
apps = json.load(sys.stdin).get("activeapps", [])
sys.exit(0 if any(a.get("name") == sys.argv[1] for a in apps) else 1)' "$BACKFILL_APP" 2> /dev/null
}

# wait_healthy: 0 when the stack is usable, 1 after WAIT_SECONDS
wait_healthy() {
  local deadline=$((SECONDS + WAIT_SECONDS)) workers
  while [[ $SECONDS -lt $deadline ]]; do
    workers=$(curl -sf http://localhost:8080/json/ 2> /dev/null \
      | python3 -c 'import json,sys; w=json.load(sys.stdin)["aliveworkers"]; print(w if isinstance(w,int) else len(w))' 2> /dev/null || echo 0)
    if curl -sf http://localhost:8181/v1/config > /dev/null \
      && [[ "$workers" -ge 1 ]] \
      && curl -sf http://localhost:3000/server_info > /dev/null \
      && compose exec -T dagster-user-code python -W ignore -c \
        "from gdelt_pipeline.definitions import defs; defs.get_repository_def()" > /dev/null 2>&1; then
      return 0
    fi
    sleep 10
  done
  return 1
}

main() {
  cd "$(dirname "$SCRIPT_PATH")/.." || exit 1

  REF=""; WITH_MON=0; SKIP_TESTS=0; DRY=0; FORCE=0
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --ref) REF="${2:?--ref needs a value}"; shift 2 ;;
      --with-monitoring) WITH_MON=1; shift ;;
      --skip-tests) SKIP_TESTS=1; shift ;;
      --dry-run) DRY=1; shift ;;
      --force) FORCE=1; shift ;;
      -h|--help) usage; exit 0 ;;
      *) echo "unknown option: $1"; exit 2 ;;
    esac
  done

  LOGDIR="logs/deploy_$(date +%Y%m%d_%H%M%S)"
  WAIT_SECONDS="${DEPLOY_WAIT_SECONDS:-300}"
  FILES=(-f docker-compose.yml)
  [[ $WITH_MON -eq 1 ]] && FILES+=(-f docker-compose.monitoring.yml)
  # Extra compose files layered last (space-separated, relative to the repo root).
  local extra
  for extra in ${DEPLOY_COMPOSE_EXTRA:-}; do
    [[ -f "$extra" ]] || { echo "FAIL: DEPLOY_COMPOSE_EXTRA file not found: $extra"; exit 1; }
    FILES+=(-f "$extra")
  done

  step "Preflight"
  git rev-parse --is-inside-work-tree > /dev/null 2>&1 || { echo "FAIL: not a git checkout"; exit 1; }
  if [[ -n "$(git status --porcelain --untracked-files=no)" ]]; then
    echo "FAIL: uncommitted changes in tracked files. Commit or stash them first."; exit 1
  fi
  [[ -f .env ]] || { echo "FAIL: .env is missing (copy ci/ci.env or create it)"; exit 1; }
  if [[ $FORCE -eq 0 ]] && backfill_running; then
    echo "FAIL: a backfill Spark application ($BACKFILL_APP) is running. Rebuilding the stack would"
    echo "      kill it half-way. Wait for it, or pass --force."
    exit 1
  fi
  PREVIOUS="$(git rev-parse HEAD)"
  echo "running commit: $PREVIOUS"
  mkdir -p "$LOGDIR"

  if [[ -n "$REF" ]]; then
    step "Fast-forward to $REF"
    run git fetch --quiet origin || { echo "FAIL: git fetch"; exit 1; }
    run git merge --ff-only "$REF" || { echo "FAIL: $REF is not a fast-forward of HEAD"; exit 1; }
    if [[ $DRY -eq 0 ]]; then
      # `merge --ff-only` also succeeds as "already up to date" when REF is an OLDER commit than HEAD,
      # which would deploy something other than what was asked for.
      WANTED="$(git rev-parse --verify --quiet "$REF^{commit}")" || { echo "FAIL: cannot resolve $REF"; exit 1; }
      if [[ "$(git rev-parse HEAD)" != "$WANTED" ]]; then
        echo "FAIL: HEAD is $(git rev-parse --short HEAD) but $REF is $(git rev-parse --short "$WANTED")."
        echo "      HEAD is ahead of (or diverged from) $REF; refusing to deploy a different commit."
        exit 1
      fi
    fi
  fi
  TARGET="$(git rev-parse HEAD)"
  echo "deploying commit: $TARGET"

  if [[ $SKIP_TESTS -eq 0 ]]; then
    step "Lint and unit tests"
    if ! run make lint test > "$LOGDIR/tests.log" 2>&1; then
      tail -n 25 "$LOGDIR/tests.log" | cut -c1-200
      echo "FAIL: tests failed, nothing was deployed. Log: $LOGDIR/tests.log"
      [[ "$TARGET" != "$PREVIOUS" ]] && git reset --hard --quiet "$PREVIOUS" && echo "checkout restored to $PREVIOUS"
      exit 1
    fi
    echo "ok"
  fi

  step "Build and start"
  if [[ $DRY -eq 1 ]]; then
    echo "[dry-run] docker compose ${FILES[*]} up -d --build"
    echo "[dry-run] wait up to ${WAIT_SECONDS}s for catalog, Spark worker, Dagster UI, code location"
    echo "DRY RUN: nothing changed."
    exit 0
  fi
  if compose up -d --build > "$LOGDIR/up.log" 2>&1 && { step "Waiting for the stack to be healthy"; wait_healthy; }; then
    step "Post-deploy health report"
    compose exec -T dagster-user-code python -m gdelt_pipeline.health_cli 2>&1 | tee "$LOGDIR/health.log" | cut -c1-200
    printf '\nDEPLOY OK: %s (was %s). Logs in %s\n' "$TARGET" "$PREVIOUS" "$LOGDIR"
    exit 0
  fi

  step "FAILED: rolling back to $PREVIOUS"
  tail -n 15 "$LOGDIR/up.log" | cut -c1-200
  compose ps -a > "$LOGDIR/ps_failed.log" 2>&1
  compose logs --no-color --tail=100 > "$LOGDIR/logs_failed.log" 2>&1
  if [[ "$TARGET" == "$PREVIOUS" ]]; then
    echo "The failing version is the one that was already deployed; there is nothing older to roll back to."
    echo "See $LOGDIR/logs_failed.log"
    exit 1
  fi
  git reset --hard --quiet "$PREVIOUS"
  if compose up -d --build > "$LOGDIR/rollback.log" 2>&1 && wait_healthy; then
    echo "ROLLED BACK to $PREVIOUS and it is healthy. The failed version was $TARGET."
  else
    echo "ROLLBACK ALSO FAILED. Stack state is unknown: see $LOGDIR and run 'docker compose ps -a'."
  fi
  echo "Failure details: $LOGDIR/logs_failed.log"
  exit 1
}

main "$@"
exit $?
