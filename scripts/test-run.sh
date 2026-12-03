#!/usr/bin/env bash
#
# test-run.sh
#
# End-to-end manual test harness for the tracer API.
#
# Each run:
#   1. Kills anything on port 8080 (k9 8080)
#   2. Starts the Java tracer app (schema.sql runs on boot -> fresh, empty DB).
#   3. Starts the emitter-trigger container (HTTP API on :8082, no emission yet).
#   4. POST /start -> emitter begins sending spans indefinitely.
#   5. Waits DURATION_SECS, then POST /stop -> emission halts.
#   6. POST /eviction/disable -> traces persist for querying.
#   7. You inspect GET /traces and GET /traces/{id} while the app stays up.
#
# The emitter image is built only when --rebuild is passed.
#
set -euo pipefail

# ---------------------------------------------------------------------------
# Configuration (override via env or flags)
# ---------------------------------------------------------------------------
APP_PORT="${APP_PORT:-8080}"
DURATION_SECS="${DURATION_SECS:-60}"
EVICTION_WINDOW_SECS="${EVICTION_WINDOW_SECS:-40}"
TRACE_LIMIT="${TRACE_LIMIT:-1000}"
REBUILD_EMITTER="${REBUILD_EMITTER:-false}"
JAVA_APP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
EMITTER_TARGET="http://host.docker.internal:${APP_PORT}"
EMITTER_HTTP="http://localhost:8082"
APP_LOG="/tmp/tracer-app.log"
APP_PID_FILE="/tmp/tracer-app.pid"

usage() {
  cat <<EOF
Usage: $0 [options]

Options:
  --duration SECS         How long the emitter runs (default: ${DURATION_SECS}s)
  --eviction-window SECS  Rolling eviction window in seconds (default: ${EVICTION_WINDOW_SECS}s)
  --port PORT             Tracer API port (default: ${APP_PORT})
  --limit N               Page size for GET /traces (default: ${TRACE_LIMIT})
  --rebuild               Rebuild the emitter image (default: ${REBUILD_EMITTER})
  --no-app                Don't start/stop the Java app (assume it's already running)
  --no-emitter            Don't start/stop the emitter (assume it's already running)
  --help                  Show this help

Env overrides: APP_PORT, DURATION_SECS, EVICTION_WINDOW_SECS, TRACE_LIMIT, REBUILD_EMITTER
EOF
}

START_APP=1
START_EMITTER=1

# ---------------------------------------------------------------------------
# Cleanup trap: stop emitter and disable eviction on any exit/signal
# ---------------------------------------------------------------------------
EMITTER_STARTED=false

cleanup() {
  log "Cleaning up: stopping emitter and disabling eviction..."

  # Stop emission if it was started
  if [[ "${EMITTER_STARTED}" == "true" ]]; then
    stop_emitter
    stop_emitter_container
  fi

  # Disable eviction so traces persist (app stays up)
  if command -v curl >/dev/null 2>&1; then
    local BASE="http://localhost:${APP_PORT}"
    if curl -sf "${BASE}/health" >/dev/null 2>&1; then
      DISABLE_RESP="$(curl -sf -X POST "${BASE}/eviction/disable" 2>/dev/null || echo "")"
      if [[ -n "${DISABLE_RESP}" ]]; then
        log "  ${DISABLE_RESP}"
      fi
    fi
  fi

  log "Cleanup done."
  exit 0
}

trap cleanup EXIT INT TERM

while [[ $# -gt 0 ]]; do
  case "$1" in
    --duration) DURATION_SECS="$2"; shift 2 ;;
    --eviction-window) EVICTION_WINDOW_SECS="$2"; shift 2 ;;
    --port)     APP_PORT="$2"; EMITTER_TARGET="http://host.docker.internal:${APP_PORT}"; shift 2 ;;
    --limit)    TRACE_LIMIT="$2"; shift 2 ;;
    --rebuild)  REBUILD_EMITTER="true"; shift ;;
    --no-app)   START_APP=0; shift ;;
    --no-emitter) START_EMITTER=0; shift ;;
    --help)     usage; exit 0 ;;
    *)          echo "Unknown option: $1" >&2; usage; exit 2 ;;
  esac
done

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
log() {
  echo "[$(date '+%H:%M:%S')] $*"
}

wait_for_health() {
  local url="$1"
  local attempts="${2:-60}"   # 60 * 0.5s = 30s max wait
  for i in $(seq 1 "${attempts}"); do
    if curl -sf "${url}/health" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  echo "ERROR: ${url}/health did not become healthy after ${attempts} attempts" >&2
  echo "---- Last 40 lines of app log ----" >&2
  tail -n 40 "${APP_LOG}" 2>/dev/null >&2 || true
  return 1
}

port_in_use() {
  local port="$1"
  curl -sf "http://localhost:${port}/health" >/dev/null 2>&1
}

ensure_postgres() {
  log "Checking PostgreSQL..."
  if docker compose ps --services 2>/dev/null | grep -q postgres; then
    if docker compose ps postgres 2>/dev/null | grep -q "healthy\|Up"; then
      log "  PostgreSQL is already running."
      return 0
    fi
  fi

  log "  PostgreSQL not running — starting with docker compose up -d postgres..."
  docker compose up -d postgres || {
    log "  ERROR: failed to start PostgreSQL." >&2
    return 1
  }

  log "  Waiting for PostgreSQL to become healthy..."
  for i in $(seq 1 60); do
    if docker compose ps postgres 2>/dev/null | grep -q "healthy"; then
      log "  PostgreSQL is healthy."
      return 0
    fi
    if [[ $((i % 10)) -eq 0 ]]; then
      log "  still waiting... (${i}/60)"
    fi
    sleep 1
  done
  log "  WARNING: PostgreSQL did not report healthy in time, but proceeding anyway."
}

stop_app() {
  if [[ -f "${APP_PID_FILE}" ]]; then
    local pid
    pid="$(cat "${APP_PID_FILE}")"
    if kill -0 "${pid}" 2>/dev/null; then
      log "Stopping tracer app (pid ${pid})..."
      kill "${pid}" 2>/dev/null || true
      wait "${pid}" 2>/dev/null || true
      log "Tracer app stopped."
    else
      log "Tracer app (pid ${pid}) was already gone."
    fi
    rm -f "${APP_PID_FILE}"
  fi
}

start_app() {
  stop_app
  ensure_postgres

  # Kill anything already on the app port (user's custom k9 script)
  log "Running k9 8080 to clear port ${APP_PORT}..."
  k9 8080 2>/dev/null || log "  k9 not available or port already free"

  # If something is already healthy on this port, don't start a second instance.
  if port_in_use "${APP_PORT}"; then
    log "Port ${APP_PORT} already responding — reusing existing app instance."
    return 0
  fi

  log "Starting tracer app on port ${APP_PORT}..."
  log "  (schema.sql will DROP + recreate traces/spans -> fresh DB)"

  # Use -Dserver.port so Spring Boot actually picks up the port.
  # All build/runtime output goes to the log file only — we keep the console clean.
  SPRING_DATASOURCE_URL="jdbc:postgresql://localhost:5432/tracer" \
    SPRING_DATASOURCE_USERNAME=tracer \
    SPRING_DATASOURCE_PASSWORD=tracer \
    ./mvnw spring-boot:run \
      -Dserver.port="${APP_PORT}" \
      -Deviction.window.seconds="${EVICTION_WINDOW_SECS}" \
      > "${APP_LOG}" 2>&1 &
  echo $! > "${APP_PID_FILE}"

  log "building app..."
  wait_for_health "http://localhost:${APP_PORT}" 120  # up to 60s
  log "app is up."
}

stop_emitter() {
  log "Stopping emission via POST /stop..."

  # Check if the container is still running before hitting the API
  if ! docker compose -f emitter/docker-compose.yml ps --services 2>/dev/null | grep -q emitter-trigger; then
    log "  already stopped (container not running)."
    return 0
  fi

  local resp
  resp="$(curl -sf -X POST "${EMITTER_HTTP}/stop" 2>/dev/null || echo "")"
  if [[ -n "${resp}" ]]; then
    log "  ${resp}"
  else
    log "  WARNING: could not stop emitter via API (is it running on :8082?)."
  fi
}

stop_emitter_container() {
  log "Stopping and removing emitter-trigger container..."
  docker compose -f emitter/docker-compose.yml stop emitter-trigger 2>/dev/null || true
  docker compose -f emitter/docker-compose.yml rm -f emitter-trigger 2>/dev/null || true
  log "Emitter container removed."
}

start_emitter() {
  # Ensure .env exists (compose references it; without it, compose errors out)
  local EMITTER_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/emitter"
  local ENV_FILE="${EMITTER_DIR}/.env"
  if [[ ! -f "${ENV_FILE}" ]]; then
    log "  creating ${ENV_FILE} (missing, required by docker compose)"
    cat > "${ENV_FILE}" <<EOF
TARGET_URL=${EMITTER_TARGET}
VERIFY=false
WORKERS=20
WINDOW_SECONDS=30
OUT_OF_ORDER_PROB=0.3
BATCH_SIZE=10
RATE_PER_WORKER=5
EOF
  fi

  local build_flag=""
  if [[ "${REBUILD_EMITTER}" == "true" ]]; then
    build_flag="--build"
    log "building emitter..."
  else
    log "  rebuild: false (using existing image, use --rebuild to force)"
  fi

  # Use emitter-trigger (not emitter): it runs the HTTP server on :8082
  # and does NOT send spans until POST /start is called.
  log "Starting emitter-trigger container (HTTP API on :8082, no emission yet)..."
  log "  target : ${EMITTER_TARGET}"
  log "  verify : false (we inspect output manually instead)"
  log "  compose: emitter/docker-compose.yml"
  docker compose -f emitter/docker-compose.yml up -d --no-deps ${build_flag} emitter-trigger >/dev/null 2>&1 || {
    log "ERROR: docker compose emitter-trigger start failed." >&2
    echo "---- Last 40 lines of emitter log ----" >&2
    docker compose -f emitter/docker-compose.yml logs --tail=40 emitter-trigger 2>/dev/null >&2 || true
    return 1
  }

  # Wait for the trigger server to be healthy
  log "Waiting for emitter HTTP API on :8082..."
  for i in $(seq 1 30); do
    if curl -sf "${EMITTER_HTTP}/health" >/dev/null 2>&1; then
      log "Emitter HTTP API is healthy."
      break
    fi
    if [[ $((i % 5)) -eq 0 ]]; then
      log "  still waiting... (${i}/30)"
    fi
    sleep 0.5
  done

  # Start emission indefinitely (workers launch in background)
  log "Starting emission via POST /start..."
  local start_resp
  start_resp="$(curl -sf -X POST "${EMITTER_HTTP}/start" 2>/dev/null || echo "")"
  if [[ -n "${start_resp}" ]]; then
    log "  ${start_resp}"
  else
    log "ERROR: could not start emission via API." >&2
    return 1
  fi
  log "Emitter is emitting (indefinitely)."
  EMITTER_STARTED=true
}

# ---------------------------------------------------------------------------
# Main run
# ---------------------------------------------------------------------------
echo
echo "======================================================================"
echo "  tracer manual test run"
echo "======================================================================"
log "app port       : ${APP_PORT}"
log "emission dur   : ${DURATION_SECS}s"
log "eviction window: ${EVICTION_WINDOW_SECS}s"
log "page limit     : ${TRACE_LIMIT}"
log "target         : ${EMITTER_TARGET}"
echo "======================================================================"
echo

BASE="http://localhost:${APP_PORT}"

if [[ ${START_APP} -eq 1 ]]; then
  log "Step 1/5: Starting tracer app (fresh DB)..."
  start_app
else
  log "Step 1/5: Skipping app start (assume tracer is already on :${APP_PORT})."
  wait_for_health "${BASE}" 10
fi

echo

if [[ ${START_EMITTER} -eq 1 ]]; then
  log "Step 2/5: Starting emitter (no emission until /start)..."
  start_emitter

  log "Step 3/5: Emitting for ${DURATION_SECS}s... (Ctrl-C to stop early)"
  elapsed=0
  while [[ ${elapsed} -lt ${DURATION_SECS} ]]; do
    remaining=$((DURATION_SECS - elapsed))
    printf '\r  [%s] emitter running... %ds remaining' "$(date '+%H:%M:%S')" "${remaining}"
    sleep 5
    elapsed=$((elapsed + 5))
    if [[ ${elapsed} -gt ${DURATION_SECS} ]]; then
      elapsed=${DURATION_SECS}
    fi
  done
  printf '\n'
  log "Emission wait complete."

  log "Step 4/5: Stopping emitter and disabling eviction..."
  echo "Stopping emitter service...."
  stop_emitter
  stop_emitter_container

  echo "Stopping eviction service...."
  DISABLE_RESP="$(curl -sf -X POST "${BASE}/eviction/disable" 2>/dev/null || echo "")"
  if [[ -n "${DISABLE_RESP}" ]]; then
    log "  ${DISABLE_RESP}"
  else
    log "  WARNING: could not disable eviction via API."
  fi
else
  log "Step 2/5: Skipping emitter start/stop."
  read -rp "  Press Enter once you've finished emitting and want to inspect output..."
fi

echo

# ---------------------------------------------------------------------------
# Inspect output
# ---------------------------------------------------------------------------

log "Step 5/5: Inspecting API output..."
echo "----------------------------------------------------------------------"
echo "GET /traces?limit=${TRACE_LIMIT}"
echo "----------------------------------------------------------------------"
RESPONSE="$(curl -sf "${BASE}/traces?limit=${TRACE_LIMIT}" 2>/dev/null || echo "")"
if [[ -z "${RESPONSE}" ]]; then
  log "ERROR: GET /traces failed or returned empty." >&2
else
  echo "${RESPONSE}" | python3 -m json.tool 2>/dev/null || echo "${RESPONSE}"
fi

TOTAL="$(echo "${RESPONSE}" | python3 -c "import sys,json; print(json.load(sys.stdin).get('total','?'))" 2>/dev/null || echo "?")"
PAGE_SIZE="$(echo "${RESPONSE}" | python3 -c "import sys,json; print(len(json.load(sys.stdin).get('traces',[])))" 2>/dev/null || echo "?")"
echo
log "SUMMARY: total=${TOTAL}  returned_in_page=${PAGE_SIZE}"

echo
echo "----------------------------------------------------------------------"
echo "Drill into a trace"
echo "----------------------------------------------------------------------"
if [[ "${TOTAL}" != "?" && "${TOTAL}" != "0" ]]; then
  FIRST_ID="$(echo "${RESPONSE}" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d['traces'][0]['trace_id'])" 2>/dev/null || true)"
  if [[ -n "${FIRST_ID}" ]]; then
    log "First trace id on the page: ${FIRST_ID}"
    read -rp "  Enter a trace id to inspect (or blank to skip): " CHOSEN_ID
    if [[ -n "${CHOSEN_ID}" ]]; then
      echo
      echo "----------------------------------------------------------------------"
      echo "GET /traces/${CHOSEN_ID}"
      echo "----------------------------------------------------------------------"
      curl -sf "${BASE}/traces/${CHOSEN_ID}" | python3 -m json.tool 2>/dev/null || \
        curl -sf "${BASE}/traces/${CHOSEN_ID}"
    fi
  fi
else
  log "No traces found on the page — nothing to drill into."
  echo
  echo "Troubleshooting:"
  echo "  1. Is the tracer app healthy?  curl http://localhost:${APP_PORT}/health"
  echo "  2. Is the emitter running?     docker compose -f emitter/docker-compose.yml ps"
  echo "  3. Are spans being ingested?   curl -s http://localhost:${APP_PORT}/spans | python3 -m json.tool"
  echo "  4. Check the app log:          tail -n 50 ${APP_LOG}"
fi

echo
echo "----------------------------------------------------------------------"
echo "App log tail (last 20 lines)"
echo "----------------------------------------------------------------------"
tail -n 20 "${APP_LOG}" 2>/dev/null || true

echo
echo "======================================================================"
log "Done."
echo "======================================================================"
