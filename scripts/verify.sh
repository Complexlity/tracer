#!/usr/bin/env bash
#
# verify.sh
#
# Checks if the Java tracer app is already running (via /health). If it is,
# the app is left alone and only the emitter + verifier are run. If it is not
# running, the app is started on the given eviction window. Eviction is then
# enabled so traces are evicted within the window, keeping the verifier's
# rolling-window count check consistent.
#
# --window accepts seconds (10s, 60sec) or minutes (40min, 40). Bare numbers
# are treated as seconds. Everything is converted to seconds and passed
# identically to the app and the verifier.
#
# No existing source files are modified.
#
# Usage:
#   ./verify.sh                        # 1800s window (default), port 8080
#   ./verify.sh --window 10s           # 10 second window
#   ./verify.sh --window 40min         # 2400 second window
#   ./verify.sh --window 30            # 30 second window
#   ./verify.sh --window 30 --port 8081
#   ./verify.sh --no-app               # assume app already running; don't start it
#
# Env overrides: WINDOW_SECONDS, APP_PORT, DURATION, TARGET_URL
#
set -euo pipefail

# ---------------------------------------------------------------------------
# Defaults
# ---------------------------------------------------------------------------
APP_PORT="${APP_PORT:-8080}"
DURATION="${DURATION:-60s}"
TARGET_URL="${TARGET_URL:-http://host.docker.internal:${APP_PORT}}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
EMITTER_DIR="${SCRIPT_DIR}/../emitter"
APP_LOG="/tmp/tracer-verify-app.log"
APP_PID_FILE="/tmp/tracer-verify-app.pid"
START_APP=1
ABUILD=0
EBUILD=0

# Default window in seconds (30 minutes = 1800s). Can be overridden by env or --window.
WINDOW_RAW="${WINDOW_SECONDS:-1800}"

usage() {
  cat <<EOF
Usage: $0 [options]

Options:
  --window VAL      Eviction window in seconds. Accepts 10s, 60sec,
                    40min, 40minutes, or a bare number (treated as seconds).
                    Default: ${WINDOW_RAW}s
  --port PORT       Tracer API port (default: ${APP_PORT})
  --duration D      How long the emitter runs (default: ${DURATION})
  --target URL      Base URL of your API (default: ${TARGET_URL})
  --no-app          Don't start the Java app; assume it is already running
                    on :${APP_PORT} with this window.
  --ebuild          Rebuild the emitter image before running. Default: off.
  --abuild          Rebuild the Java app before starting (kill port even if
                    already running). Default: off.
  --help            Show this help

The window value is converted to seconds and passed identically to both
the Java app (-Deviction.window.seconds) and the verifier (WINDOW_SECONDS),
so everything stays consistent. No existing source files are modified.
EOF
}

log() { echo "[$(date '+%H:%M:%S')] $*"; }

step() { echo; echo ">>> $*"; echo; }

# ---------------------------------------------------------------------------
# Parse --window: supports 60s / 60sec / 60seconds or 40min / 40minutes / 40
# ---------------------------------------------------------------------------
parse_window() {
  local raw="$1"
  local seconds=0

  # Strip whitespace
  raw="${raw// /}"

  if [[ "${raw}" =~ ^([0-9]+)s(ec|econds)?$ ]]; then
    seconds="${BASH_REMATCH[1]}"
    log "window parsed: ${seconds}s" >&2
  elif [[ "${raw}" =~ ^([0-9]+)m(in|inutes)?$ ]]; then
    seconds=$(( ${BASH_REMATCH[1]} * 60 ))
    log "window parsed: ${seconds}s (from minutes)" >&2
  elif [[ "${raw}" =~ ^[0-9]+$ ]]; then
    # No suffix -> treated as seconds.
    seconds="${raw}"
    log "window parsed: ${seconds}s (default unit: seconds)" >&2
  else
    echo "ERROR: invalid --window value '${raw}'. Use e.g. 10s, 40min, or 30." >&2
    usage
    exit 2
  fi

  if [[ ${seconds} -lt 1 ]]; then
    echo "ERROR: window must be at least 1 second." >&2
    exit 2
  fi

  echo "${seconds}"
}

WINDOW_SECONDS="$(parse_window "${WINDOW_RAW}")"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --window) WINDOW_RAW="$2";
      WINDOW_SECONDS="$(parse_window "${WINDOW_RAW}")"
      shift 2 ;;
    --port)   APP_PORT="$2"; TARGET_URL="http://host.docker.internal:${APP_PORT}"; shift 2 ;;
    --duration) DURATION="$2"; shift 2 ;;
    --target) TARGET_URL="$2"; shift 2 ;;
    --no-app) START_APP=0; shift ;;
    --abuild) ABUILD=1; shift ;;
    --ebuild) EBUILD=1; shift ;;
    --help)   usage; exit 0 ;;
    *)        echo "Unknown option: $1" >&2; usage; exit 2 ;;
  esac
done

BASE="http://localhost:${APP_PORT}"

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
wait_for_health() {
  local url="$1" attempts="${2:-60}"
  log "checking health on ${url} (up to $((attempts / 2))s)..."
  for i in $(seq 1 "${attempts}"); do
    if curl -sf --connect-timeout 2 --max-time 5 "${url}/health" >/dev/null 2>&1; then
      log "app found — /health responded."
      return 0
    fi
    if [[ $((i % 10)) -eq 0 ]]; then
      log "  still waiting... (${i}/${attempts})"
    fi
    sleep 0.5
  done
  echo "ERROR: ${url}/health did not respond after $((attempts / 2))s" >&2
  tail -n 40 "${APP_LOG}" 2>/dev/null >&2 || true
  return 1
}

port_in_use() {
  curl -sf --connect-timeout 2 --max-time 5 "http://localhost:${1}/health" >/dev/null 2>&1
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

ensure_postgres() {
  step "Checking PostgreSQL..."
  if (cd "${SCRIPT_DIR}" && docker compose ps --services 2>/dev/null | grep -q postgres); then
    if (cd "${SCRIPT_DIR}" && docker compose ps postgres 2>/dev/null | grep -q "healthy\|Up"); then
      log "PostgreSQL is already running."
      return 0
    fi
  fi
  log "Starting PostgreSQL..."
  (cd "${SCRIPT_DIR}" && docker compose up -d postgres) || {
    log "ERROR: failed to start PostgreSQL." >&2
    return 1
  }
  for i in $(seq 1 60); do
    if (cd "${SCRIPT_DIR}" && docker compose ps postgres 2>/dev/null | grep -q "healthy"); then
      log "PostgreSQL is healthy."
      return 0
    fi
    sleep 1
  done
  log "WARNING: PostgreSQL did not report healthy in time, proceeding anyway."
}

enable_eviction() {
  step "Enabling eviction (POST /eviction/enable)..."
  local resp
  resp="$(curl -sf --connect-timeout 2 --max-time 5 -X POST "${BASE}/eviction/enable" 2>/dev/null || echo "")"
  if [[ -n "${resp}" ]]; then
    log "eviction enabled: ${resp}"
  else
    log "WARNING: could not enable eviction via API."
  fi
}

start_app() {
  step "Starting tracer app on port ${APP_PORT} with eviction window ${WINDOW_SECONDS}s..."
  stop_app
  ensure_postgres

  if [[ ${ABUILD} -eq 1 ]]; then
    step "Clean rebuilding Java app (./mvnw clean package -DskipTests)..."
    (cd "${SCRIPT_DIR}" && ./mvnw clean package -DskipTests -q > "${APP_LOG}" 2>&1) || {
      log "ERROR: Maven clean build failed. See ${APP_LOG} for details." >&2
      return 1
    }
    log "Clean build complete."
  fi

  # Kill anything already on the app port (user's custom k9 script)
  log "Running k9 ${APP_PORT} to clear port ${APP_PORT}..."
  k9 "${APP_PORT}" 2>/dev/null || log "  k9 not available or port already free"

  # If something is already healthy on this port, don't start a second instance.
  if port_in_use "${APP_PORT}"; then
    log "Port ${APP_PORT} already responding — reusing existing app instance."
    return 0
  fi

  log "Starting tracer app on port ${APP_PORT}..."

  # Use -Dserver.port so Spring Boot actually picks up the port.
  # All build/runtime output goes to the log file only — we keep the console clean.
  SPRING_DATASOURCE_URL="jdbc:postgresql://localhost:5432/tracer" \
    SPRING_DATASOURCE_USERNAME=tracer \
    SPRING_DATASOURCE_PASSWORD=tracer \
    ./mvnw spring-boot:run \
      -Dserver.port="${APP_PORT}" \
      -Deviction.window.seconds="${WINDOW_SECONDS}" \
      > "${APP_LOG}" 2>&1 &
  echo $! > "${APP_PID_FILE}"

  log "building app..."
  wait_for_health "${BASE}" 240
  log "App is up."
}

run_emitter() {
  step "Starting emitter + verifier..."
  echo "  window        : ${WINDOW_SECONDS}s"
  log "  app port      : ${APP_PORT}"
  log "  duration      : ${DURATION}"
  log "  target        : ${TARGET_URL}"
  log "  verify        : true"

  local BUILD_FLAG=""
  if [[ ${EBUILD} -eq 1 ]]; then
    log "Building emitter..."
    (cd "${EMITTER_DIR}" && docker compose --profile tools build emitter >/dev/null 2>&1) || {
      log "ERROR: emitter build failed." >&2
      return 1
    }
  fi

  log "  window        : ${WINDOW_SECONDS}s (passing WINDOW_SECONDS=${WINDOW_SECONDS} to container)"

  (cd "${EMITTER_DIR}" && docker compose --profile tools run --rm ${BUILD_FLAG} \
    --env WINDOW_SECONDS="${WINDOW_SECONDS}" \
    --env VERIFY=true \
    --env DURATION="${DURATION}" \
    --env TARGET_URL="${TARGET_URL}" \
    emitter)

  log "Emitter + verifier finished."
}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
echo
echo "======================================================================"
echo "  verify.sh — check app, enable eviction, run emitter + verifier"
echo "======================================================================"
log "window        : ${WINDOW_RAW} (parsed -> ${WINDOW_SECONDS}s)"
log "app port      : ${APP_PORT}"
log "duration      : ${DURATION}"
log "target        : ${TARGET_URL}"
echo "======================================================================"

step "Step 1: Checking if app is already running on :${APP_PORT}..."
if [[ ${START_APP} -eq 1 ]]; then
  if [[ ${ABUILD} -eq 1 ]]; then
    log "Rebuild requested — killing port ${APP_PORT} and restarting app."
    k9 "${APP_PORT}" 2>/dev/null || log "  k9 not available or port already free"
    start_app
  elif port_in_use "${APP_PORT}"; then
    log "App found — /health responded. Leaving existing app running."
  else
    log "App not found on :${APP_PORT}."
    start_app
  fi
else
  log "Skipping app start (--no-app). Assuming tracer already on :${APP_PORT}."
fi

# Confirm reachable before enabling eviction / running the verifier.
wait_for_health "${BASE}" 10

# Enable eviction so traces are evicted within the rolling window.
enable_eviction

echo

run_emitter

log "Done."
