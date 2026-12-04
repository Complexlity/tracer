#!/usr/bin/env bash
#
# Fully automated incremental load test.
#
# Starts isolated PostgreSQL, Java, and Go emitter servers. The span target is
# a minimum because batches contain whole traces and can exceed BATCH spans.
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
EMITTER_DIR="${SCRIPT_DIR}/emitter/emitter"
cd "${SCRIPT_DIR}"
JAVA_LOG="${TMPDIR:-/tmp}/tracer-loadtest-java-$$.log"
EMITTER_LOG="${TMPDIR:-/tmp}/tracer-loadtest-emitter-$$.log"
EMITTER_BIN="${TMPDIR:-/tmp}/tracer-loadtest-emitter-$$"
MISSING_METRICS_FILE="${TMPDIR:-/tmp}/tracer-loadtest-missing-metrics-$$.txt"
PG_CONTAINER_NAME="tracer-loadtest-postgres-$$"

SERVER_URL="http://localhost:8080"
EMITTER_URL="http://localhost:8082"
SERVER_PORT=8080
EMITTER_PORT=8082
POSTGRES_PORT=5432
POSTGRES_IMAGE="postgres:17-alpine"
WINDOW_SECONDS=40
DISORDER=0.3
BATCH=10
VERIFY=true
STEP_SECONDS=60
SAMPLE_SECONDS=5
BREACH_ERROR_RATE=0.01
BREACH_POST_SPANS_P99_MS=500
BREACH_HIKARI_PENDING_SECONDS=20
BREACH_THROUGHPUT_PCT=0.80
BREACH_CONSECUTIVE_SAMPLES=2
JAVA_STARTUP_TIMEOUT=180
EMITTER_STARTUP_TIMEOUT=60
OUTPUT_FILE="${SCRIPT_DIR}/results.csv"
QUICK=false

LEVEL_WORKERS=(20 40 50 100 100 200)
LEVEL_RATES=(5 5 10 10 25 25)

PG_CONTAINER_ID=""
JAVA_PID=""
EMITTER_PID=""
BREACH_STREAK=0
HIKARI_PENDING_SINCE=""
LAST_SAMPLE_TS=""
LAST_SPANS_SENT=""
LAST_REQUESTS_ATTEMPTED=""
LAST_REQUESTS_SUCCEEDED=""
LAST_REQUESTS_FAILED=""
LAST_REQUESTS_CANCELLED=""
STEP_BASE_TS=""
STEP_BASE_SPANS_SENT=""
STEP_BASE_REQUESTS_ATTEMPTED=""
STEP_BASE_REQUESTS_SUCCEEDED=""
STEP_BASE_REQUESTS_FAILED=""
WARNED_PERCENTILES=false
SAMPLE_ERROR=""
CLEANING=false
RESULT_ROWS=()
RESULT_WORKERS=()
RESULT_RATES=()
RESULT_ACHIEVED=()
RESULT_ERROR_PCT=()
RESULT_REQUESTS_ATTEMPTED=()
RESULT_REQUESTS_SUCCEEDED=()
RESULT_REQUESTS_FAILED=()
RESULT_REQUESTS_CANCELLED=()
RESULT_BREACH=()
RESULT_REASON=()
RESULT_VERIFIER=()
RESULT_P50=()
RESULT_P95=()
RESULT_P99=()
RESULT_MAX=()
RESULT_HIKARI_ACTIVE=()
RESULT_HIKARI_PENDING=()
RESULT_HIKARI_MAX=()
RESULT_TOMCAT_BUSY=()
RESULT_CPU=()
RESULT_MEM=()

usage() {
  cat <<EOF
Usage: $0 [options]

Runs PostgreSQL, the Java ingest server, and the Go emitter, then ramps load.

Options:
  --quick                 Run one short, low-load level (useful for validation)
  --step-seconds N        Duration of each ramp level (default: ${STEP_SECONDS})
  --sample-seconds N      Seconds between metric samples (default: ${SAMPLE_SECONDS})
  --output PATH           CSV output path (default: ${OUTPUT_FILE})
  --help                  Show this help

Environment overrides:
  LOADTEST_STEP_SECONDS, LOADTEST_SAMPLE_SECONDS, LOADTEST_OUTPUT
EOF
}

log() { printf '[%s] %s\n' "$(date '+%H:%M:%S')" "$*"; }

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

require_command() {
  command -v "$1" >/dev/null 2>&1 || die "Required command not found: $1"
}

while (($#)); do
  case "$1" in
    --quick)
      QUICK=true
      shift
      ;;
    --step-seconds)
      (($# >= 2)) || die "--step-seconds requires a value"
      STEP_SECONDS="$2"
      shift 2
      ;;
    --sample-seconds)
      (($# >= 2)) || die "--sample-seconds requires a value"
      SAMPLE_SECONDS="$2"
      shift 2
      ;;
    --output)
      (($# >= 2)) || die "--output requires a path"
      OUTPUT_FILE="$2"
      shift 2
      ;;
    --help|-h)
      usage
      exit 0
      ;;
    *)
      die "Unknown option: $1"
      ;;
  esac
done

STEP_SECONDS="${LOADTEST_STEP_SECONDS:-${STEP_SECONDS}}"
SAMPLE_SECONDS="${LOADTEST_SAMPLE_SECONDS:-${SAMPLE_SECONDS}}"
OUTPUT_FILE="${LOADTEST_OUTPUT:-${OUTPUT_FILE}}"

if [[ "${QUICK}" == true ]]; then
  LEVEL_WORKERS=(2)
  LEVEL_RATES=(1)
  STEP_SECONDS=8
  SAMPLE_SECONDS=2
  WINDOW_SECONDS=30
  BATCH=2
  BREACH_THROUGHPUT_PCT=0
fi

[[ "${STEP_SECONDS}" =~ ^[0-9]+$ ]] && ((STEP_SECONDS > 0)) ||
  die "step duration must be a positive whole number of seconds"
[[ "${SAMPLE_SECONDS}" =~ ^[0-9]+$ ]] && ((SAMPLE_SECONDS > 0)) ||
  die "sample interval must be a positive whole number of seconds"

for cmd in docker curl jq python3 java go; do
  require_command "$cmd"
done
[[ -x "${SCRIPT_DIR}/mvnw" ]] || die "Maven wrapper is missing or not executable: ${SCRIPT_DIR}/mvnw"

port_is_free() {
  python3 - "$1" <<'PY'
import socket
import sys

port = int(sys.argv[1])
for family, address in (
    (socket.AF_INET, ("127.0.0.1", port)),
    (socket.AF_INET6, ("::1", port)),
):
    sock = socket.socket(family, socket.SOCK_STREAM)
    try:
        if sock.connect_ex(address) == 0:
            raise SystemExit(1)
    finally:
        sock.close()
raise SystemExit(0)
PY
}

find_free_port() {
  local candidate
  while true; do
    candidate="$(python3 - <<'PY'
import socket

sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
sock.bind(("127.0.0.1", 0))
print(sock.getsockname()[1])
sock.close()
PY
)"
    if port_is_free "${candidate}"; then
      printf '%s\n' "${candidate}"
      return
    fi
  done
}

wait_for_process_http() {
  local pid="$1" url="$2" timeout="$3" label="$4" log_file="$5"
  local deadline=$((SECONDS + timeout))
  local status

  while ((SECONDS < deadline)); do
    if ! kill -0 "$pid" 2>/dev/null; then
      printf '%s exited before becoming ready. Log tail:\n' "$label" >&2
      tail -n 40 "$log_file" >&2 2>/dev/null || true
      return 1
    fi
    status="$(curl -sS --connect-timeout 2 --max-time 4 \
      -o /dev/null -w '%{http_code}' "$url" 2>/dev/null || true)"
    if [[ "$status" =~ ^2[0-9][0-9]$ ]]; then
      return 0
    fi
    sleep 1
  done

  printf '%s did not become ready at %s. Log tail:\n' "$label" "$url" >&2
  tail -n 40 "$log_file" >&2 2>/dev/null || true
  return 1
}

stop_process() {
  local pid="$1"
  [[ -n "$pid" ]] || return 0
  if kill -0 "$pid" 2>/dev/null; then
    kill -TERM "$pid" 2>/dev/null || true
    for _ in 1 2 3 4 5; do
      kill -0 "$pid" 2>/dev/null || break
      sleep 1
    done
    if kill -0 "$pid" 2>/dev/null; then
      kill -KILL "$pid" 2>/dev/null || true
    fi
    wait "$pid" 2>/dev/null || true
  fi
}

cleanup() {
  local status=$?
  [[ "${CLEANING}" == true ]] && return
  CLEANING=true
  trap - EXIT INT TERM

  printf '\nCleaning up…\n'
  if [[ -n "${EMITTER_URL}" ]]; then
    curl -sS --connect-timeout 2 --max-time 5 \
      -X POST "${EMITTER_URL}/stop" -o /dev/null 2>/dev/null || true
  fi
  stop_process "${EMITTER_PID}"
  stop_process "${JAVA_PID}"
  if [[ -n "${PG_CONTAINER_ID}" ]]; then
    docker rm -f "${PG_CONTAINER_ID}" >/dev/null 2>&1 || true
    printf '  PostgreSQL container removed.\n'
  fi
  rm -f "${EMITTER_BIN}"
  rm -f "${MISSING_METRICS_FILE}"
  printf 'Cleanup done.\n'
  exit "$status"
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

start_postgres() {
  log "Starting isolated PostgreSQL container…"
  PG_CONTAINER_ID="$(docker run -d --name "${PG_CONTAINER_NAME}" \
    -e POSTGRES_DB=tracer \
    -e POSTGRES_USER=tracer \
    -e POSTGRES_PASSWORD=tracer \
    -p 127.0.0.1::5432 \
    "${POSTGRES_IMAGE}")"

  POSTGRES_PORT="$(docker port "${PG_CONTAINER_ID}" 5432/tcp | sed 's/.*://')"
  [[ "${POSTGRES_PORT}" =~ ^[0-9]+$ ]] ||
    die "Could not determine mapped PostgreSQL port"
  log "  PostgreSQL mapped to localhost:${POSTGRES_PORT}"

  for _ in $(seq 1 60); do
    if docker exec "${PG_CONTAINER_ID}" pg_isready -U tracer -d tracer >/dev/null 2>&1; then
      log "  PostgreSQL ready."
      return
    fi
    sleep 1
  done
  die "PostgreSQL did not become ready in 60s"
}

start_java_server() {
  log "Building Java ingest server…"
  if ! (cd "${SCRIPT_DIR}" && ./mvnw package -DskipTests -q) \
      >"${JAVA_LOG}" 2>&1; then
    tail -n 60 "${JAVA_LOG}" >&2 || true
    die "Maven package failed"
  fi

  local jar="${SCRIPT_DIR}/target/tracer-0.0.1-SNAPSHOT.jar"
  [[ -f "${jar}" ]] || die "Expected Java jar not found: ${jar}"

  if port_is_free 8080; then
    SERVER_PORT=8080
  else
    SERVER_PORT="$(find_free_port)"
    log "  Port 8080 is occupied; using ${SERVER_PORT}."
  fi
  SERVER_URL="http://localhost:${SERVER_PORT}"

  log "Starting Java ingest server on ${SERVER_URL}…"
  SPRING_DATASOURCE_URL="jdbc:postgresql://localhost:${POSTGRES_PORT}/tracer" \
  SPRING_DATASOURCE_USERNAME=tracer \
  SPRING_DATASOURCE_PASSWORD=tracer \
  EVICTION_WINDOW_SECONDS="${WINDOW_SECONDS}" \
  MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE='*' \
  SERVER_PORT="${SERVER_PORT}" \
    java -jar "${jar}" >"${JAVA_LOG}" 2>&1 &
  JAVA_PID=$!

  wait_for_process_http "${JAVA_PID}" \
    "${SERVER_URL}/actuator/metrics" \
    "${JAVA_STARTUP_TIMEOUT}" \
    "Java Actuator metrics endpoint" \
    "${JAVA_LOG}" || die "Java ingest server failed to start"
  log "  Java server ready."
}

start_emitter_server() {
  log "Building Go emitter trigger server…"
  if ! (cd "${EMITTER_DIR}" && go build -o "${EMITTER_BIN}" ./cmd/emitter); then
    die "Go emitter build failed"
  fi

  if port_is_free 8082; then
    EMITTER_PORT=8082
  else
    EMITTER_PORT="$(find_free_port)"
    log "  Port 8082 is occupied; using ${EMITTER_PORT}."
  fi
  EMITTER_URL="http://localhost:${EMITTER_PORT}"

  log "Starting emitter trigger server on ${EMITTER_URL}…"
  TARGET_URL="${SERVER_URL}" \
  EMITTER_LISTEN_ADDR=":${EMITTER_PORT}" \
  WORKERS=20 \
  DURATION=0 \
  VERIFY=true \
    "${EMITTER_BIN}" >"${EMITTER_LOG}" 2>&1 &
  EMITTER_PID=$!

  wait_for_process_http "${EMITTER_PID}" \
    "${EMITTER_URL}/health" \
    "${EMITTER_STARTUP_TIMEOUT}" \
    "Emitter trigger server" \
    "${EMITTER_LOG}" || die "Emitter trigger server failed to start"
  log "  Emitter server ready."
}

post_json() {
  local url="$1" payload="${2:-}"
  if [[ -n "${payload}" ]]; then
    curl -sS --connect-timeout 2 --max-time 180 \
      -H 'Content-Type: application/json' \
      -X POST --data "${payload}" "${url}"
  else
    curl -sS --connect-timeout 2 --max-time 180 -X POST "${url}"
  fi
}

reset_database_if_supported() {
  local status
  status="$(curl -sS --connect-timeout 2 --max-time 5 \
    -o /dev/null -w '%{http_code}' -X POST "${SERVER_URL}/reset" 2>/dev/null || true)"
  if [[ "${status}" != "404" && ! "${status}" =~ ^2[0-9][0-9]$ ]]; then
    log "WARNING: database reset endpoint returned HTTP ${status:-unreachable}."
  fi
}

toggle_eviction() {
  local action="$1" endpoint status
  if [[ "${action}" == enable ]]; then
    endpoint="/eviction/enable"
  else
    endpoint="/eviction/disable"
  fi
  status="$(curl -sS --connect-timeout 2 --max-time 5 \
    -o /dev/null -w '%{http_code}' -X POST "${SERVER_URL}${endpoint}" 2>/dev/null || true)"
  if [[ ! "${status}" =~ ^2[0-9][0-9]$ ]]; then
    log "WARNING: ${endpoint} returned HTTP ${status:-unreachable}."
    return 1
  fi
  return 0
}

start_emitter() {
  local workers="$1" rate="$2" payload
  payload="$(jq -n \
    --arg target "${SERVER_URL}" \
    --argjson workers "${workers}" \
    --argjson rate "${rate}" \
    --argjson window "${WINDOW_SECONDS}" \
    --argjson disorder "${DISORDER}" \
    --argjson batch "${BATCH}" \
    --argjson verify "${VERIFY}" \
    '{target:$target, workers:$workers, rate:$rate, duration:"0",
      window:$window, disorder:$disorder, batch:$batch, verify:$verify}')"
  post_json "${EMITTER_URL}/start" "${payload}" >/dev/null ||
    die "POST /start failed"
  log "  /start workers=${workers} rate=${rate} window=${WINDOW_SECONDS}s verify=${VERIFY}"
}

wait_for_span_metric() {
  local metric_file="${TMPDIR:-/tmp}/tracer-loadtest-span-metric-$$.json"
  local status count
  for _ in $(seq 1 20); do
    status="$(curl -sS --connect-timeout 2 --max-time 5 \
      -o "${metric_file}" -w '%{http_code}' --get \
      --data-urlencode 'tag=method:POST' \
      --data-urlencode 'tag=uri:/spans' \
      "${SERVER_URL}/actuator/metrics/http.server.requests" 2>/dev/null || true)"
    if [[ "${status}" =~ ^2[0-9][0-9]$ ]]; then
      count="$(jq -r '[.measurements[]? | select(.statistic == "COUNT") | .value][0] // empty' \
        "${metric_file}" 2>/dev/null || true)"
      if [[ "${count}" =~ ^[0-9]+([.][0-9]+)?$ ]]; then
        rm -f "${metric_file}"
        return 0
      fi
    fi
    sleep 1
  done
  local body
  body="$(cat "${metric_file}" 2>/dev/null || true)"
  rm -f "${metric_file}"
  die "No POST /spans Actuator request metric became available after 20s (HTTP ${status:-unreachable}): ${body}"
}

stop_emitter() {
  post_json "${EMITTER_URL}/stop" >"${TMPDIR:-/tmp}/tracer-loadtest-stop-$$.json" ||
    die "POST /stop failed"
  STOP_BODY="$(cat "${TMPDIR:-/tmp}/tracer-loadtest-stop-$$.json")"
  rm -f "${TMPDIR:-/tmp}/tracer-loadtest-stop-$$.json"
  if ! jq -e 'type == "object"' <<<"${STOP_BODY}" >/dev/null 2>&1; then
    die "Emitter /stop returned invalid JSON: ${STOP_BODY}"
  fi
}

wait_for_emitter() {
  for _ in $(seq 1 15); do
    local status
    status="$(curl -sS --connect-timeout 2 --max-time 4 \
      "${EMITTER_URL}/status" 2>/dev/null || true)"
    if [[ "$(jq -r 'if .running == false then "false" else "true" end' \
      <<<"${status}" 2>/dev/null || true)" == false ]]; then
      return 0
    fi
    sleep 1
  done
  log "WARNING: emitter did not report stopped within 15s."
  return 1
}

metric_json() {
  local name="$1"
  shift
  local args=()
  while (($#)); do
    args+=(--data-urlencode "tag=$1")
    shift
  done
  local status
  if ((${#args[@]})); then
    status="$(curl -sS --connect-timeout 2 --max-time 8 \
      -o "${TMPDIR:-/tmp}/tracer-loadtest-metric-$$.json" \
      -w '%{http_code}' --get "${args[@]}" \
      "${SERVER_URL}/actuator/metrics/${name}" 2>/dev/null || true)"
  else
    status="$(curl -sS --connect-timeout 2 --max-time 8 \
      -o "${TMPDIR:-/tmp}/tracer-loadtest-metric-$$.json" \
      -w '%{http_code}' \
      "${SERVER_URL}/actuator/metrics/${name}" 2>/dev/null || true)"
  fi
  if [[ ! "${status}" =~ ^2[0-9][0-9]$ ]]; then
    rm -f "${TMPDIR:-/tmp}/tracer-loadtest-metric-$$.json"
    return 1
  fi
  if ! jq -e 'type == "object" and (.measurements | type == "array")' \
    "${TMPDIR:-/tmp}/tracer-loadtest-metric-$$.json" >/dev/null 2>&1; then
    rm -f "${TMPDIR:-/tmp}/tracer-loadtest-metric-$$.json"
    return 1
  fi
  cat "${TMPDIR:-/tmp}/tracer-loadtest-metric-$$.json"
  rm -f "${TMPDIR:-/tmp}/tracer-loadtest-metric-$$.json"
}

optional_metric_json() {
  local name="$1" result
  if result="$(metric_json "${name}")"; then
    printf '%s\n' "${result}"
    return 0
  fi

  if ! grep -Fqx "${name}" "${MISSING_METRICS_FILE}" 2>/dev/null; then
    log "WARNING: optional metric ${name} is unavailable; reporting N/A." >&2
    printf '%s\n' "${name}" >>"${MISSING_METRICS_FILE}"
  fi
  printf '%s\n' '{"measurements":[]}'
}

measurement() {
  jq -r --arg statistic "$2" \
    '[.measurements[]? | select(.statistic == $statistic) | .value][0] // empty' <<<"$1"
}

seconds_to_ms() {
  awk -v value="${1:-0}" 'BEGIN { printf "%.3f", value * 1000 }'
}

sample_metrics() {
  local span_json active_json pending_json max_json tomcat_json gc_json cpu_json mem_json
  local current_ts delta dt max_seconds p99_seconds trace_status emitter_status
  local spans_sent requests_attempted requests_succeeded requests_failed requests_cancelled
  current_ts="$(date +%s)"

  if ! span_json="$(metric_json 'http.server.requests' 'method:POST' 'uri:/spans')"; then
    SAMPLE_ERROR="required http.server.requests metric for POST /spans is unavailable"
    return 1
  fi
  emitter_status="$(curl -sS --connect-timeout 2 --max-time 5 \
    "${EMITTER_URL}/status" 2>/dev/null)" || {
      SAMPLE_ERROR="emitter /status is unavailable"
      return 1
    }
  if ! jq -e '.stats | (.spans_sent | numbers) and
    (.requests_attempted | numbers) and (.requests_succeeded | numbers) and
    (.requests_failed | numbers) and (.requests_cancelled | numbers)' \
    <<<"${emitter_status}" >/dev/null 2>&1; then
    SAMPLE_ERROR="emitter /status did not include valid request statistics"
    return 1
  fi
  spans_sent="$(jq -r '.stats.spans_sent' <<<"${emitter_status}")"
  requests_attempted="$(jq -r '.stats.requests_attempted' <<<"${emitter_status}")"
  requests_succeeded="$(jq -r '.stats.requests_succeeded' <<<"${emitter_status}")"
  requests_failed="$(jq -r '.stats.requests_failed' <<<"${emitter_status}")"
  requests_cancelled="$(jq -r '.stats.requests_cancelled' <<<"${emitter_status}")"

  if [[ "${WARNED_PERCENTILES}" == false ]]; then
    local p50 p95 p99
    p50="$(measurement "${span_json}" P50)"
    p95="$(measurement "${span_json}" P95)"
    p99="$(measurement "${span_json}" P99)"
    if [[ -z "${p50}${p95}${p99}" ]]; then
      log "Actuator /metrics does not expose percentiles; p50/p95/p99 will be N/A and the p99 threshold is skipped."
      WARNED_PERCENTILES=true
    fi
  fi

  max_seconds="$(measurement "${span_json}" MAX)"
  SAMPLE_MAX_MS=""
  [[ -n "${max_seconds}" ]] && SAMPLE_MAX_MS="$(seconds_to_ms "${max_seconds}")"
  p99_seconds="$(measurement "${span_json}" P99)"
  SAMPLE_P99_MS=""
  [[ -n "${p99_seconds}" ]] && SAMPLE_P99_MS="$(seconds_to_ms "${p99_seconds}")"
  SAMPLE_P50_MS=""
  local p50_seconds
  p50_seconds="$(measurement "${span_json}" P50)"
  [[ -n "${p50_seconds}" ]] && SAMPLE_P50_MS="$(seconds_to_ms "${p50_seconds}")"
  SAMPLE_P95_MS=""
  local p95_seconds
  p95_seconds="$(measurement "${span_json}" P95)"
  [[ -n "${p95_seconds}" ]] && SAMPLE_P95_MS="$(seconds_to_ms "${p95_seconds}")"

  active_json="$(optional_metric_json 'hikaricp.connections.active')"
  pending_json="$(optional_metric_json 'hikaricp.connections.pending')"
  max_json="$(optional_metric_json 'hikaricp.connections.max')"
  tomcat_json="$(optional_metric_json 'tomcat.threads.busy')"
  gc_json="$(optional_metric_json 'jvm.gc.pause')"
  cpu_json="$(optional_metric_json 'process.cpu.usage')"
  mem_json="$(optional_metric_json 'jvm.memory.used')"

  SAMPLE_HIKARI_ACTIVE="$(measurement "${active_json}" VALUE)"
  SAMPLE_HIKARI_PENDING="$(measurement "${pending_json}" VALUE)"
  SAMPLE_HIKARI_MAX="$(measurement "${max_json}" VALUE)"
  SAMPLE_TOMCAT_BUSY="$(measurement "${tomcat_json}" VALUE)"
  SAMPLE_GC_PAUSE="$(measurement "${gc_json}" MAX)"
  SAMPLE_CPU="$(measurement "${cpu_json}" VALUE)"
  SAMPLE_MEM="$(measurement "${mem_json}" VALUE)"

  trace_status="$(curl -sS --connect-timeout 2 --max-time 5 \
    -o /dev/null -w '%{http_code}' "${SERVER_URL}/traces?limit=50" 2>/dev/null || true)"
  SAMPLE_TRACES_OK=false
  [[ "${trace_status}" =~ ^2[0-9][0-9]$ ]] && SAMPLE_TRACES_OK=true

  if [[ -n "${LAST_SAMPLE_TS}" ]]; then
    delta=$((spans_sent - LAST_SPANS_SENT))
    ((delta < 0)) && delta=0
    dt=$((current_ts - LAST_SAMPLE_TS))
    ((dt < 1)) && dt=1
    SAMPLE_ACHIEVED="$(awk -v d="${delta}" -v t="${dt}" \
      'BEGIN { printf "%.3f", d / t }')"
    SAMPLE_REQUESTS_ATTEMPTED=$((requests_attempted - LAST_REQUESTS_ATTEMPTED))
    SAMPLE_REQUESTS_SUCCEEDED=$((requests_succeeded - LAST_REQUESTS_SUCCEEDED))
    SAMPLE_REQUESTS_FAILED=$((requests_failed - LAST_REQUESTS_FAILED))
    SAMPLE_REQUESTS_CANCELLED=$((requests_cancelled - LAST_REQUESTS_CANCELLED))
  else
    dt=$((current_ts - STEP_BASE_TS))
    ((dt < 1)) && dt=1
    SAMPLE_ACHIEVED="$(awk -v d="$((spans_sent - STEP_BASE_SPANS_SENT))" -v t="${dt}" \
      'BEGIN { printf "%.3f", d / t }')"
    SAMPLE_REQUESTS_ATTEMPTED="${requests_attempted}"
    SAMPLE_REQUESTS_SUCCEEDED="${requests_succeeded}"
    SAMPLE_REQUESTS_FAILED="${requests_failed}"
    SAMPLE_REQUESTS_CANCELLED="${requests_cancelled}"
  fi
  local completed=$((SAMPLE_REQUESTS_SUCCEEDED + SAMPLE_REQUESTS_FAILED))
  SAMPLE_ERROR_PCT=""
  if ((completed > 0)); then
    SAMPLE_ERROR_PCT="$(awk -v failed="${SAMPLE_REQUESTS_FAILED}" -v done="${completed}" \
      'BEGIN { printf "%.2f", failed * 100 / done }')"
  fi
  LAST_SAMPLE_TS="${current_ts}"
  LAST_SPANS_SENT="${spans_sent}"
  LAST_REQUESTS_ATTEMPTED="${requests_attempted}"
  LAST_REQUESTS_SUCCEEDED="${requests_succeeded}"
  LAST_REQUESTS_FAILED="${requests_failed}"
  LAST_REQUESTS_CANCELLED="${requests_cancelled}"

}

capture_final_stats() {
  local stats final_ts elapsed completed
  stats="$(jq -ce '.stats | select(
    (.spans_sent | numbers) and
    (.requests_attempted | numbers) and
    (.requests_succeeded | numbers) and
    (.requests_failed | numbers) and
    (.requests_cancelled | numbers)
  )' <<<"${STOP_BODY}")" || die "Emitter /stop response did not include valid final stats"

  local spans_sent requests_attempted requests_succeeded requests_failed requests_cancelled
  spans_sent="$(jq -r '.spans_sent' <<<"${stats}")"
  requests_attempted="$(jq -r '.requests_attempted' <<<"${stats}")"
  requests_succeeded="$(jq -r '.requests_succeeded' <<<"${stats}")"
  requests_failed="$(jq -r '.requests_failed' <<<"${stats}")"
  requests_cancelled="$(jq -r '.requests_cancelled' <<<"${stats}")"
  if ((requests_attempted != requests_succeeded + requests_failed + requests_cancelled)); then
    die "Emitter request counters do not reconcile: attempted=${requests_attempted}, succeeded=${requests_succeeded}, failed=${requests_failed}, cancelled=${requests_cancelled}"
  fi

  SAMPLE_REQUESTS_ATTEMPTED=$((requests_attempted - STEP_BASE_REQUESTS_ATTEMPTED))
  SAMPLE_REQUESTS_SUCCEEDED=$((requests_succeeded - STEP_BASE_REQUESTS_SUCCEEDED))
  SAMPLE_REQUESTS_FAILED=$((requests_failed - STEP_BASE_REQUESTS_FAILED))
  SAMPLE_REQUESTS_CANCELLED=$((requests_cancelled - STEP_BASE_REQUESTS_CANCELLED))
  completed=$((SAMPLE_REQUESTS_SUCCEEDED + SAMPLE_REQUESTS_FAILED))
  SAMPLE_ERROR_PCT=""
  if ((completed > 0)); then
    SAMPLE_ERROR_PCT="$(awk -v failed="${SAMPLE_REQUESTS_FAILED}" -v done="${completed}" \
      'BEGIN { printf "%.2f", failed * 100 / done }')"
  fi

  final_ts="$(date +%s)"
  elapsed=$((final_ts - STEP_BASE_TS))
  ((elapsed < 1)) && elapsed=1
  SAMPLE_ACHIEVED="$(awk -v sent="${spans_sent}" \
    -v elapsed="${elapsed}" 'BEGIN { printf "%.3f", sent / elapsed }')"
}

evaluate_breach() {
  local workers="$1" rate="$2" target throughput_pct reasons=""
  target=$((workers * rate * BATCH))
  throughput_pct="$(awk -v got="${SAMPLE_ACHIEVED}" -v target="${target}" \
    'BEGIN { if (target > 0) printf "%.6f", got / target; else print 0 }')"

  if [[ -n "${SAMPLE_ERROR_PCT}" ]] &&
     awk -v actual="${SAMPLE_ERROR_PCT}" -v threshold="${BREACH_ERROR_RATE}" \
       'BEGIN { exit !(actual > threshold * 100) }'; then
    reasons="POST request errors ${SAMPLE_ERROR_PCT}%"
  fi
  if [[ "${SAMPLE_TRACES_OK}" != true ]]; then
    reasons="${reasons:+${reasons}; }GET /traces unavailable"
  fi
  if [[ -n "${SAMPLE_P99_MS}" ]] &&
     awk -v p99="${SAMPLE_P99_MS}" -v threshold="${BREACH_POST_SPANS_P99_MS}" \
       'BEGIN { exit !(p99 > threshold) }'; then
    reasons="${reasons:+${reasons}; }POST /spans p99 ${SAMPLE_P99_MS}ms"
  fi

  if awk -v pending="${SAMPLE_HIKARI_PENDING}" 'BEGIN { exit !(pending > 0) }'; then
    if [[ -z "${HIKARI_PENDING_SINCE}" ]]; then
      HIKARI_PENDING_SINCE="$(date +%s)"
    fi
    if (($(date +%s) - HIKARI_PENDING_SINCE >= BREACH_HIKARI_PENDING_SECONDS)); then
      reasons="${reasons:+${reasons}; }hikari pending >0 for ${BREACH_HIKARI_PENDING_SECONDS}s"
    fi
  else
    HIKARI_PENDING_SINCE=""
  fi

  if awk -v pct="${throughput_pct}" -v threshold="${BREACH_THROUGHPUT_PCT}" \
      'BEGIN { exit !(pct < threshold) }'; then
    local pct_display threshold_display
    pct_display="$(awk -v pct="${throughput_pct}" 'BEGIN { printf "%.0f", pct * 100 }')"
    threshold_display="$(awk -v threshold="${BREACH_THROUGHPUT_PCT}" \
      'BEGIN { printf "%.0f", threshold * 100 }')"
    reasons="${reasons:+${reasons}; }throughput ${pct_display}% < ${threshold_display}%"
  fi

  if [[ -n "${reasons}" ]]; then
    BREACH_STREAK=$((BREACH_STREAK + 1))
    if ((BREACH_STREAK >= BREACH_CONSECUTIVE_SAMPLES)); then
      BREACH_REASON="${reasons}"
      return 0
    fi
  else
    BREACH_STREAK=0
  fi
  BREACH_REASON=""
  return 1
}

csv_escape() {
  local value="${1//\"/\"\"}"
  printf '"%s"' "${value}"
}

record_result() {
  local workers="$1" rate="$2" verifier_passed="$3"
  local breach="$4" reason="$5" target min_target_ratio
  target=$((workers * rate * BATCH))
  min_target_ratio="$(awk -v got="${SAMPLE_ACHIEVED}" -v target="${target}" \
    'BEGIN { if (target > 0) printf "%.6f", got / target; else print 0 }')"
  RESULT_ROWS+=("${workers},${rate},${target},${SAMPLE_ACHIEVED},${SAMPLE_P50_MS},${SAMPLE_P95_MS},${SAMPLE_P99_MS},${SAMPLE_MAX_MS},${SAMPLE_ERROR_PCT:-N/A},${SAMPLE_REQUESTS_ATTEMPTED},${SAMPLE_REQUESTS_SUCCEEDED},${SAMPLE_REQUESTS_FAILED},${SAMPLE_REQUESTS_CANCELLED},${min_target_ratio},${SAMPLE_HIKARI_ACTIVE},${SAMPLE_HIKARI_PENDING},${SAMPLE_HIKARI_MAX},${SAMPLE_TOMCAT_BUSY},${SAMPLE_CPU},${SAMPLE_MEM},${verifier_passed},$(csv_escape "${reason}")")
  RESULT_WORKERS+=("${workers}")
  RESULT_RATES+=("${rate}")
  RESULT_ACHIEVED+=("${SAMPLE_ACHIEVED}")
  RESULT_ERROR_PCT+=("${SAMPLE_ERROR_PCT:-N/A}")
  RESULT_REQUESTS_ATTEMPTED+=("${SAMPLE_REQUESTS_ATTEMPTED}")
  RESULT_REQUESTS_SUCCEEDED+=("${SAMPLE_REQUESTS_SUCCEEDED}")
  RESULT_REQUESTS_FAILED+=("${SAMPLE_REQUESTS_FAILED}")
  RESULT_REQUESTS_CANCELLED+=("${SAMPLE_REQUESTS_CANCELLED}")
  RESULT_BREACH+=("${breach}")
  RESULT_REASON+=("${reason}")
  RESULT_VERIFIER+=("${verifier_passed}")
  RESULT_P50+=("${SAMPLE_P50_MS}")
  RESULT_P95+=("${SAMPLE_P95_MS}")
  RESULT_P99+=("${SAMPLE_P99_MS}")
  RESULT_MAX+=("${SAMPLE_MAX_MS}")
  RESULT_HIKARI_ACTIVE+=("${SAMPLE_HIKARI_ACTIVE}")
  RESULT_HIKARI_PENDING+=("${SAMPLE_HIKARI_PENDING}")
  RESULT_HIKARI_MAX+=("${SAMPLE_HIKARI_MAX}")
  RESULT_TOMCAT_BUSY+=("${SAMPLE_TOMCAT_BUSY}")
  RESULT_CPU+=("${SAMPLE_CPU}")
  RESULT_MEM+=("${SAMPLE_MEM}")
}

run_step() {
  local workers="$1" rate="$2" warmup="$3"
  local stop_body verifier_passed verifier_json end_at

  if [[ "${warmup}" == true ]]; then
    printf '\n=== WARM-UP workers=%s rate=%s ===\n' "${workers}" "${rate}"
  else
    printf '\n=== STEP workers=%s rate=%s ===\n' "${workers}" "${rate}"
  fi

  reset_database_if_supported
  LAST_SAMPLE_TS=""
  LAST_SPANS_SENT=""
  LAST_REQUESTS_ATTEMPTED=""
  LAST_REQUESTS_SUCCEEDED=""
  LAST_REQUESTS_FAILED=""
  LAST_REQUESTS_CANCELLED=""
  STEP_BASE_TS=""
  STEP_BASE_SPANS_SENT=""
  STEP_BASE_REQUESTS_ATTEMPTED=""
  STEP_BASE_REQUESTS_SUCCEEDED=""
  STEP_BASE_REQUESTS_FAILED=""
  STEP_BASE_TS="$(date +%s)"
  STEP_BASE_SPANS_SENT=0
  STEP_BASE_REQUESTS_ATTEMPTED=0
  STEP_BASE_REQUESTS_SUCCEEDED=0
  STEP_BASE_REQUESTS_FAILED=0
  STEP_BASE_REQUESTS_CANCELLED=0
  LAST_SAMPLE_TS="${STEP_BASE_TS}"
  LAST_SPANS_SENT=0
  LAST_REQUESTS_ATTEMPTED=0
  LAST_REQUESTS_SUCCEEDED=0
  LAST_REQUESTS_FAILED=0
  LAST_REQUESTS_CANCELLED=0
  end_at=$((SECONDS + STEP_SECONDS))
  start_emitter "${workers}" "${rate}"
  wait_for_span_metric

  while ((SECONDS < end_at)); do
    if ! sample_metrics; then
      log "ERROR: ${SAMPLE_ERROR}"
      stop_emitter
      wait_for_emitter || true
      return 2
    fi
    if [[ "${warmup}" != true ]] && evaluate_breach "${workers}" "${rate}"; then
      log "BREACH during step: ${BREACH_REASON}"
      stop_emitter
      wait_for_emitter || true
      capture_final_stats
      if [[ "${warmup}" != true ]]; then
        record_result "${workers}" "${rate}" "N/A" true "${BREACH_REASON}"
      fi
      return 1
    fi
    sleep "${SAMPLE_SECONDS}"
  done

  stop_emitter
  wait_for_emitter || true
  capture_final_stats
  verifier_json="$(jq -c '.verify // {}' <<<"${STOP_BODY}")"
  if [[ "${VERIFY}" == true ]]; then
    verifier_passed="$(jq -r '.passed // false' <<<"${verifier_json}")"
  else
    verifier_passed=true
  fi

  if [[ "${verifier_passed}" != true ]]; then
    log "Verifier failed: ${verifier_json}"
    if [[ "${warmup}" != true ]]; then
      record_result "${workers}" "${rate}" false true "verifier failed"
    fi
    return 1
  fi

  local target
  target=$((workers * rate * BATCH))
  local final_reason=""
  if [[ "${warmup}" != true ]]; then
    if [[ -n "${SAMPLE_ERROR_PCT}" ]] &&
       awk -v actual="${SAMPLE_ERROR_PCT}" -v threshold="${BREACH_ERROR_RATE}" \
         'BEGIN { exit !(actual > threshold * 100) }'; then
      final_reason="POST request errors ${SAMPLE_ERROR_PCT}%"
    fi
    local final_throughput_pct
    final_throughput_pct="$(awk -v got="${SAMPLE_ACHIEVED}" -v target="${target}" \
      'BEGIN { if (target > 0) printf "%.6f", got / target; else print 0 }')"
    if awk -v pct="${final_throughput_pct}" -v threshold="${BREACH_THROUGHPUT_PCT}" \
      'BEGIN { exit !(pct < threshold) }'; then
      local pct_display threshold_display
      pct_display="$(awk -v pct="${final_throughput_pct}" 'BEGIN { printf "%.0f", pct * 100 }')"
      threshold_display="$(awk -v threshold="${BREACH_THROUGHPUT_PCT}" \
        'BEGIN { printf "%.0f", threshold * 100 }')"
      final_reason="${final_reason:+${final_reason}; }throughput ${pct_display}% < ${threshold_display}%"
    fi
  fi
  if [[ -n "${final_reason}" ]]; then
    log "BREACH at end of step: ${final_reason}"
    if [[ "${warmup}" != true ]]; then
      record_result "${workers}" "${rate}" true true "${final_reason}"
    fi
    return 1
  fi
  log "achieved=${SAMPLE_ACHIEVED}/min_target=${target} spans/s requests=${SAMPLE_REQUESTS_ATTEMPTED} succeeded=${SAMPLE_REQUESTS_SUCCEEDED} failed=${SAMPLE_REQUESTS_FAILED} cancelled=${SAMPLE_REQUESTS_CANCELLED} error=${SAMPLE_ERROR_PCT:-N/A}% p99=${SAMPLE_P99_MS:-N/A} ms verifier=PASS"
  if [[ "${warmup}" != true ]]; then
    record_result "${workers}" "${rate}" true false ""
  fi
  return 0
}

print_results() {
  local i
  printf '\n%-8s %-6s %-10s %-12s %-8s %-8s %-8s %-10s %-8s %-20s %-8s %-8s %-8s %-8s %-12s\n' \
    workers rate minTarget achieved p50 p95 p99 max error 'reqs(A/S/F/C)' minTarget% hikariA hikariP hikariMax breach
  for ((i = 0; i < ${#RESULT_ROWS[@]}; i++)); do
    local p50="${RESULT_P50[i]:-N/A}" p95="${RESULT_P95[i]:-N/A}"
    local p99="${RESULT_P99[i]:-N/A}" max="${RESULT_MAX[i]:-N/A}"
    local target=$((RESULT_WORKERS[i] * RESULT_RATES[i] * BATCH))
    printf '%-8s %-6s %-10s %-12s %-8s %-8s %-8s %-10s %-8s %-20s %-8s %-8s %-8s %-8s %-12s\n' \
      "${RESULT_WORKERS[i]}" "${RESULT_RATES[i]}" "${target}" \
      "${RESULT_ACHIEVED[i]}" "${p50}" "${p95}" "${p99}" "${max}" \
      "${RESULT_ERROR_PCT[i]}" \
      "${RESULT_REQUESTS_ATTEMPTED[i]}/${RESULT_REQUESTS_SUCCEEDED[i]}/${RESULT_REQUESTS_FAILED[i]}/${RESULT_REQUESTS_CANCELLED[i]}" \
      "$(awk -v a="${RESULT_ACHIEVED[i]}" -v t="${target}" 'BEGIN { if(t>0) printf "%.0f%%", a/t*100; else print "0%" }')" \
      "${RESULT_HIKARI_ACTIVE[i]:-N/A}" "${RESULT_HIKARI_PENDING[i]:-N/A}" \
      "${RESULT_HIKARI_MAX[i]:-N/A}" \
      "${RESULT_REASON[i]:--}"
  done
}

write_csv() {
  local row
  {
    printf '%s\n' 'workers,rate,target_min_spans_s,achieved_spans_s,p50_ms,p95_ms,p99_ms,max_ms,error_pct,requests_attempted,requests_succeeded,requests_failed,requests_cancelled,min_target_ratio,hikari_active,hikari_pending,hikari_max,tomcat_busy,cpu_usage,mem_used,verifier_passed,breach_reason'
    for row in "${RESULT_ROWS[@]}"; do
      printf '%s\n' "${row}"
    done
  } >"${OUTPUT_FILE}"
  log "Wrote ${OUTPUT_FILE}"
}

print_summary() {
  local i last_good=-1 first_bad=-1
  for ((i = 0; i < ${#RESULT_BREACH[@]}; i++)); do
    if [[ "${RESULT_BREACH[i]}" == true ]]; then
      first_bad="${i}"
      break
    fi
    last_good="${i}"
  done

  printf '\n=== SUMMARY ===\n'
  if ((last_good >= 0)); then
    printf 'Knee candidate (highest passed): workers=%s rate=%s achieved=%s spans/s\n' \
      "${RESULT_WORKERS[last_good]}" "${RESULT_RATES[last_good]}" "${RESULT_ACHIEVED[last_good]}"
  else
    printf 'No level passed completely.\n'
  fi
  if ((first_bad >= 0)); then
    printf 'First level that broke: workers=%s rate=%s reason: %s\n' \
      "${RESULT_WORKERS[first_bad]}" "${RESULT_RATES[first_bad]}" "${RESULT_REASON[first_bad]}"
  else
    printf 'No level broke during the ramp.\n'
  fi
}

main() {
  printf '======================================================================\n'
  printf '  tracer Bash load test\n'
  printf '======================================================================\n'
  log "step duration : ${STEP_SECONDS}s"
  log "sample interval: ${SAMPLE_SECONDS}s"
  log "output        : ${OUTPUT_FILE}"

  start_postgres
  start_java_server
  start_emitter_server

  log "Enabling eviction…"
  toggle_eviction enable || true

  log "Warm-up step…"
  local step_status
  if run_step "${LEVEL_WORKERS[0]}" "${LEVEL_RATES[0]}" true; then
    step_status=0
  else
    step_status=$?
  fi
  ((step_status < 2)) || die "Warm-up failed due to a metrics error"
  BREACH_STREAK=0
  HIKARI_PENDING_SINCE=""
  LAST_SAMPLE_TS=""
  LAST_SPANS_SENT=""
  LAST_REQUESTS_ATTEMPTED=""
  LAST_REQUESTS_SUCCEEDED=""
  LAST_REQUESTS_FAILED=""
  LAST_REQUESTS_CANCELLED=""
  STEP_BASE_TS=""
  STEP_BASE_SPANS_SENT=""
  STEP_BASE_REQUESTS_ATTEMPTED=""
  STEP_BASE_REQUESTS_SUCCEEDED=""
  STEP_BASE_REQUESTS_FAILED=""
  STEP_BASE_REQUESTS_CANCELLED=""

  local i
  for ((i = 0; i < ${#LEVEL_WORKERS[@]}; i++)); do
    if run_step "${LEVEL_WORKERS[i]}" "${LEVEL_RATES[i]}" false; then
      continue
    else
      step_status=$?
      ((step_status < 2)) || die "Load step failed due to a metrics error"
      log "Ramp aborted at workers=${RESULT_WORKERS[${#RESULT_WORKERS[@]}-1]} rate=${RESULT_RATES[${#RESULT_RATES[@]}-1]}"
      break
    fi
  done

  print_results
  write_csv
  print_summary
}

main "$@"
