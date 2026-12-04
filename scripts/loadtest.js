#!/usr/bin/env node
/**
 * loadtest.js - Fully automated incremental load test.
 *
 * Ported from loadtest.sh. Starts an isolated PostgreSQL container, the Java
 * ingest server, and the Go emitter trigger server, then ramps load by driving
 * the emitter's /start /stop control API.
 *
 * Prerequisites: docker, node 18+, python3, java, maven, go (all detected at
 * runtime). Just run:  node loadtest.js
 *
 * Everything is cleaned up (servers killed, Docker container removed) on
 * exit, Ctrl+C, or crash.
 */

const { spawn, execSync } = require('child_process');
const fs = require('fs');
const path = require('path');
const net = require('net');

// ---------------------------------------------------------------------------
// Resolve directories relative to this script's location
// ---------------------------------------------------------------------------
const SCRIPT_DIR = path.resolve(path.dirname(process.argv[1]));
const EMITTER_DIR = path.join(SCRIPT_DIR, 'emitter', 'emitter');
const TMPDIR = process.env.TMPDIR || '/tmp';
const PID = process.pid;

const JAVA_LOG = path.join(TMPDIR, `tracer-loadtest-java-${PID}.log`);
const EMITTER_LOG = path.join(TMPDIR, `tracer-loadtest-emitter-${PID}.log`);
const EMITTER_BIN = path.join(TMPDIR, `tracer-loadtest-emitter-${PID}`);
const MISSING_METRICS_FILE = path.join(TMPDIR, `tracer-loadtest-missing-metrics-${PID}.txt`);
const PG_CONTAINER_NAME = `tracer-loadtest-postgres-${PID}`;

let SERVER_URL = 'http://localhost:8080';
let EMITTER_URL = 'http://localhost:8082';
let SERVER_PORT = 8080;
let EMITTER_PORT = 8082;
let POSTGRES_PORT = 5432;
const POSTGRES_IMAGE = 'postgres:17-alpine';
let WINDOW_SECONDS = 40;
const DISORDER = 0.3;
const BATCH = 10;
let VERIFY = true;
let STEP_SECONDS = 60;
let SAMPLE_SECONDS = 5;
const BREACH_ERROR_RATE = 0.01;
const BREACH_POST_SPANS_P99_MS = 500;
const BREACH_HIKARI_PENDING_SECONDS = 20;
const BREACH_THROUGHPUT_PCT = 0.80;
const BREACH_CONSECUTIVE_SAMPLES = 2;
const JAVA_STARTUP_TIMEOUT = 180;   // seconds
const EMITTER_STARTUP_TIMEOUT = 60; // seconds
let OUTPUT_FILE = path.join(SCRIPT_DIR, 'results.csv');
let QUICK = false;

const LEVEL_WORKERS = [20, 40, 50, 100, 100, 200];
const LEVEL_RATES = [5, 5, 10, 10, 25, 25];

let PG_CONTAINER_ID = '';
let JAVA_PID = null;
let EMITTER_PID = null;
let JAVA_PROC = null;
let EMITTER_PROC = null;
let BREACH_STREAK = 0;
let HIKARI_PENDING_SINCE = '';
let LAST_SAMPLE_TS = '';
let LAST_SPAN_COUNT = '';
let WARNED_PERCENTILES = false;
let SAMPLE_ERROR = '';
let CLEANING = false;
let STOP_BODY = '';
let BREACH_REASON = '';

// Sample globals (mirror bash SAMPLE_* variables)
let SAMPLE_ACHIEVED = 0;
let SAMPLE_P50_MS = '';
let SAMPLE_P95_MS = '';
let SAMPLE_P99_MS = '';
let SAMPLE_MAX_MS = '';
let SAMPLE_HIKARI_ACTIVE = '';
let SAMPLE_HIKARI_PENDING = '';
let SAMPLE_HIKARI_MAX = '';
let SAMPLE_TOMCAT_BUSY = '';
let SAMPLE_GC_PAUSE = '';
let SAMPLE_CPU = '';
let SAMPLE_MEM = '';
let SAMPLE_COUNT = 0;
let SAMPLE_TRACES_OK = false;

// Result arrays
const RESULT_ROWS = [];
const RESULT_WORKERS = [];
const RESULT_RATES = [];
const RESULT_ACHIEVED_ARR = [];
const RESULT_BREACH = [];
const RESULT_REASON = [];
const RESULT_VERIFIER = [];
const RESULT_P50 = [];
const RESULT_P95 = [];
const RESULT_P99 = [];
const RESULT_MAX = [];
const RESULT_HIKARI_ACTIVE = [];
const RESULT_HIKARI_PENDING = [];
const RESULT_HIKARI_MAX = [];
const RESULT_TOMCAT_BUSY = [];
const RESULT_CPU = [];
const RESULT_MEM = [];

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------
function sleep(ms) { return new Promise((r) => setTimeout(r, ms)); }

function nowSeconds() { return Math.floor(Date.now() / 1000); }

function log(msg) {
  const now = new Date();
  const h = String(now.getHours()).padStart(2, '0');
  const m = String(now.getMinutes()).padStart(2, '0');
  const s = String(now.getSeconds()).padStart(2, '0');
  console.log(`[${h}:${m}:${s}] ${msg}`);
}

function die(msg) {
  console.error(`ERROR: ${msg}`);
  process.exit(1);
}

function requireCommand(cmd) {
  try {
    execSync(`command -v "${cmd}"`, { stdio: 'pipe', encoding: 'utf8' });
  } catch (_) {
    die(`Required command not found: ${cmd}`);
  }
}

function readTail(file, n) {
  try {
    const content = fs.readFileSync(file, 'utf8');
    const lines = content.split('\n');
    return lines.slice(-n).join('\n');
  } catch (_) {
    return '';
  }
}

function lpad(s, len) {
  s = String(s);
  return s.length >= len ? s : s + ' '.repeat(len - s.length);
}

// ---------------------------------------------------------------------------
// Port helpers (replaces the python3 logic in the bash script)
// ---------------------------------------------------------------------------
function tryConnect(port, host) {
  return new Promise((resolve) => {
    const sock = new net.Socket();
    sock.setTimeout(1000);
    sock.on('error', () => resolve(false));
    sock.on('timeout', () => { sock.destroy(); resolve(false); });
    sock.connect(port, host, () => { sock.end(); resolve(true); });
  });
}

async function portIsFree(port) {
  const results = await Promise.all([
    tryConnect(port, '127.0.0.1'),
    tryConnect(port, '::1'),
  ]);
  return !results.some((r) => r);
}

async function findFreePort() {
  while (true) {
    const candidate = await new Promise((resolve, reject) => {
      const sock = new net.Socket();
      sock.on('error', reject);
      sock.bind(0, '127.0.0.1', () => {
        const port = sock.address().port;
        sock.close(() => resolve(port));
      });
    });
    if (await portIsFree(candidate)) {
      return candidate;
    }
  }
}

// ---------------------------------------------------------------------------
// Process helpers
// ---------------------------------------------------------------------------
async function waitForProcessHttp(proc, url, timeout, label, logFile) {
  const deadline = nowSeconds() + timeout;
  while (nowSeconds() < deadline) {
    if (proc.exitCode !== null) {
      const tail = readTail(logFile, 40);
      throw new Error(`${label} exited before becoming ready. Log tail:\n${tail}`);
    }
    try {
      const res = await fetch(url, { signal: AbortSignal.timeout(4000) });
      if (res.ok) return;
    } catch (_) {}
    await sleep(1000);
  }
  const tail = readTail(logFile, 40);
  throw new Error(`${label} did not become ready at ${url}. Log tail:\n${tail}`);
}

async function stopProcess(proc) {
  if (!proc) return;
  if (proc.exitCode !== null) return;
  proc.kill('SIGTERM');
  await waitForExit(proc, 5000);
  if (proc.exitCode === null) {
    proc.kill('SIGKILL');
  }
  await waitForExit(proc, 5000);
}

function waitForExit(proc, timeoutMs) {
  return new Promise((resolve) => {
    if (proc.exitCode !== null) { resolve(); return; }
    const t = setTimeout(() => resolve(), timeoutMs);
    proc.once('exit', () => { clearTimeout(t); resolve(); });
  });
}

// ---------------------------------------------------------------------------
// Cleanup
// ---------------------------------------------------------------------------
async function cleanup() {
  if (CLEANING) return;
  CLEANING = true;

  console.log('\nCleaning up…');
  try {
    await fetch(`${EMITTER_URL}/stop`, {
      method: 'POST',
      signal: AbortSignal.timeout(5000),
    }).catch(() => {});
  } catch (_) {}

  await stopProcess(EMITTER_PROC);
  await stopProcess(JAVA_PROC);

  if (PG_CONTAINER_ID) {
    try {
      execSync(`docker rm -f ${PG_CONTAINER_ID}`, { stdio: 'pipe' });
    } catch (_) {}
    console.log('  PostgreSQL container removed.');
  }
  try { fs.unlinkSync(EMITTER_BIN); } catch (_) {}
  try { fs.unlinkSync(MISSING_METRICS_FILE); } catch (_) {}

  console.log('Cleanup done.');
}

process.on('SIGINT', async () => {
  console.log('\nCtrl+C received — cleaning up…');
  await cleanup();
  process.exit(130);
});
process.on('SIGTERM', async () => {
  await cleanup();
  process.exit(143);
});

// ---------------------------------------------------------------------------
// Infrastructure: PostgreSQL, Java server, Go emitter
// ---------------------------------------------------------------------------
async function startPostgres() {
  log('Starting isolated PostgreSQL container…');
  const id = execSync(
    `docker run -d --name "${PG_CONTAINER_NAME}" ` +
    `-e POSTGRES_DB=tracer -e POSTGRES_USER=tracer -e POSTGRES_PASSWORD=tracer ` +
    `-p 127.0.0.1::5432 ` +
    `"${POSTGRES_IMAGE}"`,
    { stdio: 'pipe', encoding: 'utf8' }
  ).trim();
  PG_CONTAINER_ID = id;

  const portOut = execSync(`docker port "${PG_CONTAINER_ID}" 5432/tcp`, {
    stdio: 'pipe',
    encoding: 'utf8',
  }).trim();
  const m = portOut.match(/.*:(\d+)/);
  if (!m) {
    die('Could not determine mapped PostgreSQL port');
  }
  POSTGRES_PORT = parseInt(m[1], 10);
  log(`  PostgreSQL mapped to localhost:${POSTGRES_PORT}`);

  for (let i = 0; i < 60; i++) {
    try {
      execSync(
        `docker exec "${PG_CONTAINER_ID}" pg_isready -U tracer -d tracer`,
        { stdio: 'pipe', encoding: 'utf8' }
      );
      log('  PostgreSQL ready.');
      return;
    } catch (_) {
      await sleep(1000);
    }
  }
  die('PostgreSQL did not become ready in 60s');
}

async function startJavaServer() {
  log('Building Java ingest server…');
  const mavenLog = fs.createWriteStream(JAVA_LOG, { flags: 'w' });
  try {
    execSync('./mvnw package -DskipTests -q', {
      cwd: SCRIPT_DIR,
      stdio: ['ignore', mavenLog, mavenLog],
    });
  } catch (e) {
    const tail = readTail(JAVA_LOG, 60);
    console.error(tail);
    die('Maven package failed');
  } finally {
    mavenLog.end();
  }

  const jar = path.join(SCRIPT_DIR, 'target', 'tracer-0.0.1-SNAPSHOT.jar');
  if (!fs.existsSync(jar)) {
    die(`Expected Java jar not found: ${jar}`);
  }

  if (await portIsFree(8080)) {
    SERVER_PORT = 8080;
  } else {
    SERVER_PORT = await findFreePort();
    log(`  Port 8080 is occupied; using ${SERVER_PORT}.`);
  }
  SERVER_URL = `http://localhost:${SERVER_PORT}`;

  const env = {
    ...process.env,
    SPRING_DATASOURCE_URL: `jdbc:postgresql://localhost:${POSTGRES_PORT}/tracer`,
    SPRING_DATASOURCE_USERNAME: 'tracer',
    SPRING_DATASOURCE_PASSWORD: 'tracer',
    EVICTION_WINDOW_SECONDS: String(WINDOW_SECONDS),
    MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE: '*',
    SERVER_PORT: String(SERVER_PORT),
  };

  log(`Starting Java ingest server on ${SERVER_URL}…`);
  const javaLogStream = fs.createWriteStream(JAVA_LOG, { flags: 'w' });
  const proc = spawn('java', ['-jar', jar], {
    cwd: SCRIPT_DIR,
    env,
    stdio: ['ignore', javaLogStream, javaLogStream],
  });
  JAVA_PID = proc.pid;
  JAVA_PROC = proc;

  await waitForProcessHttp(
    proc,
    `${SERVER_URL}/actuator/metrics`,
    JAVA_STARTUP_TIMEOUT,
    'Java Actuator metrics endpoint',
    JAVA_LOG
  );
  log('  Java server ready.');
  return proc;
}

async function startEmitterServer() {
  log('Building Go emitter trigger server…');
  execSync(`go build -o "${EMITTER_BIN}" ./cmd/emitter`, {
    cwd: EMITTER_DIR,
    stdio: 'inherit',
  });

  if (await portIsFree(8082)) {
    EMITTER_PORT = 8082;
  } else {
    EMITTER_PORT = await findFreePort();
    log(`  Port 8082 is occupied; using ${EMITTER_PORT}.`);
  }
  EMITTER_URL = `http://localhost:${EMITTER_PORT}`;

  log(`Starting emitter trigger server on ${EMITTER_URL}…`);
  const env = {
    ...process.env,
    TARGET_URL: SERVER_URL,
    EMITTER_LISTEN_ADDR: `:${EMITTER_PORT}`,
    WORKERS: '20',
    DURATION: '0',
    VERIFY: 'true',
  };
  const emitterLogStream = fs.createWriteStream(EMITTER_LOG, { flags: 'w' });
  const proc = spawn(EMITTER_BIN, [], {
    cwd: EMITTER_DIR,
    env,
    stdio: ['ignore', emitterLogStream, emitterLogStream],
  });
  EMITTER_PID = proc.pid;
  EMITTER_PROC = proc;

  await waitForProcessHttp(
    proc,
    `${EMITTER_URL}/health`,
    EMITTER_STARTUP_TIMEOUT,
    'Emitter trigger server',
    EMITTER_LOG
  );
  log('  Emitter server ready.');
}

// ---------------------------------------------------------------------------
// HTTP helpers
// ---------------------------------------------------------------------------
async function postJson(url, payload = null) {
  const init = {
    method: 'POST',
    signal: AbortSignal.timeout(180000),
  };
  if (payload) {
    init.headers = { 'Content-Type': 'application/json' };
    init.body = payload;
  }
  const res = await fetch(url, init);
  return res.text();
}

async function resetDatabaseIfSupported() {
  let status;
  try {
    const res = await fetch(`${SERVER_URL}/reset`, {
      method: 'POST',
      signal: AbortSignal.timeout(5000),
    });
    status = res.status;
  } catch (_) {
    status = null;
  }
  if (status !== 404 && !(status >= 200 && status < 300)) {
    log(`WARNING: database reset endpoint returned HTTP ${status ?? 'unreachable'}.`);
  }
}

async function toggleEviction(action) {
  const endpoint = action === 'enable' ? '/eviction/enable' : '/eviction/disable';
  let status;
  try {
    const res = await fetch(`${SERVER_URL}${endpoint}`, {
      method: 'POST',
      signal: AbortSignal.timeout(5000),
    });
    status = res.status;
  } catch (_) {
    status = null;
  }
  if (!(status >= 200 && status < 300)) {
    log(`WARNING: ${endpoint} returned HTTP ${status ?? 'unreachable'}.`);
    return false;
  }
  return true;
}

// ---------------------------------------------------------------------------
// Emitter control API
// ---------------------------------------------------------------------------
async function startEmitter(workers, rate) {
  const payload = JSON.stringify({
    target: SERVER_URL,
    workers,
    rate,
    duration: '0',
    window: WINDOW_SECONDS,
    disorder: DISORDER,
    batch: BATCH,
    verify: VERIFY,
  });
  try {
    await postJson(`${EMITTER_URL}/start`, payload);
  } catch (_) {
    die('POST /start failed');
  }
  log(`  /start workers=${workers} rate=${rate} window=${WINDOW_SECONDS}s verify=${VERIFY}`);
}

async function waitForSpanMetric() {
  const metricFile = path.join(TMPDIR, `tracer-loadtest-span-metric-${PID}.json`);
  let lastStatus = null;
  let lastBody = '';
  for (let i = 0; i < 20; i++) {
    let status;
    let body = '';
    try {
      const res = await fetch(
        `${SERVER_URL}/actuator/metrics/http.server.requests?tag=method:POST&tag=uri:/spans`,
        { signal: AbortSignal.timeout(5000) }
      );
      status = res.status;
      body = await res.text();
      fs.writeFileSync(metricFile, body);
    } catch (_) {
      status = null;
    }
    lastStatus = status;
    lastBody = body;

    if (status >= 200 && status < 300) {
      try {
        const obj = JSON.parse(body);
        const count = obj.measurements?.find((m) => m.statistic === 'COUNT')?.value;
        if (count !== undefined && String(count).match(/^[0-9]+(\.[0-9]+)?$/)) {
          try { fs.unlinkSync(metricFile); } catch (_) {}
          return;
        }
      } catch (_) {}
    }
    await sleep(1000);
  }
  try { fs.unlinkSync(metricFile); } catch (_) {}
  die(`No POST /spans Actuator request metric became available after 20s (HTTP ${lastStatus ?? 'unreachable'}): ${lastBody}`);
}

async function stopEmitter() {
  const stopFile = path.join(TMPDIR, `tracer-loadtest-stop-${PID}.json`);
  try {
    const text = await postJson(`${EMITTER_URL}/stop`);
    fs.writeFileSync(stopFile, text);
  } catch (_) {
    die('POST /stop failed');
  }
  STOP_BODY = fs.readFileSync(stopFile, 'utf8');
  try { fs.unlinkSync(stopFile); } catch (_) {}
  try {
    JSON.parse(STOP_BODY);
  } catch (_) {
    die(`Emitter /stop returned invalid JSON: ${STOP_BODY}`);
  }
}

async function waitForEmitter() {
  for (let i = 0; i < 15; i++) {
    let body = '';
    try {
      const res = await fetch(`${EMITTER_URL}/status`, { signal: AbortSignal.timeout(4000) });
      body = await res.text();
    } catch (_) {}
    try {
      const obj = JSON.parse(body);
      if (obj.running === false) return;
    } catch (_) {}
    await sleep(1000);
  }
  log('WARNING: emitter did not report stopped within 15s.');
}

// ---------------------------------------------------------------------------
// Metrics sampling (Spring Actuator)
// ---------------------------------------------------------------------------
async function metricJson(name, ...tags) {
  const metricFile = path.join(TMPDIR, `tracer-loadtest-metric-${PID}.json`);
  const qs = tags.map((t) => `tag=${encodeURIComponent(t)}`).join('&');
  const url = qs ? `${SERVER_URL}/actuator/metrics/${name}?${qs}` : `${SERVER_URL}/actuator/metrics/${name}`;

  let status;
  try {
    const res = await fetch(url, { signal: AbortSignal.timeout(8000) });
    status = res.status;
    const body = await res.text();
    fs.writeFileSync(metricFile, body);
    if (status >= 200 && status < 300) {
      try {
        const obj = JSON.parse(body);
        if (obj && typeof obj === 'object' && Array.isArray(obj.measurements)) {
          try { fs.unlinkSync(metricFile); } catch (_) {}
          return body;
        }
      } catch (_) {}
    }
  } catch (_) {
    status = null;
  }
  try { fs.unlinkSync(metricFile); } catch (_) {}
  return null;
}

async function optionalMetricJson(name) {
  const result = await metricJson(name);
  if (result !== null) {
    return result;
  }

  let alreadyLogged = false;
  try {
    const content = fs.readFileSync(MISSING_METRICS_FILE, 'utf8');
    alreadyLogged = content.split('\n').includes(name);
  } catch (_) {}
  if (!alreadyLogged) {
    log(`WARNING: optional metric ${name} is unavailable; reporting N/A.`);
    fs.appendFileSync(MISSING_METRICS_FILE, `${name}\n`);
  }
  return JSON.stringify({ measurements: [] });
}

function measurement(jsonStr, statistic) {
  try {
    const obj = JSON.parse(jsonStr);
    const m = obj.measurements?.find((x) => x.statistic === statistic);
    return m?.value ?? '';
  } catch (_) {
    return '';
  }
}

function secondsToMs(value = 0) {
  return (parseFloat(value) * 1000).toFixed(3);
}

async function sampleMetrics() {
  const currentTs = nowSeconds();
  let spanJson;
  try {
    spanJson = await metricJson('http.server.requests', 'method:POST', 'uri:/spans');
  } catch (_) {
    spanJson = null;
  }
  if (!spanJson) {
    SAMPLE_ERROR = 'required http.server.requests metric for POST /spans is unavailable';
    return false;
  }
  const count = measurement(spanJson, 'COUNT');
  if (!String(count).match(/^[0-9]+(\.[0-9]+)?$/)) {
    SAMPLE_ERROR = 'http.server.requests has no COUNT measurement for POST /spans';
    return false;
  }

  if (!WARNED_PERCENTILES) {
    const p50 = measurement(spanJson, 'P50');
    const p95 = measurement(spanJson, 'P95');
    const p99 = measurement(spanJson, 'P99');
    if (!p50 && !p95 && !p99) {
      log('Actuator /metrics does not expose percentiles; p50/p95/p99 will be N/A and the p99 threshold is skipped.');
      WARNED_PERCENTILES = true;
    }
  }

  const maxSeconds = measurement(spanJson, 'MAX');
  SAMPLE_MAX_MS = maxSeconds ? secondsToMs(maxSeconds) : '';

  const p99Seconds = measurement(spanJson, 'P99');
  SAMPLE_P99_MS = p99Seconds ? secondsToMs(p99Seconds) : '';

  const p50Seconds = measurement(spanJson, 'P50');
  SAMPLE_P50_MS = p50Seconds ? secondsToMs(p50Seconds) : '';

  const p95Seconds = measurement(spanJson, 'P95');
  SAMPLE_P95_MS = p95Seconds ? secondsToMs(p95Seconds) : '';

  const activeJson = await optionalMetricJson('hikaricp.connections.active');
  const pendingJson = await optionalMetricJson('hikaricp.connections.pending');
  const maxJson = await optionalMetricJson('hikaricp.connections.max');
  const tomcatJson = await optionalMetricJson('tomcat.threads.busy');
  const gcJson = await optionalMetricJson('jvm.gc.pause');
  const cpuJson = await optionalMetricJson('process.cpu.usage');
  const memJson = await optionalMetricJson('jvm.memory.used');

  SAMPLE_HIKARI_ACTIVE = measurement(activeJson, 'VALUE');
  SAMPLE_HIKARI_PENDING = measurement(pendingJson, 'VALUE');
  SAMPLE_HIKARI_MAX = measurement(maxJson, 'VALUE');
  SAMPLE_TOMCAT_BUSY = measurement(tomcatJson, 'VALUE');
  SAMPLE_GC_PAUSE = measurement(gcJson, 'MAX');
  SAMPLE_CPU = measurement(cpuJson, 'VALUE');
  SAMPLE_MEM = measurement(memJson, 'VALUE');

  let traceStatus;
  try {
    const res = await fetch(`${SERVER_URL}/traces?limit=50`, { signal: AbortSignal.timeout(5000) });
    traceStatus = res.status;
  } catch (_) {
    traceStatus = null;
  }
  SAMPLE_TRACES_OK = !!(traceStatus >= 200 && traceStatus < 300);

  SAMPLE_COUNT = String(count).split('.')[0];
  if (LAST_SAMPLE_TS !== '') {
    let delta = parseInt(SAMPLE_COUNT, 10) - parseInt(LAST_SPAN_COUNT, 10);
    if (delta < 0) delta = 0;
    let dt = currentTs - parseInt(LAST_SAMPLE_TS, 10);
    if (dt < 1) dt = 1;
    SAMPLE_ACHIEVED = parseFloat(((delta / dt) * BATCH).toFixed(3));
  } else {
    SAMPLE_ACHIEVED = 0;
  }
  LAST_SAMPLE_TS = String(currentTs);
  LAST_SPAN_COUNT = SAMPLE_COUNT;

  return true;
}

// ---------------------------------------------------------------------------
// Breach evaluation
// ---------------------------------------------------------------------------
function evaluateBreach(workers, rate) {
  let reasons = '';
  const target = workers * rate * BATCH;
  const throughputPct = target > 0 ? SAMPLE_ACHIEVED / target : 0;

  if (SAMPLE_TRACES_OK !== true) {
    reasons = 'error rate 100.0%';
  }

  if (SAMPLE_P99_MS !== '' && parseFloat(SAMPLE_P99_MS) > BREACH_POST_SPANS_P99_MS) {
    reasons = reasons ? `${reasons}; POST /spans p99 ${SAMPLE_P99_MS}ms` : `POST /spans p99 ${SAMPLE_P99_MS}ms`;
  }

  if (parseFloat(SAMPLE_HIKARI_PENDING || '0') > 0) {
    if (HIKARI_PENDING_SINCE === '') {
      HIKARI_PENDING_SINCE = String(nowSeconds());
    }
    if (nowSeconds() - parseInt(HIKARI_PENDING_SINCE, 10) >= BREACH_HIKARI_PENDING_SECONDS) {
      reasons = reasons ? `${reasons}; hikari pending >0 for ${BREACH_HIKARI_PENDING_SECONDS}s` : `hikari pending >0 for ${BREACH_HIKARI_PENDING_SECONDS}s`;
    }
  } else {
    HIKARI_PENDING_SINCE = '';
  }

  if (throughputPct < BREACH_THROUGHPUT_PCT) {
    const pctDisplay = Math.round(throughputPct * 100);
    const thresholdDisplay = Math.round(BREACH_THROUGHPUT_PCT * 100);
    reasons = reasons ? `${reasons}; throughput ${pctDisplay}% < ${thresholdDisplay}%` : `throughput ${pctDisplay}% < ${thresholdDisplay}%`;
  }

  if (reasons !== '') {
    BREACH_STREAK++;
    if (BREACH_STREAK >= BREACH_CONSECUTIVE_SAMPLES) {
      BREACH_REASON = reasons;
      return true;
    }
  } else {
    BREACH_STREAK = 0;
  }
  BREACH_REASON = '';
  return false;
}

// ---------------------------------------------------------------------------
// Result recording / output
// ---------------------------------------------------------------------------
function csvEscape(value) {
  return `"${String(value).replace(/"/g, '""')}"`;
}

function recordResult(workers, rate, verifierPassed, breach, reason) {
  const target = workers * rate * BATCH;
  const goodput = target > 0 ? SAMPLE_ACHIEVED / target : 0;
  const row = [
    workers, rate, target, SAMPLE_ACHIEVED, SAMPLE_P50_MS, SAMPLE_P95_MS, SAMPLE_P99_MS,
    SAMPLE_MAX_MS, 0, goodput.toFixed(6), SAMPLE_HIKARI_ACTIVE, SAMPLE_HIKARI_PENDING,
    SAMPLE_HIKARI_MAX, SAMPLE_TOMCAT_BUSY, SAMPLE_CPU, SAMPLE_MEM, verifierPassed,
    csvEscape(reason),
  ].join(',');
  RESULT_ROWS.push(row);
  RESULT_WORKERS.push(workers);
  RESULT_RATES.push(rate);
  RESULT_ACHIEVED_ARR.push(SAMPLE_ACHIEVED);
  RESULT_BREACH.push(breach);
  RESULT_REASON.push(reason);
  RESULT_VERIFIER.push(verifierPassed);
  RESULT_P50.push(SAMPLE_P50_MS);
  RESULT_P95.push(SAMPLE_P95_MS);
  RESULT_P99.push(SAMPLE_P99_MS);
  RESULT_MAX.push(SAMPLE_MAX_MS);
  RESULT_HIKARI_ACTIVE.push(SAMPLE_HIKARI_ACTIVE);
  RESULT_HIKARI_PENDING.push(SAMPLE_HIKARI_PENDING);
  RESULT_HIKARI_MAX.push(SAMPLE_HIKARI_MAX);
  RESULT_TOMCAT_BUSY.push(SAMPLE_TOMCAT_BUSY);
  RESULT_CPU.push(SAMPLE_CPU);
  RESULT_MEM.push(SAMPLE_MEM);
}

async function runStep(workers, rate, warmup) {
  if (warmup) {
    console.log(`\n=== WARM-UP workers=${workers} rate=${rate} ===`);
  } else {
    console.log(`\n=== STEP workers=${workers} rate=${rate} ===`);
  }

  await resetDatabaseIfSupported();
  await startEmitter(workers, rate);
  await waitForSpanMetric();

  const endAt = nowSeconds() + STEP_SECONDS;
  while (nowSeconds() < endAt) {
    if (!(await sampleMetrics())) {
      log(`ERROR: ${SAMPLE_ERROR}`);
      await stopEmitter();
      await waitForEmitter();
      return 2;
    }
    if (!warmup && evaluateBreach(workers, rate)) {
      log(`BREACH during step: ${BREACH_REASON}`);
      await stopEmitter();
      await waitForEmitter();
      if (!warmup) {
        recordResult(workers, rate, 'N/A', true, BREACH_REASON);
      }
      return 1;
    }
    await sleep(SAMPLE_SECONDS * 1000);
  }

  await stopEmitter();
  await waitForEmitter();

  const verifierObj = JSON.parse(STOP_BODY).verify ?? {};
  let verifierPassed;
  if (VERIFY === true) {
    verifierPassed = verifierObj.passed === true;
  } else {
    verifierPassed = true;
  }

  if (verifierPassed !== true) {
    log(`Verifier failed: ${JSON.stringify(verifierObj)}`);
    if (!warmup) {
      recordResult(workers, rate, false, true, 'verifier failed');
    }
    return 1;
  }

  const target = workers * rate * BATCH;
  log(`achieved=${SAMPLE_ACHIEVED}/${target} spans/s p99=${SAMPLE_P99_MS ?? 'N/A'} ms verifier=PASS`);
  if (!warmup) {
    recordResult(workers, rate, true, false, '');
  }
  return 0;
}

function printResults() {
  console.log('');
  const w = (s, len) => lpad(s, len);
  console.log(
    w('workers', 8) + w('rate', 6) + w('target', 10) + w('achieved', 12) +
    w('p50', 8) + w('p95', 8) + w('p99', 8) + w('max', 10) +
    w('error', 8) + w('goodput', 8) + w('hikariA', 8) + w('hikariP', 8) + w('breach', 12)
  );
  for (let i = 0; i < RESULT_ROWS.length; i++) {
    const p50 = RESULT_P50[i] ?? 'N/A';
    const p95 = RESULT_P95[i] ?? 'N/A';
    const p99 = RESULT_P99[i] ?? 'N/A';
    const max = RESULT_MAX[i] ?? 'N/A';
    const target = RESULT_WORKERS[i] * RESULT_RATES[i] * BATCH;
    const goodputPct = target > 0 ? Math.round(RESULT_ACHIEVED_ARR[i] / target * 100) : 0;
    console.log(
      w(RESULT_WORKERS[i], 8) + w(RESULT_RATES[i], 6) + w(target, 10) +
      w(RESULT_ACHIEVED_ARR[i], 12) + w(p50, 8) + w(p95, 8) + w(p99, 8) + w(max, 10) +
      w('0', 8) + w(`${goodputPct}%`, 8) +
      w(RESULT_HIKARI_ACTIVE[i] ?? 'N/A', 8) + w(RESULT_HIKARI_PENDING[i] ?? 'N/A', 8) +
      w(RESULT_REASON[i] ?? '-', 12)
    );
  }
}

function writeCsv() {
  const header =
    'workers,rate,target_spans_s,achieved_spans_s,p50_ms,p95_ms,p99_ms,max_ms,' +
    'error_pct,goodput,hikari_active,hikari_pending,hikari_max,tomcat_busy,' +
    'cpu_usage,mem_used,verifier_passed,breach_reason';
  const lines = [header, ...RESULT_ROWS].join('\n') + '\n';
  fs.writeFileSync(OUTPUT_FILE, lines);
  log(`Wrote ${OUTPUT_FILE}`);
}

function printSummary() {
  let lastGood = -1;
  let firstBad = -1;
  for (let i = 0; i < RESULT_BREACH.length; i++) {
    if (RESULT_BREACH[i] === true) {
      firstBad = i;
      break;
    }
    lastGood = i;
  }

  console.log('\n=== SUMMARY ===');
  if (lastGood >= 0) {
    console.log(
      `Knee candidate (highest passed): workers=${RESULT_WORKERS[lastGood]} rate=${RESULT_RATES[lastGood]} ` +
      `achieved=${RESULT_ACHIEVED_ARR[lastGood]} spans/s`
    );
  } else {
    console.log('No level passed completely.');
  }
  if (firstBad >= 0) {
    console.log(
      `First level that broke: workers=${RESULT_WORKERS[firstBad]} rate=${RESULT_RATES[firstBad]} ` +
      `reason: ${RESULT_REASON[firstBad]}`
    );
  } else {
    console.log('No level broke during the ramp.');
  }
}

function usage() {
  console.log(`Usage: ${path.basename(process.argv[1])} [options]

Runs PostgreSQL, the Java ingest server, and the Go emitter, then ramps load.

Options:
  --quick                 Run one short, low-load level (useful for validation)
  --step-seconds N        Duration of each ramp level (default: ${STEP_SECONDS})
  --sample-seconds N      Seconds between metric samples (default: ${SAMPLE_SECONDS})
  --output PATH           CSV output path (default: ${OUTPUT_FILE})
  --help                  Show this help

Environment overrides:
  LOADTEST_STEP_SECONDS, LOADTEST_SAMPLE_SECONDS, LOADTEST_OUTPUT`);
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------
async function main() {
  // Parse arguments
  const args = process.argv.slice(2);
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    switch (a) {
      case '--quick':
        QUICK = true;
        break;
      case '--step-seconds':
        if (i + 1 >= args.length) die('--step-seconds requires a value');
        STEP_SECONDS = Number(args[++i]);
        break;
      case '--sample-seconds':
        if (i + 1 >= args.length) die('--sample-seconds requires a value');
        SAMPLE_SECONDS = Number(args[++i]);
        break;
      case '--output':
        if (i + 1 >= args.length) die('--output requires a path');
        OUTPUT_FILE = args[++i];
        break;
      case '--help':
      case '-h':
        usage();
        process.exit(0);
      default:
        die(`Unknown option: ${a}`);
    }
  }

  // Environment overrides
  if (process.env.LOADTEST_STEP_SECONDS) STEP_SECONDS = Number(process.env.LOADTEST_STEP_SECONDS);
  if (process.env.LOADTEST_SAMPLE_SECONDS) SAMPLE_SECONDS = Number(process.env.LOADTEST_SAMPLE_SECONDS);
  if (process.env.LOADTEST_OUTPUT) OUTPUT_FILE = process.env.LOADTEST_OUTPUT;

  // Validation
  if (!String(STEP_SECONDS).match(/^[0-9]+$/) || STEP_SECONDS <= 0) {
    die('step duration must be a positive whole number of seconds');
  }
  if (!String(SAMPLE_SECONDS).match(/^[0-9]+$/) || SAMPLE_SECONDS <= 0) {
    die('sample interval must be a positive whole number of seconds');
  }

  // Quick mode
  if (QUICK) {
    LEVEL_WORKERS.length = 0;
    LEVEL_RATES.length = 0;
    LEVEL_WORKERS.push(2);
    LEVEL_RATES.push(1);
    STEP_SECONDS = 8;
    SAMPLE_SECONDS = 2;
    WINDOW_SECONDS = 30;
    BATCH = 2;
    BREACH_THROUGHPUT_PCT = 0;
  }

  // Required commands
  for (const cmd of ['docker', 'python3', 'java', 'go']) {
    requireCommand(cmd);
  }
  const mvnwPath = path.join(SCRIPT_DIR, 'mvnw');
  try {
    fs.accessSync(mvnwPath, fs.constants.X_OK);
  } catch (_) {
    die(`Maven wrapper is missing or not executable: ${mvnwPath}`);
  }

  console.log('======================================================================');
  console.log('  tracer Bash load test');
  console.log('======================================================================');
  log(`step duration : ${STEP_SECONDS}s`);
  log(`sample interval: ${SAMPLE_SECONDS}s`);
  log(`output        : ${OUTPUT_FILE}`);

  await startPostgres();
  await startJavaServer();
  await startEmitterServer();

  log('Enabling eviction…');
  await toggleEviction('enable').catch(() => {});

  log('Warm-up step…');
  let warmupStatus;
  try {
    warmupStatus = await runStep(LEVEL_WORKERS[0], LEVEL_RATES[0], true);
  } catch (_) {
    warmupStatus = 2;
  }
  if (warmupStatus >= 2) {
    die('Warm-up failed due to a metrics error');
  }
  BREACH_STREAK = 0;
  HIKARI_PENDING_SINCE = '';
  LAST_SAMPLE_TS = '';
  LAST_SPAN_COUNT = '';

  for (let i = 0; i < LEVEL_WORKERS.length; i++) {
    let status;
    try {
      status = await runStep(LEVEL_WORKERS[i], LEVEL_RATES[i], false);
    } catch (_) {
      status = 2;
    }
    if (status >= 2) {
      die('Load step failed due to a metrics error');
    }
    if (status === 1) {
      log(`Ramp aborted at workers=${RESULT_WORKERS[RESULT_WORKERS.length - 1]} rate=${RESULT_RATES[RESULT_RATES.length - 1]}`);
      break;
    }
  }

  printResults();
  writeCsv();
  printSummary();
}

main().catch(async (err) => {
  console.error('Fatal:', err.message ?? err);
  await cleanup();
  process.exit(1);
});
