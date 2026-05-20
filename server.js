'use strict';

/**
 * Virtual Sitex Devices (VSD) — server.js
 *
 * Simulates 1 Access Point + 3 Nodes against the live Sitex environment.
 * Dashboard: http://localhost:3000
 *
 * Run:  npm install && npm start
 */

const express    = require('express');
const { WebSocketServer, WebSocket } = require('ws');
const axios      = require('axios');
const http       = require('http');
const path       = require('path');
const { parseApConfig, parseNodesConfig, buildLogFile, buildRegisterRecord, STATUS_FLAGS } = require('./devices/binaryUtils');

// ── Configuration ──────────────────────────────────────────────────────────────

const CONFIG = {
  PORT:            3000,
  FUNCTIONS_URL:   'http://beta.sitexinsight.nl',
  MGMT_API_URL:    'https://sitex-backend-dev.azurewebsites.net/api',

  AP: {
    uid:  'AA00550001',    // 10-char hex UID — auto-creates in Sitex on first contact
    name: 'VSD-AP-001',
  },

  NODES: [
    {
      uid:             'FA000001',   // Must be exactly 8 hex chars (4 bytes in binary log format)
      name:            'Sensor-A · Ambient',
      logTypeCode:     2,     // 2 = WPT1000 in log binary format
      configTypeCode:  2,     // 2 = WPT in node config binary format
      baseTemp:        22.0,
      variance:        2.5,
    },
    {
      uid:             'FA000002',
      name:            'Sensor-B · Cold Room',
      logTypeCode:     2,
      configTypeCode:  2,
      baseTemp:        4.0,
      variance:        1.5,
    },
    {
      uid:             'FA000003',
      name:            'Sensor-C · Server Room',
      logTypeCode:     2,
      configTypeCode:  2,
      baseTemp:        26.0,
      variance:        3.5,
    },
  ],

  // Demo mode caps — VSD ignores the live AP config values for intervals
  // and uses these shorter values so you can see activity without waiting 15 minutes.
  // Set DEMO_MODE: false to use the real device config values from Sitex.
  DEMO_MODE: true,
  DEMO_HEARTBEAT_SECS:    60,   // heartbeat every 1 minute
  DEMO_LOG_INTERVAL_SECS: 90,   // log upload every 90 seconds
  DEMO_MEASURE_SECS:      20,   // temperature reading every 20 seconds

  // How long to wait after first log upload before re-fetching node config
  // (gives Sitex queue time to process and auto-create node records)
  NODE_CONFIG_RETRY_DELAY_MS: 15000,   // 15 seconds

  MAX_LOG_ENTRIES: 2000,
  REQUEST_TIMEOUT_MS: 15000,
};

// ── Application State ──────────────────────────────────────────────────────────

const state = {
  ap: {
    uid:                 CONFIG.AP.uid,
    name:                CONFIG.AP.name,
    status:              'starting',   // starting | online | error | offline
    lastHeartbeat:       null,
    lastLog:             null,
    lastConfigFetch:     null,
    heartbeatSeconds:    CONFIG.DEFAULT_HEARTBEAT_SECS,
    logIntervalSeconds:  CONFIG.DEFAULT_LOG_INTERVAL_SECS,
    config:              null,
    nodesConfig:         [],
    heartbeatCount:      0,
    logCount:            0,
    errorCount:          0,
    nextHeartbeat:       null,
    nextLog:             null,
    isFirstLog:          true,
  },

  nodes: CONFIG.NODES.map(n => ({
    uid:             n.uid,
    name:            n.name,
    logTypeCode:     n.logTypeCode,
    configTypeCode:  n.configTypeCode,
    baseTemp:        n.baseTemp,
    variance:        n.variance,
    measureInterval: CONFIG.DEMO_MEASURE_SECS,  // always demo speed
    status:          'active',
    currentTemp:     n.baseTemp,
    readings:        [],  // buffered since last upload
    history:         [],  // last 200 readings for display
    readingCount:    0,
    alarmMode:       'none',  // 'none' | 'high' | 'low'
    powerState:      'on',    // 'on' | 'off'
    nodeConfig:      null,    // populated from GET /ap/nodes binary response
  })),

  auth: {
    token:    null,
    email:    null,
    loggedIn: false,
  },

  logs:          [],
  logIdCounter:  0,
};

// ── Timer handles ──────────────────────────────────────────────────────────────

const timers = {
  heartbeat:    null,
  log:          null,
  measurements: [],
};

// ── Express + WebSocket ────────────────────────────────────────────────────────

const app    = express();
const server = http.createServer(app);
const wss    = new WebSocketServer({ server });

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// ── Helpers ────────────────────────────────────────────────────────────────────

function broadcast(msg) {
  const payload = JSON.stringify(msg);
  wss.clients.forEach(c => { if (c.readyState === WebSocket.OPEN) c.send(payload); });
}

function addLog(deviceId, direction, message, detail = '', status = 'ok') {
  const entry = {
    id:        ++state.logIdCounter,
    deviceId,
    direction, // 'out' | 'in' | 'info' | 'error' | 'warn'
    message,
    detail,
    status,    // 'ok' | 'error' | 'warn' | 'info'
    timestamp: new Date().toISOString(),
  };

  state.logs.unshift(entry);
  if (state.logs.length > CONFIG.MAX_LOG_ENTRIES) state.logs.pop();

  broadcast({ type: 'log', entry });

  const arrow = direction === 'out' ? '→' : direction === 'in' ? '←' : '·';
  const ts = new Date().toTimeString().slice(0, 8);
  console.log(`[${ts}] [${String(deviceId).padEnd(12)}] ${arrow} ${message}${detail ? '  ' + detail : ''}`);

  return entry;
}

function secondsUntil(iso) {
  if (!iso) return null;
  return Math.max(0, Math.round((new Date(iso) - Date.now()) / 1000));
}

// ── Temperature simulation — random walk ──────────────────────────────────────

function simulateTemp(node) {
  if (node.alarmMode === 'high') {
    // Use Sitex-configured threshold if fetched, otherwise Sitex default (40°C)
    const threshold = (node.nodeConfig && node.nodeConfig.tempHigh != null)
      ? node.nodeConfig.tempHigh : 40;
    return Math.round((threshold + 0.5 + Math.random() * 2.5) * 10) / 10;
  }
  if (node.alarmMode === 'low') {
    // Use Sitex-configured threshold if fetched, otherwise Sitex default (-40°C)
    const threshold = (node.nodeConfig && node.nodeConfig.tempLow != null)
      ? node.nodeConfig.tempLow : -40;
    return Math.round((threshold - 0.5 - Math.random() * 2.5) * 10) / 10;
  }
  // Normal random walk with mean-reversion toward baseTemp
  const drift      = (Math.random() - 0.5) * 0.8;
  const reversion  = (node.baseTemp - node.currentTemp) * 0.12;
  let   next       = node.currentTemp + drift + reversion;
  const lo         = node.baseTemp - node.variance;
  const hi         = node.baseTemp + node.variance;
  next = Math.max(lo, Math.min(hi, next));
  return Math.round(next * 10) / 10;
}

// ── Device operations ──────────────────────────────────────────────────────────

async function sendHeartbeat() {
  const url = `${CONFIG.FUNCTIONS_URL}/ap/hb?uid=${state.ap.uid}`;
  addLog('AP', 'out', 'Heartbeat', `GET /ap/hb`);
  try {
    const res = await axios.get(url, { timeout: CONFIG.REQUEST_TIMEOUT_MS, responseType: 'text' });
    state.ap.status        = 'online';
    state.ap.lastHeartbeat = new Date().toISOString();
    state.ap.heartbeatCount++;
    addLog('AP', 'in', `Heartbeat OK`, `${res.status}  "${String(res.data).trim()}"`, 'ok');
  } catch (err) {
    state.ap.status = 'error';
    state.ap.errorCount++;
    addLog('AP', 'in', 'Heartbeat failed', errMsg(err), 'error');
  }
  scheduleNextHeartbeat();
  broadcastApState();
}

async function fetchConfig() {
  const url = `${CONFIG.FUNCTIONS_URL}/ap/config?uid=${state.ap.uid}`;
  addLog('AP', 'out', 'Fetch AP config', `GET /ap/config`);
  try {
    const res    = await axios.get(url, { responseType: 'arraybuffer', timeout: CONFIG.REQUEST_TIMEOUT_MS });
    const buf    = Buffer.from(res.data);
    const parsed = parseApConfig(buf);

    if (parsed) {
      state.ap.config          = parsed;
      state.ap.lastConfigFetch = new Date().toISOString();

      if (CONFIG.DEMO_MODE) {
        // Demo mode: ignore the server's long intervals, use fast demo values
        state.ap.heartbeatSeconds   = CONFIG.DEMO_HEARTBEAT_SECS;
        state.ap.logIntervalSeconds = CONFIG.DEMO_LOG_INTERVAL_SECS;
        addLog('AP', 'in', 'Config OK',
          `${buf.length}B  ServerHB=${parsed.heartbeatSeconds}s  ServerLog=${parsed.maxLogTime}s  ` +
          `DemoHB=${CONFIG.DEMO_HEARTBEAT_SECS}s  DemoLog=${CONFIG.DEMO_LOG_INTERVAL_SECS}s  NTP=${parsed.ntpServer}`,
          'ok');
      } else {
        // Live mode: use the actual server config values
        if (parsed.heartbeatSeconds > 0) state.ap.heartbeatSeconds  = parsed.heartbeatSeconds;
        if (parsed.maxLogTime      > 0)  state.ap.logIntervalSeconds = parsed.maxLogTime;
        addLog('AP', 'in', 'Config OK',
          `${buf.length}B  HB=${parsed.heartbeatSeconds}s  MaxLogTime=${parsed.maxLogTime}s  NTP=${parsed.ntpServer}`,
          'ok');
      }
    } else {
      addLog('AP', 'in', 'Config parse failed', `${buf.length}B received but could not parse`, 'warn');
    }
  } catch (err) {
    addLog('AP', 'in', 'Config fetch failed', errMsg(err), 'error');
  }
  broadcastApState();
}

async function fetchNodesConfig() {
  const url = `${CONFIG.FUNCTIONS_URL}/ap/nodes?uid=${state.ap.uid}`;
  addLog('AP', 'out', 'Fetch node config', `GET /ap/nodes`);
  try {
    const res  = await axios.get(url, { responseType: 'arraybuffer', timeout: CONFIG.REQUEST_TIMEOUT_MS });
    const buf  = Buffer.from(res.data);
    if (buf.length === 0) {
      addLog('AP', 'in', 'Node config: empty (nodes not yet registered)', `0 bytes`, 'warn');
    } else {
      const nodes = parseNodesConfig(buf);
      state.ap.nodesConfig = nodes;
      addLog('AP', 'in', `Node config OK`,
        `${buf.length}B  ${nodes.length} node(s) registered in Sitex`, 'ok');

      // Map temperature settings from Sitex onto each VSD node by UID
      for (const vsdNode of state.nodes) {
        const cfg = nodes.find(n => n.uid.toUpperCase() === vsdNode.uid.toUpperCase());
        if (cfg && cfg.config) {
          vsdNode.nodeConfig = cfg.config;
          const lo = cfg.config.tempLow  != null ? `${cfg.config.tempLow}°C`  : '—';
          const hi = cfg.config.tempHigh != null ? `${cfg.config.tempHigh}°C` : '—';
          addLog(vsdNode.uid, 'in', 'Node config applied',
            `TempLow=${lo}  TempHigh=${hi}  MeasureIntv=${cfg.config.measurementIntervals ?? '—'}s`, 'ok');
        }
      }
    }
  } catch (err) {
    addLog('AP', 'in', 'Node config fetch failed', errMsg(err), 'error');
  }
  broadcastApState();
}

async function uploadLog(isFirst = false) {
  // Collect all buffered readings from nodes
  const readings = [];
  for (const node of state.nodes) {
    for (const r of node.readings) {
      readings.push({
        nodeUID:      node.uid,
        nodeTypeCode: node.logTypeCode,
        temperature:  r.temperature,
        timestamp:    r.timestamp,
      });
    }
    node.readings = []; // clear buffer after collecting
  }

  if (readings.length === 0) {
    addLog('AP', 'info', 'Log skipped — no buffered readings', '', 'info');
    scheduleNextLog();
    return;
  }

  // Build binary log file (include REGISTER records on first upload)
  const logBuf = buildLogFile(readings, isFirst);
  const url    = `${CONFIG.FUNCTIONS_URL}/ap/log?uid=${state.ap.uid}`;

  // Summarise per node
  const nodeCounts = {};
  readings.forEach(r => { nodeCounts[r.nodeUID] = (nodeCounts[r.nodeUID] || 0) + 1; });
  const summary = Object.entries(nodeCounts)
    .map(([uid, n]) => `${uid}×${n}`)
    .join('  ');

  // Count binary records (event records add 1 extra per unique node on first upload)
  const uniqueNodeCount = Object.keys(nodeCounts).length;
  const binaryRecordCount = readings.length + (isFirst ? uniqueNodeCount : 0);

  addLog('AP', 'out', `Upload log`,
    `POST /ap/log  |  ${binaryRecordCount} records  |  ${logBuf.length}B  |  ${summary}`, 'info');

  // Log per node: event record (first upload only) + temperature readings
  for (const node of state.nodes) {
    const cnt = nodeCounts[node.uid] || 0;
    if (isFirst && nodeCounts[node.uid]) {
      addLog(node.uid, 'out', `Event record (0x30)`,
        `Register — first discovery by Sitex`, 'info');
    }
    if (cnt > 0) {
      const last = readings.filter(r => r.nodeUID === node.uid).pop();
      addLog(node.uid, 'out', `Included in log`,
        `${cnt} reading(s)  last=${last?.temperature}°C`, 'info');
    }
  }

  try {
    const res = await axios.post(url, logBuf, {
      headers: {
        'Content-Type':   'application/octet-stream',
        'Content-Length': logBuf.length,
      },
      responseType: 'text',
      timeout:      30_000,
    });
    state.ap.lastLog  = new Date().toISOString();
    state.ap.logCount++;
    state.ap.isFirstLog = false;
    addLog('AP', 'in', `Log upload OK`, `${res.status}  "${String(res.data).trim()}"`, 'ok');
  } catch (err) {
    state.ap.errorCount++;
    addLog('AP', 'in', 'Log upload failed', errMsg(err), 'error');
  }

  scheduleNextLog();
  broadcastApState();
}

// ── Timer management ───────────────────────────────────────────────────────────

function scheduleNextHeartbeat() {
  if (timers.heartbeat) clearTimeout(timers.heartbeat);
  const secs = Math.max(10, state.ap.heartbeatSeconds);
  state.ap.nextHeartbeat = new Date(Date.now() + secs * 1000).toISOString();
  timers.heartbeat = setTimeout(sendHeartbeat, secs * 1000);
}

function scheduleNextLog() {
  if (timers.log) clearTimeout(timers.log);
  const secs = Math.max(30, state.ap.logIntervalSeconds);
  state.ap.nextLog = new Date(Date.now() + secs * 1000).toISOString();
  timers.log = setTimeout(() => uploadLog(false), secs * 1000);
}

function startMeasurementTimers() {
  timers.measurements.forEach(t => clearInterval(t));
  timers.measurements = [];

  for (const node of state.nodes) {
    const ms = Math.max(10, node.measureInterval) * 1000;
    const t  = setInterval(() => {
      const temp = simulateTemp(node);
      node.currentTemp = temp;
      node.readings.push({ temperature: temp, timestamp: new Date() });
      node.history.unshift({ temperature: temp, timestamp: new Date().toISOString() });
      if (node.history.length > 200) node.history.pop();
      node.readingCount++;

      addLog(node.uid, 'info', `Reading: ${temp}°C`,
        `buffered=${node.readings.length}  total=${node.readingCount}${node.alarmMode !== 'none' ? `  ⚠ ALARM:${node.alarmMode.toUpperCase()}` : ''}`, 'info');

      broadcast({ type: 'nodeUpdate', uid: node.uid, temp, pendingReadings: node.readings.length, alarmMode: node.alarmMode });
    }, ms);
    timers.measurements.push(t);
  }
}

// ── Broadcast helpers ──────────────────────────────────────────────────────────

function broadcastApState() {
  broadcast({ type: 'apUpdate', ap: apSummary() });
}

function apSummary() {
  return {
    uid:                state.ap.uid,
    name:               state.ap.name,
    status:             state.ap.status,
    lastHeartbeat:      state.ap.lastHeartbeat,
    lastLog:            state.ap.lastLog,
    lastConfigFetch:    state.ap.lastConfigFetch,
    heartbeatSeconds:   state.ap.heartbeatSeconds,
    logIntervalSeconds: state.ap.logIntervalSeconds,
    config:             state.ap.config,
    nodesConfig:        state.ap.nodesConfig,
    heartbeatCount:     state.ap.heartbeatCount,
    logCount:           state.ap.logCount,
    errorCount:         state.ap.errorCount,
    nextHeartbeat:      state.ap.nextHeartbeat,
    nextLog:            state.ap.nextLog,
  };
}

function nodesSummary() {
  return state.nodes.map(n => ({
    uid:             n.uid,
    name:            n.name,
    logTypeCode:     n.logTypeCode,
    status:          n.status,
    currentTemp:     n.currentTemp,
    baseTemp:        n.baseTemp,
    measureInterval: n.measureInterval,
    pendingReadings: n.readings.length,
    readingCount:    n.readingCount,
    history:         n.history.slice(0, 50),
    variance:        n.variance,
    configTypeCode:  n.configTypeCode,
    alarmMode:       n.alarmMode,
    powerState:      n.powerState,
    nodeConfig:      n.nodeConfig,
  }));
}

function errMsg(err) {
  if (err.response) return `HTTP ${err.response.status}  ${JSON.stringify(err.response.data || '').slice(0, 120)}`;
  if (err.code)     return `${err.code}: ${err.message}`;
  return err.message || String(err);
}

// ── Startup sequence ───────────────────────────────────────────────────────────

async function initialize() {
  addLog('AP', 'info', '━━ VSD Starting Up ━━',
    `AP=${state.ap.uid}  Nodes=${state.nodes.map(n => n.uid).join(' ')}`, 'info');

  // Seed each node with one initial reading before first log upload
  for (const node of state.nodes) {
    const t = node.baseTemp;
    node.currentTemp = t;
    node.readings.push({ temperature: t, timestamp: new Date() });
    node.history.unshift({ temperature: t, timestamp: new Date().toISOString() });
    addLog(node.uid, 'info', `Initial reading seeded`, `${t}°C`, 'info');
  }

  // Step 1 — fetch config (auto-creates AP in Sitex if new UID)
  await fetchConfig();
  await delay(1500);

  // Step 2 — upload initial log (auto-creates nodes in Sitex)
  addLog('AP', 'info', 'Uploading registration log', 'This registers all 3 nodes in Sitex', 'info');
  await uploadLog(true);   // true = include REGISTER records
  await delay(1500);

  // Step 3 — first heartbeat
  await sendHeartbeat();
  await delay(800);

  // Step 4 — fetch node config (first attempt; nodes may still be in Sitex's processing queue)
  await fetchNodesConfig();

  // Step 5 — start all timers
  startMeasurementTimers();
  scheduleNextHeartbeat();
  scheduleNextLog();

  addLog('AP', 'info', '━━ VSD Ready ━━',
    `HB every ${state.ap.heartbeatSeconds}s  |  Log every ${state.ap.logIntervalSeconds}s  |  Measure every ${state.nodes[0].measureInterval}s`,
    'ok');

  addLog('AP', 'info',
    `⚠ NODES: created in Sitex but set to ForceDisconnected by default`,
    `Go to Sitex UI → find AP ${state.ap.uid} → enable each node to start saving readings`,
    'warn');

  broadcast({ type: 'initialized', ap: apSummary(), nodes: nodesSummary() });

  // Auto-retry node config after the Sitex queue has had time to process the log
  setTimeout(async () => {
    addLog('AP', 'info', 'Auto re-fetching node config', `(${CONFIG.NODE_CONFIG_RETRY_DELAY_MS/1000}s after startup)`, 'info');
    await fetchNodesConfig();
    broadcast({ type: 'apUpdate', ap: apSummary() });
  }, CONFIG.NODE_CONFIG_RETRY_DELAY_MS);

  // Second retry at 60s to catch slow queue processing
  setTimeout(async () => {
    if (!state.ap.nodesConfig || state.ap.nodesConfig.length === 0) {
      addLog('AP', 'info', 'Second node config retry', '60s after startup', 'info');
      await fetchNodesConfig();
      broadcast({ type: 'apUpdate', ap: apSummary() });
    }
  }, 60000);
}

function delay(ms) { return new Promise(r => setTimeout(r, ms)); }

// ── Express REST API ───────────────────────────────────────────────────────────

// --- Device state ---
app.get('/api/devices', (_req, res) => {
  res.json({ ap: apSummary(), nodes: nodesSummary() });
});

app.get('/api/logs', (req, res) => {
  const { deviceId, limit = 200 } = req.query;
  const filtered = deviceId
    ? state.logs.filter(l => l.deviceId === deviceId)
    : state.logs;
  res.json(filtered.slice(0, Number(limit)));
});

// --- Manual triggers ---
app.post('/api/trigger/heartbeat', async (_req, res) => {
  addLog('AP', 'info', '[Manual] Force heartbeat', '', 'info');
  await sendHeartbeat();
  res.json({ ok: true });
});

app.post('/api/trigger/log', async (_req, res) => {
  addLog('AP', 'info', '[Manual] Force log upload', 'Generating one reading per node', 'info');
  for (const node of state.nodes) {
    const temp = simulateTemp(node);
    node.currentTemp = temp;
    node.readings.push({ temperature: temp, timestamp: new Date() });
    node.history.unshift({ temperature: temp, timestamp: new Date().toISOString() });
    node.readingCount++;
    broadcast({ type: 'nodeUpdate', uid: node.uid, temp, pendingReadings: node.readings.length });
  }
  await uploadLog(false);
  res.json({ ok: true });
});

app.post('/api/trigger/config', async (_req, res) => {
  addLog('AP', 'info', '[Manual] Re-fetch config', '', 'info');
  await fetchConfig();
  await fetchNodesConfig();
  broadcast({ type: 'nodesUpdate', nodes: nodesSummary() });
  res.json({ ok: true });
});

app.post('/api/trigger/alarm', async (req, res) => {
  const { uid, mode } = req.body || {};
  const node = state.nodes.find(n => n.uid === uid);
  if (!node) return res.status(404).json({ error: 'Node not found' });
  if (!['high', 'low', 'none'].includes(mode)) return res.status(400).json({ error: 'Invalid mode' });
  node.alarmMode = mode;

  if (mode === 'none') {
    addLog(node.uid, 'info', 'Alarm simulation stopped', 'Returning to normal temperature range', 'info');
  } else {
    const flags     = mode === 'high' ? STATUS_FLAGS.TempHigh : STATUS_FLAGS.TempLow;
    const flagName  = mode === 'high' ? 'TempHigh (0x0008)' : 'TempLow (0x0004)';
    const threshold = mode === 'high'
      ? (node.nodeConfig?.tempHigh != null ? `above ${node.nodeConfig.tempHigh}°C` : 'above base+variance')
      : (node.nodeConfig?.tempLow  != null ? `below ${node.nodeConfig.tempLow}°C`  : 'below base-variance');

    addLog(node.uid, 'out', `⚠ Alarm event (0x30)`,
      `Sending status record  flags=${flagName}  (${threshold})`, 'warn');

    const record = buildRegisterRecord(node.uid, node.logTypeCode, new Date(), flags);
    const url = `${CONFIG.FUNCTIONS_URL}/ap/log?uid=${state.ap.uid}`;
    try {
      const r = await axios.post(url, record, {
        headers: { 'Content-Type': 'application/octet-stream', 'Content-Length': record.length },
        responseType: 'text',
        timeout: 30_000,
      });
      addLog(node.uid, 'in', `Alarm event uploaded`,
        `${r.status}  "${String(r.data).trim()}"  flags=${flagName}`, 'ok');
    } catch (err) {
      addLog(node.uid, 'in', `Alarm event upload failed`, errMsg(err), 'error');
    }
  }

  broadcast({ type: 'nodeUpdate', uid: node.uid, temp: node.currentTemp,
    pendingReadings: node.readings.length, alarmMode: node.alarmMode });
  res.json({ ok: true });
});

app.post('/api/trigger/power', async (req, res) => {
  const { uid, state: powerState } = req.body || {};
  const node = state.nodes.find(n => n.uid === uid);
  if (!node) return res.status(404).json({ error: 'Node not found' });
  if (!['on', 'off'].includes(powerState)) return res.status(400).json({ error: 'state must be "on" or "off"' });

  node.powerState = powerState;
  const flags = powerState === 'on' ? STATUS_FLAGS.PowerOn : STATUS_FLAGS.PowerOff;
  const flagName = powerState === 'on' ? 'PowerOn (0x0001)' : 'PowerOff (0x0002)';

  addLog(node.uid, 'out', `Power ${powerState.toUpperCase()} event`,
    `Sending 0x30 status record  flags=${flagName}`, 'info');

  // Build and immediately upload a single status record for this node
  const record = buildRegisterRecord(node.uid, node.logTypeCode, new Date(), flags);
  const url = `${CONFIG.FUNCTIONS_URL}/ap/log?uid=${state.ap.uid}`;
  try {
    const r = await axios.post(url, record, {
      headers: { 'Content-Type': 'application/octet-stream', 'Content-Length': record.length },
      responseType: 'text',
      timeout: 30_000,
    });
    addLog(node.uid, 'in', `Power event uploaded`,
      `${r.status}  "${String(r.data).trim()}"  flags=${flagName}`, 'ok');
  } catch (err) {
    addLog(node.uid, 'in', `Power event upload failed`, errMsg(err), 'error');
    return res.status(502).json({ error: errMsg(err) });
  }

  broadcast({ type: 'nodeUpdate', uid: node.uid, temp: node.currentTemp,
    pendingReadings: node.readings.length, alarmMode: node.alarmMode, powerState: node.powerState });
  res.json({ ok: true });
});

// --- Sitex auth (OTP flow) ---
app.post('/api/auth/send-otp', async (req, res) => {
  try {
    const r = await axios.post(`${CONFIG.MGMT_API_URL}/auth/send-otp`,
      { email: req.body.email }, { timeout: CONFIG.REQUEST_TIMEOUT_MS });
    res.json(r.data);
  } catch (err) {
    res.status(err.response?.status || 500).json(err.response?.data || { message: err.message });
  }
});

app.post('/api/auth/verify-otp', async (req, res) => {
  try {
    const r = await axios.post(`${CONFIG.MGMT_API_URL}/auth/verify-otp`,
      req.body, { timeout: CONFIG.REQUEST_TIMEOUT_MS });

    if (r.data?.data?.accessToken) {
      state.auth.token    = r.data.data.accessToken;
      state.auth.email    = req.body.email;
      state.auth.loggedIn = true;
      addLog('AP', 'info', 'Logged in to Sitex management API', state.auth.email, 'ok');
      broadcast({ type: 'authUpdate', loggedIn: true, email: state.auth.email });
    }
    res.json(r.data);
  } catch (err) {
    res.status(err.response?.status || 500).json(err.response?.data || { message: err.message });
  }
});

app.post('/api/auth/logout', (_req, res) => {
  state.auth.token    = null;
  state.auth.email    = null;
  state.auth.loggedIn = false;
  broadcast({ type: 'authUpdate', loggedIn: false });
  res.json({ ok: true });
});

// --- Live Sitex data (requires auth) ---

app.get('/api/live/ap', async (_req, res) => {
  if (!state.auth.token) return res.status(401).json({ message: 'Not logged in to Sitex' });
  try {
    const r = await axios.get(
      `${CONFIG.MGMT_API_URL}/accesspoints/${state.ap.uid}`,
      { headers: authHeader(), timeout: CONFIG.REQUEST_TIMEOUT_MS }
    );
    res.json(r.data);
  } catch (err) {
    res.status(err.response?.status || 500).json(err.response?.data || { message: err.message });
  }
});

app.get('/api/live/nodes', async (_req, res) => {
  if (!state.auth.token) return res.status(401).json({ message: 'Not logged in to Sitex' });
  try {
    const r = await axios.get(
      `${CONFIG.MGMT_API_URL}/accesspoints/${state.ap.uid}/nodes`,
      { headers: authHeader(), timeout: CONFIG.REQUEST_TIMEOUT_MS }
    );
    res.json(r.data);
  } catch (err) {
    res.status(err.response?.status || 500).json(err.response?.data || { message: err.message });
  }
});

app.get('/api/live/temperatures/:nodeUid', async (req, res) => {
  if (!state.auth.token) return res.status(401).json({ message: 'Not logged in to Sitex' });
  try {
    const from = new Date(Date.now() - 24 * 60 * 60 * 1000).toISOString();
    const to   = new Date().toISOString();
    const r    = await axios.get(
      `${CONFIG.MGMT_API_URL}/nodes/get-node-temperatures/${req.params.nodeUid}` +
      `?fromDate=${from}&toDate=${to}&temperatureLogPageNumber=1&temperatureLogPageSize=100`,
      { headers: authHeader(), timeout: CONFIG.REQUEST_TIMEOUT_MS }
    );
    res.json(r.data);
  } catch (err) {
    res.status(err.response?.status || 500).json(err.response?.data || { message: err.message });
  }
});

app.get('/api/live/alarms', async (_req, res) => {
  if (!state.auth.token) return res.status(401).json({ message: 'Not logged in to Sitex' });
  try {
    const r = await axios.get(
      `${CONFIG.MGMT_API_URL}/alarm-notifications?accessPointUid=${state.ap.uid}&pageSize=50`,
      { headers: authHeader(), timeout: CONFIG.REQUEST_TIMEOUT_MS }
    );
    res.json(r.data);
  } catch (err) {
    res.status(err.response?.status || 500).json(err.response?.data || { message: err.message });
  }
});

app.get('/api/auth/status', (_req, res) => {
  res.json({ loggedIn: state.auth.loggedIn, email: state.auth.email });
});

function authHeader() {
  return { Authorization: `Bearer ${state.auth.token}` };
}

// ── WebSocket ──────────────────────────────────────────────────────────────────

wss.on('connection', ws => {
  // Send full state snapshot on connect
  ws.send(JSON.stringify({
    type:  'init',
    ap:    apSummary(),
    nodes: nodesSummary(),
    auth:  { loggedIn: state.auth.loggedIn, email: state.auth.email },
    logs:  state.logs.slice(0, 150),
  }));
});

// ── Start ──────────────────────────────────────────────────────────────────────

server.listen(CONFIG.PORT, () => {
  console.log('\n╔══════════════════════════════════════════════════╗');
  console.log('║        Virtual Sitex Devices  (VSD)              ║');
  console.log(`║   Dashboard → http://localhost:${CONFIG.PORT}             ║`);
  console.log(`║   Sitex     → ${CONFIG.FUNCTIONS_URL}  ║`);
  console.log(`║   AP UID    → ${CONFIG.AP.uid}                  ║`);
  console.log('╚══════════════════════════════════════════════════╝\n');

  initialize().catch(err => {
    console.error('Initialization error:', err.message);
  });
});
