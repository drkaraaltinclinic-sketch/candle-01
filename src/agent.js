/**
 * CANDLE-01 — Candlestick Pattern Reader
 * Data: Hyperliquid Info API (native candles, same venue as execution)
 * Detects the classic pattern families deterministically on 1H + 4H:
 *   Single:  Doji (plain/dragonfly/gravestone) · Hammer · Hanging Man ·
 *            Inverted Hammer · Shooting Star · Marubozu
 *   Double:  Engulfing · Harami · Piercing Line · Dark Cloud Cover · Tweezers
 *   Triple:  Morning/Evening Star · Three White Soldiers · Three Black Crows
 * Scoring is BIDIRECTIONAL by design: patterns that confirm a direction add,
 * patterns that contradict it subtract. The read is a vote, never a cheer.
 * PHASE 1 CONSTITUTION: OBSERVE-ONLY. CANDLE-01 publishes reads; it holds no
 * court power until its reads are validated against realized outcomes.
 */

const express = require('express');
const { WebSocketServer, WebSocket } = require('ws');
const fetch = require('node-fetch');
const http = require('http');
const cors = require('cors');
const path = require('path');

// ─── Config ──────────────────────────────────────────────────────────────────
const PORT = process.env.PORT || 3026;
const GECKO_URL = process.env.GECKO_URL || 'wss://gecko-01-agent-production.up.railway.app/?agent=CANDLE-01';
const HL_API = process.env.HL_API || 'https://api.hyperliquid.xyz/info';
const ASSETS_RAW = (process.env.ASSETS || 'BTC,ETH,SOL,HYPE,XRP,ADA,LINK,AVAX,DOGE').trim();
const ALL_MODE = ASSETS_RAW.toUpperCase() === 'ALL';
let ASSETS = ALL_MODE ? [] : ASSETS_RAW.split(',').map(s => s.trim());
const MAX_ASSETS = parseInt(process.env.MAX_ASSETS || '30');
const SCAN_PACING_MS = parseInt(process.env.SCAN_PACING_MS || (ALL_MODE ? '1100' : '300'));
const TIMEFRAMES = (process.env.TIMEFRAMES || '1h,4h').split(',').map(s => s.trim());
const SCAN_INTERVAL_MS = parseInt(process.env.SCAN_INTERVAL_MS || '300000'); // 5 min

// ─── State ───────────────────────────────────────────────────────────────────
const state = {
  startTime: Date.now(), geckoConnected: false,
  scanCount: 0, readCount: 0, patternCount: 0,
  reads: {},          // `${coin}:${tf}` → latest read
  errors: [],
};

// ─── Candle Anatomy ──────────────────────────────────────────────────────────
const body = c => Math.abs(c.c - c.o);
const range = c => c.h - c.l;
const upWick = c => c.h - Math.max(c.o, c.c);
const loWick = c => Math.min(c.o, c.c) - c.l;
const isBull = c => c.c > c.o;
const isBear = c => c.c < c.o;

// Trend context over the prior 10 candles — patterns mean different things at
// tops vs bottoms (a hammer shape in an uptrend is a hanging man, not a hammer).
function trendAt(candles, i) {
  if (i < 10) return 'FLAT';
  const chg = (candles[i].c - candles[i - 10].c) / candles[i - 10].c;
  return chg <= -0.01 ? 'DOWN' : chg >= 0.01 ? 'UP' : 'FLAT';
}

// ─── Pattern Detection (all thresholds are textbook-standard ratios) ─────────
function singleCandle(candles, i, trend) {
  const c = candles[i], out = [];
  const r = range(c); if (r <= 0) return out;
  const b = body(c), uw = upWick(c), lw = loWick(c);

  if (b <= 0.1 * r) { // Doji family — indecision
    if (lw >= 0.6 * r && uw <= 0.15 * r) out.push({ name: 'DRAGONFLY_DOJI', dir: trend === 'DOWN' ? 'BULL' : 'NEUTRAL', weight: trend === 'DOWN' ? 0.5 : 0 });
    else if (uw >= 0.6 * r && lw <= 0.15 * r) out.push({ name: 'GRAVESTONE_DOJI', dir: trend === 'UP' ? 'BEAR' : 'NEUTRAL', weight: trend === 'UP' ? 0.5 : 0 });
    else out.push({ name: 'DOJI', dir: 'NEUTRAL', weight: 0 });
    return out; // a doji is not simultaneously a marubozu/hammer
  }
  if (b >= 0.9 * r) out.push({ name: isBull(c) ? 'MARUBOZU_BULL' : 'MARUBOZU_BEAR', dir: isBull(c) ? 'BULL' : 'BEAR', weight: 1 });
  if (lw >= 2 * b && uw <= Math.max(0.5 * b, 0.05 * r)) { // hammer shape
    if (trend === 'DOWN') out.push({ name: 'HAMMER', dir: 'BULL', weight: 1 });
    else if (trend === 'UP') out.push({ name: 'HANGING_MAN', dir: 'BEAR', weight: 1 });
  }
  if (uw >= 2 * b && lw <= Math.max(0.5 * b, 0.05 * r)) { // inverted hammer shape
    if (trend === 'UP') out.push({ name: 'SHOOTING_STAR', dir: 'BEAR', weight: 1 });
    else if (trend === 'DOWN') out.push({ name: 'INVERTED_HAMMER', dir: 'BULL', weight: 0.5 });
  }
  return out;
}

function doubleCandle(candles, i, trend) {
  if (i < 1) return [];
  const p = candles[i - 1], c = candles[i], out = [];
  if (range(p) <= 0 || range(c) <= 0) return out;

  // Engulfing — current body swallows the prior body, opposite colors
  if (isBear(p) && isBull(c) && c.o <= p.c && c.c >= p.o && body(c) > body(p))
    out.push({ name: 'ENGULFING_BULL', dir: 'BULL', weight: 1.5 });
  if (isBull(p) && isBear(c) && c.o >= p.c && c.c <= p.o && body(c) > body(p))
    out.push({ name: 'ENGULFING_BEAR', dir: 'BEAR', weight: 1.5 });

  // Harami — small body inside the prior big body, at trend extremes
  if (trend === 'DOWN' && isBear(p) && isBull(c) && c.o > p.c && c.c < p.o && body(c) <= 0.6 * body(p))
    out.push({ name: 'HARAMI_BULL', dir: 'BULL', weight: 1 });
  if (trend === 'UP' && isBull(p) && isBear(c) && c.o < p.c && c.c > p.o && body(c) <= 0.6 * body(p))
    out.push({ name: 'HARAMI_BEAR', dir: 'BEAR', weight: 1 });

  // Piercing / Dark Cloud — close beyond the prior midpoint (24/7 venue: open-at-close, no gap requirement)
  const pMid = (p.o + p.c) / 2;
  if (trend === 'DOWN' && isBear(p) && isBull(c) && c.o <= p.c && c.c > pMid && c.c < p.o)
    out.push({ name: 'PIERCING_LINE', dir: 'BULL', weight: 1.5 });
  if (trend === 'UP' && isBull(p) && isBear(c) && c.o >= p.c && c.c < pMid && c.c > p.o)
    out.push({ name: 'DARK_CLOUD_COVER', dir: 'BEAR', weight: 1.5 });

  // Tweezers — matched extremes (0.1% tolerance), color flip
  if (trend === 'DOWN' && isBear(p) && isBull(c) && Math.abs(p.l - c.l) <= 0.001 * p.l)
    out.push({ name: 'TWEEZER_BOTTOM', dir: 'BULL', weight: 1 });
  if (trend === 'UP' && isBull(p) && isBear(c) && Math.abs(p.h - c.h) <= 0.001 * p.h)
    out.push({ name: 'TWEEZER_TOP', dir: 'BEAR', weight: 1 });

  return out;
}

function tripleCandle(candles, i, trend) {
  if (i < 2) return [];
  const A = candles[i - 2], B = candles[i - 1], C = candles[i], out = [];
  if (range(A) <= 0 || range(B) <= 0 || range(C) <= 0) return out;

  // Morning / Evening Star — big move, indecision, strong reversal past the midpoint
  if (trend === 'DOWN' && isBear(A) && body(A) >= 0.5 * range(A) && body(B) <= 0.3 * body(A) && isBull(C) && C.c > (A.o + A.c) / 2)
    out.push({ name: 'MORNING_STAR', dir: 'BULL', weight: 2 });
  if (trend === 'UP' && isBull(A) && body(A) >= 0.5 * range(A) && body(B) <= 0.3 * body(A) && isBear(C) && C.c < (A.o + A.c) / 2)
    out.push({ name: 'EVENING_STAR', dir: 'BEAR', weight: 2 });

  // Three White Soldiers / Three Black Crows — sustained conviction
  const soldier = x => isBull(x) && body(x) >= 0.5 * range(x);
  const crow = x => isBear(x) && body(x) >= 0.5 * range(x);
  if (soldier(A) && soldier(B) && soldier(C) && B.c > A.c && C.c > B.c && B.o >= A.o && B.o <= A.c && C.o >= B.o && C.o <= B.c)
    out.push({ name: 'THREE_WHITE_SOLDIERS', dir: 'BULL', weight: 2 });
  if (crow(A) && crow(B) && crow(C) && B.c < A.c && C.c < B.c && B.o <= A.o && B.o >= A.c && C.o <= B.o && C.o >= B.c)
    out.push({ name: 'THREE_BLACK_CROWS', dir: 'BEAR', weight: 2 });

  return out;
}

function detectAt(candles, i) {
  const trend = trendAt(candles, i);
  return { trend, patterns: [...singleCandle(candles, i, trend), ...doubleCandle(candles, i, trend), ...tripleCandle(candles, i, trend)] };
}

// Net read: BULL weights add, BEAR weights subtract — bidirectional by construction.
function netRead(coin, tf, candles) {
  if (candles.length < 15) return null;
  const i = candles.length - 2; // last CLOSED candle — the forming candle repaints and is never read
  const { trend, patterns } = detectAt(candles, i);
  let score = 0;
  patterns.forEach(p => { score += p.dir === 'BULL' ? p.weight : p.dir === 'BEAR' ? -p.weight : 0; });
  score = Math.max(-3, Math.min(3, +score.toFixed(2)));
  const bias = score >= 1.5 ? 'STRONG_BULL' : score >= 0.5 ? 'BULL' : score <= -1.5 ? 'STRONG_BEAR' : score <= -0.5 ? 'BEAR' : 'NEUTRAL';
  const read = {
    asset: coin, tf: tf.toUpperCase(), trend, patterns, score, bias,
    price: candles[i].c, candleTime: new Date(candles[i].t).toISOString(),
    updated: new Date().toISOString(),
  };
  state.reads[`${coin}:${tf}`] = read;
  return read;
}

// ─── Hyperliquid Fetch ───────────────────────────────────────────────────────
async function fetchCandles(coin, interval) {
  const lookbackMs = interval === '4h' ? 40 * 4 * 3600e3 : 40 * 3600e3;
  const body = { type: 'candleSnapshot', req: { coin, interval, startTime: Date.now() - lookbackMs, endTime: Date.now() } };
  const res = await fetch(HL_API, {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body), timeout: 15000,
  });
  if (!res.ok) throw new Error(`Hyperliquid ${res.status} for ${coin} ${interval}`);
  const raw = await res.json();
  if (!Array.isArray(raw)) throw new Error(`Unexpected response for ${coin}`);
  return raw.map(k => ({ t: k.t, o: +k.o, h: +k.h, l: +k.l, c: +k.c, v: +k.v }));
}

async function fetchUniverse() {
  const res = await fetch(HL_API, {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ type: 'metaAndAssetCtxs' }), timeout: 15000,
  });
  if (!res.ok) throw new Error(`Hyperliquid universe ${res.status}`);
  const [meta, ctxs] = await res.json();
  return meta.universe
    .map((u, i) => ({ name: u.name, vol: parseFloat(ctxs[i]?.dayNtlVlm || 0), delisted: !!u.isDelisted }))
    .filter(u => !u.delisted && u.vol > 0)
    .sort((a, b) => b.vol - a.vol)
    .slice(0, MAX_ASSETS)
    .map(u => u.name);
}

async function scanAll() {
  state.scanCount++;
  if (ALL_MODE) {
    try { ASSETS = await fetchUniverse(); }
    catch (err) { if (!ASSETS.length) return; }
  }
  emit('SYS', 'candle.scan.start', { scan: state.scanCount, assets: ASSETS.length, timeframes: TIMEFRAMES });
  let ok = 0, failed = 0;
  for (const coin of ASSETS) {
    for (const tf of TIMEFRAMES) {
      try {
        const candles = await fetchCandles(coin, tf);
        const read = netRead(coin, tf, candles);
        if (read) {
          ok++; state.readCount++;
          state.patternCount += read.patterns.length;
          emit('READ', 'candle.read', read, read.bias.startsWith('STRONG') ? 'HIGH' : 'INFO');
          if (read.patterns.length) toHub('CANDLE', 'candle.read', read); // hub hears only actual detections
        }
        await new Promise(r => setTimeout(r, SCAN_PACING_MS));
      } catch (err) {
        failed++;
        state.errors.push({ time: new Date().toISOString(), coin, tf, message: err.message });
        state.errors = state.errors.slice(-15);
      }
    }
  }
  emit('SYS', 'candle.scan.complete', { scan: state.scanCount, reads: ok, failed, patternsTotal: state.patternCount });
}

// ─── App / Bus / GECKO ───────────────────────────────────────────────────────
const app = express(); app.use(cors()); app.use(express.json());
app.use(express.static(path.join(__dirname, '..', 'public')));
const server = http.createServer(app);
const wss = new WebSocketServer({ server });
function broadcast(e) { const p = JSON.stringify({ ...e, agentId: 'CANDLE-01', timestamp: new Date().toISOString() }); wss.clients.forEach(c => { if (c.readyState === WebSocket.OPEN) c.send(p); }); }
function emit(type, topic, data, severity = 'INFO') { broadcast({ type, topic, data, severity }); console.log(`[${new Date().toISOString()}] [${type}] [${topic}] ${JSON.stringify(data).substring(0, 120)}`); }

let geckoWs = null;
function toHub(type, topic, data) {
  if (geckoWs && geckoWs.readyState === WebSocket.OPEN) {
    try { geckoWs.send(JSON.stringify({ type, topic, agentId: 'CANDLE-01', data, timestamp: new Date().toISOString() })); } catch (e) {}
  }
}
function connectGecko() {
  geckoWs = new WebSocket(GECKO_URL);
  geckoWs.on('open', () => { state.geckoConnected = true; emit('SYS', 'candle.gecko.connected', {}); });
  geckoWs.on('close', () => { state.geckoConnected = false; setTimeout(connectGecko, 5000); });
  geckoWs.on('error', () => {});
  geckoWs.on('message', () => {});
}
connectGecko();
setInterval(() => {
  if (geckoWs?.readyState === WebSocket.OPEN) {
    geckoWs.send(JSON.stringify({ type: 'PING' }));
    geckoWs.send(JSON.stringify({ type: 'STATUS', agentId: 'CANDLE-01', stats: { reads: state.readCount, scans: state.scanCount, patterns: state.patternCount, mode: 'observe-only' } }));
  }
}, 15000);

wss.on('connection', ws => {
  ws.send(JSON.stringify({
    type: 'SYS', topic: 'candle.handshake', agentId: 'CANDLE-01', timestamp: new Date().toISOString(),
    data: {
      geckoConnected: state.geckoConnected, phase: 'OBSERVE-ONLY',
      assets: ASSETS, timeframes: TIMEFRAMES, reads: state.reads,
      stats: { uptime: Date.now() - state.startTime, scans: state.scanCount, reads: state.readCount, patterns: state.patternCount },
    },
  }));
  ws.on('message', raw => {
    try {
      const m = JSON.parse(raw.toString());
      if (m.type === 'PING') ws.send(JSON.stringify({ type: 'PONG', agentId: 'CANDLE-01' }));
      if (m.type === 'SCAN') scanAll();
    } catch (e) {}
  });
});

app.get('/health', (_, res) => res.json({
  agent: 'CANDLE-01', status: 'LIVE', phase: 'OBSERVE-ONLY', geckoConnected: state.geckoConnected,
  uptime: Date.now() - state.startTime, scans: state.scanCount, reads: state.readCount,
  patterns: state.patternCount, assets: ASSETS, timeframes: TIMEFRAMES, errors: state.errors.slice(-3),
}));
app.get('/reads', (_, res) => res.json({ agent: 'CANDLE-01', timestamp: new Date().toISOString(), reads: state.reads }));
app.get('/read/:coin', (req, res) => {
  const out = {};
  TIMEFRAMES.forEach(tf => { const r = state.reads[`${req.params.coin.toUpperCase()}:${tf}`]; if (r) out[tf] = r; });
  if (!Object.keys(out).length) return res.status(404).json({ error: 'No read for coin' });
  res.json(out);
});
app.post('/scan', (_, res) => { scanAll(); res.json({ ok: true, message: 'Scan started' }); });

server.listen(PORT, () => {
  console.log('\n╔════════════════════════════════════════════════╗');
  console.log('║   CANDLE-01 — Candlestick Pattern Reader       ║');
  console.log('║   Venue: Hyperliquid · 16 pattern families     ║');
  console.log('╚════════════════════════════════════════════════╝\n');
  console.log(`  HTTP  →  http://localhost:${PORT}  ·  /reads /read/:coin /health`);
  console.log(ALL_MODE ? `  Assets →  ALL (top ${MAX_ASSETS} by 24h volume)` : `  Assets →  ${ASSETS.join(', ')}`);
  console.log(`  Scan  →  every ${SCAN_INTERVAL_MS / 60000} min · reads on last CLOSED candle only`);
  console.log(`  Law   →  Phase 1: reads are published, court power is earned\n`);
  scanAll();
  setInterval(scanAll, SCAN_INTERVAL_MS);
});
process.on('SIGTERM', () => process.exit(0)); process.on('SIGINT', () => process.exit(0));
