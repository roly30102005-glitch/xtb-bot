/**
 * XTB Bot — trading automat prin API-ul oficial xAPI (xStation5)
 * Demo implicit. Sursa de adevăr pentru poziții este contul XTB, nu fișierul local.
 */
const express = require('express');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

const app = express();
const PORT = process.env.PORT || 3000;
const STATE_FILE = path.join(__dirname, 'state.json');
const SELF_URL = process.env.RENDER_EXTERNAL_URL || `http://localhost:${PORT}`;
const ACCESS_CODE = process.env.ACCESS_CODE || '';

app.use(express.json({ limit: '64kb' }));

// ============ CONSTANTE xAPI ============
const CMD = { BUY: 0, SELL: 1 };
const TYPE = { OPEN: 0, CLOSE: 2, MODIFY: 3 };
const WS_URL = {
  demo: ['wss://ws.xapi.pro/demo'],
  real: ['wss://ws.xapi.pro/real'],
};

// traduce codurile xAPI în mesaje clare pentru utilizator
function friendlyXtbError(msg) {
  const text = String(msg || '');
  const map = [
    [/BE004/i, 'XTB a refuzat conectarea: contul nu are acces API activat („Login disabled"). Folosește un cont CFD demo creat în aplicația xStation5 / mobilă.'],
    [/BE005/i, 'Număr de cont sau parolă greșită. Parola este cea a contului XTB (nu parola de email).'],
    [/EX017/i, 'Contul aparține altei platforme XTB. Botul are nevoie de un cont CFD (xStation5), nu de unul de investiții.'],
    [/BE006/i, 'Piața este închisă pentru acest instrument.'],
    [/BE009/i, 'Fonduri insuficiente în cont.'],
    [/401|403|404|Unexpected server response/i, 'Serverul XTB nu a răspuns. Verifică internetul și încearcă din nou.'],
    [/timeout/i, 'XTB nu a răspuns la timp. Verifică internetul și încearcă din nou.'],
  ];
  for (const [re, friendly] of map) if (re.test(text)) return friendly;
  return text;
}

// ============ CONFIG IMPLICIT ============
const DEFAULT_CONFIG = {
  mode: 'demo',
  symbols: ['EURUSD', 'GBPUSD', 'USDJPY', 'XAUUSD', 'US30', 'GER40', 'US500', 'BTCUSD'],
  timeframe: 15,        // minute (M15)
  emaFast: 20,
  emaSlow: 50,
  rsiPeriod: 14,
  atrPeriod: 14,
  atrMinPct: 0.03,
  atrMaxPct: 1.2,
  riskPct: 0.5,         // % din equity pe tranzacție
  slAtr: 1.5,
  tpAtr: 3.0,
  maxPositions: 3,
  maxSpreadPct: 0.08,
  dailyLossPct: 3,
  cooldownCandles: 4,
  maxHoldHours: 24,
  minScore: 70,
  trailing: true,
  trailAfterR: 1.0,
  trailAtr: 2.0,
};

const DEFAULT_STATE = {
  config: { ...DEFAULT_CONFIG },
  credentials: { userId: '', password: '' },
  positions: {},
  history: [],
  stats: { trades: 0, wins: 0, losses: 0, pnl: 0, dayPnl: 0, dayDate: '', dayStartEquity: 0 },
  botRunning: true,
  logs: [],
  scan: {},
  lastCycle: null,
  account: null,
};

let state = null;
let xtb = null;

// ============ PERSISTENȚĂ ============
function loadState() {
  try {
    if (fs.existsSync(STATE_FILE)) {
      const saved = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
      state = {
        ...JSON.parse(JSON.stringify(DEFAULT_STATE)),
        ...saved,
        config: { ...DEFAULT_CONFIG, ...(saved.config || {}) },
        credentials: { ...DEFAULT_STATE.credentials, ...(saved.credentials || {}) },
        stats: { ...DEFAULT_STATE.stats, ...(saved.stats || {}) },
      };
      if (!Array.isArray(state.config.symbols) || state.config.symbols.length === 0) {
        state.config.symbols = [...DEFAULT_CONFIG.symbols];
      }
    } else {
      state = JSON.parse(JSON.stringify(DEFAULT_STATE));
    }
  } catch (e) {
    console.error('Load state error:', e);
    state = JSON.parse(JSON.stringify(DEFAULT_STATE));
  }
}

function saveState() {
  try {
    fs.writeFileSync(STATE_FILE, JSON.stringify(state, null, 2));
  } catch (e) {
    console.error('Save state error:', e);
  }
}

function log(msg) {
  const entry = `[${new Date().toLocaleTimeString('ro-RO')}] ${msg}`;
  console.log(entry);
  state.logs.unshift(entry);
  if (state.logs.length > 200) state.logs = state.logs.slice(0, 200);
}

function getCreds() {
  if (process.env.XTB_USER && process.env.XTB_PASS) {
    return { userId: String(process.env.XTB_USER).trim(), password: String(process.env.XTB_PASS) };
  }
  return {
    userId: (state.credentials.userId || '').trim(),
    password: state.credentials.password || '',
  };
}

// ============ CLIENT xAPI ============
class XTBClient {
  constructor() {
    this.ws = null;
    this.pending = [];
    this.connected = false;
    this.loggedIn = false;
    this.lastError = null;
    this.connecting = false;
    this.pingTimer = null;
    this.reconnectTimer = null;
    this.backoff = 2000;
    this.stopped = false;
  }

  async connect() {
    if (this.connecting || this.loggedIn) return;
    this.connecting = true;
    try {
      const creds = getCreds();
      if (!creds.userId || !creds.password) {
        throw new Error('Lipsesc numărul de cont și parola XTB');
      }
      const configured = process.env.XTB_WS_URL;
      const urls = configured
        ? [configured]
        : WS_URL[state.config.mode === 'real' ? 'real' : 'demo'];
      let lastErr = null;
      let ok = false;
      for (const url of urls) {
        try {
          await this.openSocket(url);
          await this.send('login', { userId: creds.userId, password: creds.password }, 20000);
          ok = true;
          log(`Server xAPI: ${url}`);
          break;
        } catch (e) {
          lastErr = e;
          log(`Server ${url} nu a răspuns: ${e.message}`);
          try { this.ws && this.ws.terminate(); } catch (_) {}
          this.connected = false;
          // eroare de cont/parolă/API: nu are rost să încercăm alt server
          if (/login or password|userPasswordCheck|BE00|EX017|account/i.test(e.message)) break;
        }
      }
      if (!ok) throw lastErr || new Error('Niciun server xAPI disponibil');
      this.loggedIn = true;
      this.lastError = null;
      this.backoff = 2000;
      log(`Conectat la XTB — cont ${state.config.mode === 'real' ? 'REAL' : 'DEMO'}`);
      this.startPing();
      setTimeout(() => { if (state.botRunning) runCycle(); }, 2000);
    } catch (e) {
      this.lastError = friendlyXtbError(e.message);
      log('Eroare conectare XTB: ' + this.lastError);
      this.scheduleReconnect();
    } finally {
      this.connecting = false;
    }
  }

  openSocket(url) {
    return new Promise((resolve, reject) => {
      let settled = false;
      const ws = new WebSocket(url);
      this.ws = ws;
      const t = setTimeout(() => {
        if (!settled) { settled = true; try { ws.terminate(); } catch (_) {} reject(new Error('Timeout la conectare')); }
      }, 20000);

      ws.on('open', () => {
        if (settled) return;
        settled = true;
        clearTimeout(t);
        this.connected = true;
        resolve();
      });

      ws.on('message', (raw) => this.onMessage(raw));

      ws.on('close', () => {
        const wasLoggedIn = this.loggedIn;
        this.connected = false;
        this.loggedIn = false;
        this.stopPing();
        this.rejectAll('Conexiune XTB închisă');
        if (!settled) { settled = true; clearTimeout(t); reject(new Error('Conexiune refuzată')); }
        if (wasLoggedIn) log('Conexiunea cu XTB s-a închis');
        this.scheduleReconnect();
      });

      ws.on('error', (e) => {
        this.lastError = e.message;
        if (!settled) { settled = true; clearTimeout(t); reject(e); }
      });
    });
  }

  onMessage(raw) {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch (_) { return; }
    if (msg.command) return; // mesaj push de stream, ignorat
    const p = this.pending.shift();
    if (!p) return;
    clearTimeout(p.timer);
    if (msg.status === true) p.resolve(msg.returnData);
    else p.reject(new Error(msg.errorDescr || `Eroare XTB (${msg.errorCode})`));
  }

  send(command, args = {}, timeoutMs = 20000) {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
      return Promise.reject(new Error('Neconectat la XTB'));
    }
    return new Promise((resolve, reject) => {
      const entry = {
        resolve,
        reject,
        timer: setTimeout(() => {
          const i = this.pending.indexOf(entry);
          if (i >= 0) this.pending.splice(i, 1);
          reject(new Error(`Timeout răspuns XTB (${command})`));
          // stare nesigură: forțăm reconectarea ca să nu se amestece răspunsurile
          this.forceReconnect();
        }, timeoutMs),
      };
      this.pending.push(entry);
      try {
        this.ws.send(JSON.stringify({ command, arguments: args }));
      } catch (e) {
        clearTimeout(entry.timer);
        reject(e);
      }
    });
  }

  forceReconnect() {
    try { if (this.ws) this.ws.terminate(); } catch (_) {}
  }

  rejectAll(reason) {
    for (const p of this.pending.splice(0)) {
      clearTimeout(p.timer);
      p.reject(new Error(reason));
    }
  }

  startPing() {
    this.stopPing();
    this.pingTimer = setInterval(() => {
      if (this.loggedIn) this.send('ping', {}, 10000).catch(() => {});
    }, 15000);
  }

  stopPing() {
    if (this.pingTimer) clearInterval(this.pingTimer);
    this.pingTimer = null;
  }

  scheduleReconnect() {
    if (this.stopped || this.reconnectTimer) return;
    if (!getCreds().userId || !getCreds().password) return;
    const delay = this.backoff;
    this.backoff = Math.min(this.backoff * 1.6, 30000);
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.connect();
    }, delay);
  }

  disconnect() {
    this.stopped = true;
    if (this.reconnectTimer) { clearTimeout(this.reconnectTimer); this.reconnectTimer = null; }
    this.stopPing();
    try { if (this.ws) this.ws.close(); } catch (_) {}
    this.connected = false;
    this.loggedIn = false;
  }

  resume() {
    this.stopped = false;
    this.backoff = 2000;
    this.connect();
  }
}

// ============ INDICATORI ============
function ema(values, period) {
  const out = new Array(values.length).fill(null);
  if (values.length < period) return out;
  const k = 2 / (period + 1);
  let sum = 0;
  for (let i = 0; i < period; i++) sum += values[i];
  let prev = sum / period;
  out[period - 1] = prev;
  for (let i = period; i < values.length; i++) {
    prev = values[i] * k + prev * (1 - k);
    out[i] = prev;
  }
  return out;
}

function rsi(values, period) {
  const out = new Array(values.length).fill(null);
  if (values.length <= period) return out;
  let gain = 0, loss = 0;
  for (let i = 1; i <= period; i++) {
    const d = values[i] - values[i - 1];
    if (d >= 0) gain += d; else loss -= d;
  }
  let avgGain = gain / period;
  let avgLoss = loss / period;
  out[period] = avgLoss === 0 ? 100 : 100 - 100 / (1 + avgGain / avgLoss);
  for (let i = period + 1; i < values.length; i++) {
    const d = values[i] - values[i - 1];
    const g = d > 0 ? d : 0;
    const l = d < 0 ? -d : 0;
    avgGain = (avgGain * (period - 1) + g) / period;
    avgLoss = (avgLoss * (period - 1) + l) / period;
    out[i] = avgLoss === 0 ? 100 : 100 - 100 / (1 + avgGain / avgLoss);
  }
  return out;
}

function atr(candles, period) {
  const out = new Array(candles.length).fill(null);
  if (candles.length <= period) return out;
  const tr = [];
  for (let i = 0; i < candles.length; i++) {
    if (i === 0) { tr.push(candles[i].high - candles[i].low); continue; }
    const c = candles[i];
    const p = candles[i - 1].close;
    tr.push(Math.max(c.high - c.low, Math.abs(c.high - p), Math.abs(c.low - p)));
  }
  let sum = 0;
  for (let i = 1; i <= period; i++) sum += tr[i];
  let prev = sum / period;
  out[period] = prev;
  for (let i = period + 1; i < candles.length; i++) {
    prev = (prev * (period - 1) + tr[i]) / period;
    out[i] = prev;
  }
  return out;
}

// ============ SEMNAL ============
function evaluateSignal(candles, spreadPct, cfg) {
  const need = Math.max(cfg.emaSlow, cfg.rsiPeriod, cfg.atrPeriod) + 10;
  if (!candles || candles.length < need) return null;

  const closes = candles.map(c => c.close);
  const eF = ema(closes, cfg.emaFast);
  const eS = ema(closes, cfg.emaSlow);
  const r = rsi(closes, cfg.rsiPeriod);
  const a = atr(candles, cfg.atrPeriod);

  const i = closes.length - 1;
  const price = closes[i];
  const emaFast = eF[i], emaSlow = eS[i], rsiV = r[i], atrV = a[i];
  if (emaFast == null || emaSlow == null || rsiV == null || atrV == null) return null;

  const last = candles[i];
  const atrPct = (atrV / price) * 100;
  const volOk = atrPct >= cfg.atrMinPct && atrPct <= cfg.atrMaxPct;
  const spreadOk = spreadPct <= cfg.maxSpreadPct;
  const mom = ((price - closes[i - 4]) / closes[i - 4]) * 100;
  const bullish = last.close > last.open;

  let longScore = 0;
  longScore += emaFast > emaSlow ? 20 : 0;
  longScore += price > emaFast ? 10 : 0;
  if (rsiV >= 52 && rsiV <= 70) longScore += 15;
  else if (rsiV > 70 && rsiV <= 78) longScore += 5;
  else if (rsiV > 78) longScore -= 10;
  else if (rsiV < 45) longScore -= 15;
  longScore += bullish ? 10 : 0;
  longScore += mom > 0.05 ? 10 : 0;
  longScore += volOk ? 5 : -10;
  longScore += spreadOk ? 10 : -20;

  let shortScore = 0;
  shortScore += emaFast < emaSlow ? 20 : 0;
  shortScore += price < emaFast ? 10 : 0;
  if (rsiV >= 30 && rsiV <= 48) shortScore += 15;
  else if (rsiV >= 22 && rsiV < 30) shortScore += 5;
  else if (rsiV < 22) shortScore -= 10;
  else if (rsiV > 55) shortScore -= 15;
  shortScore += !bullish ? 10 : 0;
  shortScore += mom < -0.05 ? 10 : 0;
  shortScore += volOk ? 5 : -10;
  shortScore += spreadOk ? 10 : -20;

  longScore = Math.max(0, Math.min(100, longScore));
  shortScore = Math.max(0, Math.min(100, shortScore));

  const dir = longScore >= shortScore ? 'buy' : 'sell';
  const score = Math.max(longScore, shortScore);

  return {
    dir,
    score,
    price,
    emaFast,
    emaSlow,
    rsi: rsiV,
    atr: atrV,
    atrPct,
    spreadPct,
    volOk,
    spreadOk,
    bullish,
    entry: dir === 'buy' ? last.close : last.close,
    canTrade: score >= cfg.minScore && volOk && spreadOk,
  };
}

// ============ DATE DE PIAȚĂ ============
const symbolInfoCache = new Map();

async function getSymbolInfo(symbol) {
  const c = symbolInfoCache.get(symbol);
  if (c && Date.now() - c.at < 30 * 60 * 1000) return c.info;
  const info = await xtb.send('getSymbol', { symbol });
  symbolInfoCache.set(symbol, { at: Date.now(), info });
  return info;
}

async function getCandles(symbol, period, count) {
  const start = Date.now() - count * period * 60000;
  const rd = await xtb.send('getChartLastRequest', { info: { period, start, symbol } }, 30000);
  const digits = rd.digits || 5;
  const f = Math.pow(10, digits);
  return {
    digits,
    candles: (rd.rateInfos || []).map(ri => ({
      t: ri.ctm,
      open: ri.open / f,
      close: (ri.open + ri.close) / f,
      low: (ri.open + ri.low) / f,
      high: (ri.open + ri.high) / f,
      vol: ri.vol,
    })),
  };
}

// ============ CONT & POZIȚII ============
async function refreshAccount() {
  const ml = await xtb.send('getMarginLevel', {});
  state.account = {
    balance: ml.balance,
    equity: ml.equity,
    margin: ml.margin,
    marginFree: ml.margin_free,
    marginLevel: ml.margin_level,
    currency: ml.currency,
    credit: ml.credit,
    updatedAt: Date.now(),
  };
  return state.account;
}

async function syncPositions() {
  const open = await xtb.send('getTrades', { openedOnly: true });
  const openMap = new Map((open || []).map(t => [t.position, t]));

  // poziții închise de broker (SL/TP) sau manual
  for (const key of Object.keys(state.positions)) {
    const order = Number(key);
    if (!openMap.has(order)) {
      // pozițiile proaspăt deschise pot apărea cu întârziere în getTrades
      if (Date.now() - (state.positions[key].openedAt || 0) < 120000) continue;
      const rec = await findClosedRecord(order);
      recordClose(state.positions[key], rec);
      delete state.positions[key];
    }
  }

  for (const t of open || []) {
    const prev = state.positions[t.position] || {};
    const managed = String(t.comment || '').includes('XTB-BOT') || prev.managed === true;
    state.positions[t.position] = {
      order: t.position,
      symbol: t.symbol,
      cmd: t.cmd,
      volume: t.volume,
      openPrice: t.open_price,
      sl: t.sl,
      tp: t.tp,
      atr: prev.atr || null,
      openedAt: prev.openedAt || (t.open_time ? new Date(t.open_time).getTime() : Date.now()),
      lastPrice: prev.lastPrice || t.open_price,
      profit: typeof t.profit === 'number' ? t.profit : 0,
      managed,
    };
  }
  return state.positions;
}

async function findClosedRecord(order) {
  try {
    const end = Date.now();
    const start = end - 7 * 24 * 3600 * 1000;
    const list = await xtb.send('getTradesHistory', { start, end }, 30000);
    return (list || []).find(t => t.position === order) || null;
  } catch (_) {
    return null;
  }
}

function recordClose(pos, rec) {
  const profit = rec && typeof rec.profit === 'number' ? rec.profit : (pos.profit || 0);
  const closePrice = rec ? rec.close_price : pos.lastPrice;
  const closeTime = rec && rec.close_time ? new Date(rec.close_time).getTime() : Date.now();

  const trade = {
    order: pos.order,
    symbol: pos.symbol,
    cmd: pos.cmd,
    volume: pos.volume,
    openPrice: pos.openPrice,
    closePrice,
    openedAt: pos.openedAt,
    closedAt: closeTime,
    profit,
  };
  state.history.unshift(trade);
  if (state.history.length > 300) state.history.pop();

  state.stats.trades++;
  if (profit > 0) state.stats.wins++; else state.stats.losses++;
  state.stats.pnl += profit;
  state.stats.dayPnl += profit;

  log(`Închis ${pos.symbol} #${pos.order} — ${profit >= 0 ? '+' : ''}${profit.toFixed(2)} ${state.account ? state.account.currency : ''}`);
}

// ============ ORDINE ============
async function openTrade(symbol, signal, cfg) {
  const info = await getSymbolInfo(symbol);
  const digits = info.digits;
  const f = Math.pow(10, digits);
  const isBuy = signal.dir === 'buy';

  const ask = info.ask;
  const bid = info.bid;
  const entry = isBuy ? ask : bid;
  if (!entry || entry <= 0) throw new Error('Preț invalid pentru ' + symbol);

  const spreadPct = ((ask - bid) / ((ask + bid) / 2)) * 100;
  if (spreadPct > cfg.maxSpreadPct) throw new Error(`Spread prea mare (${spreadPct.toFixed(3)}%)`);

  let slDist = cfg.slAtr * signal.atr;
  let tpDist = cfg.tpAtr * signal.atr;

  const stopsLevel = info.stopsLevel || 0;
  const minDist = stopsLevel * (1 / f);
  if (slDist < minDist) slDist = minDist * 1.1;
  if (tpDist < minDist) tpDist = minDist * 1.1;

  const sl = isBuy ? entry - slDist : entry + slDist;
  const tp = isBuy ? entry + tpDist : entry - tpDist;

  const riskAmount = (state.account.equity * cfg.riskPct) / 100;
  const volume = await calcVolume(info, entry, sl, riskAmount, isBuy, cfg);
  if (!volume || volume <= 0) throw new Error('Volum calculat prea mic pentru riscul ales');

  const payload = {
    tradeTransInfo: {
      cmd: isBuy ? CMD.BUY : CMD.SELL,
      type: TYPE.OPEN,
      order: 0,
      symbol,
      volume,
      price: 1,
      sl: Number(sl.toFixed(digits)),
      tp: Number(tp.toFixed(digits)),
      offset: 0,
      expiration: Date.now() + 10000,
      customComment: 'XTB-BOT',
    },
  };

  const res = await xtb.send('tradeTransaction', payload, 30000);
  const order = res && res.order;
  if (!order) throw new Error('Ordine refuzată de XTB');

  state.positions[order] = {
    order,
    symbol,
    cmd: isBuy ? CMD.BUY : CMD.SELL,
    volume,
    openPrice: entry,
    sl: Number(sl.toFixed(digits)),
    tp: Number(tp.toFixed(digits)),
    atr: signal.atr,
    openedAt: Date.now(),
    lastPrice: entry,
    profit: 0,
    managed: true,
  };

  log(`Deschis ${isBuy ? 'BUY' : 'SELL'} ${symbol} ${volume} lot @ ${entry} | SL ${sl.toFixed(digits)} | TP ${tp.toFixed(digits)} | scor ${signal.score}`);
  saveState();
  return order;
}

async function calcVolume(info, entry, sl, riskAmount, isBuy, cfg) {
  let lossPerLot = Math.abs(entry - sl) * (info.contractSize || 1);
  try {
    const rd = await xtb.send('getProfitCalculation', {
      closePrice: sl,
      cmd: isBuy ? CMD.BUY : CMD.SELL,
      openPrice: entry,
      symbol: info.symbol,
      volume: 1,
    });
    if (rd && typeof rd.profit === 'number' && rd.profit !== 0) lossPerLot = Math.abs(rd.profit);
  } catch (_) { /* folosim estimarea */ }

  if (!lossPerLot || lossPerLot <= 0) return 0;

  const step = info.lotStep && info.lotStep > 0 ? info.lotStep : 0.01;
  const minLot = info.lotMin && info.lotMin > 0 ? info.lotMin : 0.01;
  const maxLot = info.lotMax && info.lotMax > 0 ? info.lotMax : 5;

  let vol = riskAmount / lossPerLot;
  vol = Math.floor(vol / step) * step;
  vol = Math.min(vol, maxLot);
  if (vol < minLot) return 0;

  // verificare marjă
  try {
    const m = await xtb.send('getMarginTrade', { symbol: info.symbol, volume: vol });
    if (m && typeof m.margin === 'number') {
      const free = state.account ? state.account.marginFree : 0;
      if (free > 0 && m.margin > free * 0.5) {
        const scaled = Math.floor((vol * (free * 0.5 / m.margin)) / step) * step;
        if (scaled < minLot) return 0;
        vol = scaled;
      }
    }
  } catch (_) {}

  return parseFloat(vol.toFixed(2));
}

async function closePosition(order, volume) {
  const pos = state.positions[order];
  if (!pos) throw new Error('Poziția nu există');
  const cmd = pos.cmd === CMD.BUY ? CMD.SELL : CMD.BUY;
  await xtb.send('tradeTransaction', {
    tradeTransInfo: {
      cmd,
      type: TYPE.CLOSE,
      order: Number(order),
      symbol: pos.symbol,
      volume: volume || pos.volume,
      price: 1.0,
      sl: 0,
      tp: 0,
      offset: 0,
      expiration: Date.now() + 10000,
      customComment: 'XTB-BOT',
    },
  }, 30000);
  log(`Închidere manuală ${pos.symbol} #${order}`);
}

async function modifyStop(order, newSl) {
  const pos = state.positions[order];
  if (!pos) return;
  const info = await getSymbolInfo(pos.symbol);
  const digits = info.digits;
  await xtb.send('tradeTransaction', {
    tradeTransInfo: {
      cmd: pos.cmd,
      type: TYPE.MODIFY,
      order: Number(order),
      symbol: pos.symbol,
      volume: pos.volume,
      sl: Number(newSl.toFixed(digits)),
      tp: pos.tp,
      offset: 0,
      expiration: Date.now() + 10000,
    },
  }, 20000);
  pos.sl = Number(newSl.toFixed(digits));
}

// ============ CICLU ============
let cycleBusy = false;

async function runCycle() {
  if (!state.botRunning) return;
  if (!xtb || !xtb.loggedIn) return;
  if (cycleBusy) return;
  cycleBusy = true;

  try {
    const cfg = state.config;

    await refreshAccount();
    await syncPositions();

    // resetare zi
    const today = new Date().toISOString().slice(0, 10);
    if (state.stats.dayDate !== today) {
      state.stats.dayDate = today;
      state.stats.dayPnl = 0;
      state.stats.dayStartEquity = state.account.equity;
      log(`Zi nouă — equity de start ${state.account.equity.toFixed(2)} ${state.account.currency}`);
    }
    if (!state.stats.dayStartEquity) state.stats.dayStartEquity = state.account.equity;

    const dayLossPct = ((state.stats.dayStartEquity - state.account.equity) / state.stats.dayStartEquity) * 100;
    const dailyStop = dayLossPct >= cfg.dailyLossPct;

    // management poziții deschise (trailing stop)
    if (cfg.trailing) {
      for (const pos of Object.values(state.positions)) {
        if (!pos.managed || !pos.atr) continue;
        try {
          const info = await getSymbolInfo(pos.symbol);
          const price = pos.cmd === CMD.BUY ? info.bid : info.ask;
          pos.lastPrice = price;
          const r = pos.cmd === CMD.BUY ? price - pos.openPrice : pos.openPrice - price;
          const rMultiple = r / (cfg.slAtr * pos.atr);
          if (rMultiple >= cfg.trailAfterR) {
            const newSl = pos.cmd === CMD.BUY
              ? price - cfg.trailAtr * pos.atr
              : price + cfg.trailAtr * pos.atr;
            const better = pos.cmd === CMD.BUY ? newSl > pos.sl : newSl < pos.sl;
            const farEnough = Math.abs(newSl - price) > 0;
            if (better && farEnough) {
              await modifyStop(pos.order, newSl);
              log(`Trailing ${pos.symbol} #${pos.order} — SL mutat la ${pos.sl}`);
            }
          }
        } catch (e) {
          // trailing e opțional; nu blocăm ciclul
        }
      }
    }

    // închidere pe durată maximă
    for (const pos of Object.values(state.positions)) {
      if (!pos.managed) continue;
      if (Date.now() - pos.openedAt > cfg.maxHoldHours * 3600 * 1000) {
        try { await closePosition(pos.order); log(`${pos.symbol} #${pos.order} închis după ${cfg.maxHoldHours}h`); }
        catch (e) { log('Eroare închidere pe timp: ' + e.message); }
      }
    }

    // scanare simboluri
    const scan = {};
    const openSymbols = new Set(Object.values(state.positions).map(p => p.symbol));

    for (const symbol of cfg.symbols) {
      const prevScan = state.scan[symbol] || {};
      if (prevScan.cooldownUntil && Date.now() < prevScan.cooldownUntil) {
        scan[symbol] = { ...prevScan };
        continue;
      }
      try {
        const info = await getSymbolInfo(symbol);
        const { candles } = await getCandles(symbol, cfg.timeframe, Math.max(cfg.emaSlow + 30, 120));
        const spreadPct = info.ask && info.bid ? ((info.ask - info.bid) / ((info.ask + info.bid) / 2)) * 100 : 999;
        const sig = evaluateSignal(candles, spreadPct, cfg);
        if (!sig) { scan[symbol] = { error: 'date insuficiente' }; continue; }

        scan[symbol] = {
          price: sig.price,
          score: sig.score,
          dir: sig.dir,
          rsi: Number(sig.rsi.toFixed(1)),
          atrPct: Number(sig.atrPct.toFixed(3)),
          spreadPct: Number(spreadPct.toFixed(3)),
          canTrade: sig.canTrade,
          hasPosition: openSymbols.has(symbol),
        };

        if (!sig.canTrade) continue;
        if (openSymbols.has(symbol)) continue;
        if (Object.keys(state.positions).length >= cfg.maxPositions) continue;
        if (dailyStop) continue;

        const cd = scan[symbol] && scan[symbol].cooldownUntil;
        if (cd && Date.now() < cd) continue;

        try {
          await openTrade(symbol, sig, cfg);
          openSymbols.add(symbol);
          scan[symbol].opened = true;
          await refreshAccount();
        } catch (e) {
          const msg = String(e.message || '');
          scan[symbol].error = msg;
          if (/closed|market|not available|instrument/i.test(msg)) {
            scan[symbol].cooldownUntil = Date.now() + 30 * 60000;
          }
          log(`Nu am deschis ${symbol}: ${msg}`);
        }
      } catch (e) {
        scan[symbol] = { error: e.message };
      }
    }

    state.scan = scan;
    state.lastCycle = Date.now();
    if (dailyStop) log(`Limită zilnică atinsă (${dayLossPct.toFixed(2)}%) — nu deschid poziții noi`);
    saveState();
  } catch (e) {
    log('Eroare ciclu: ' + e.message);
  } finally {
    cycleBusy = false;
  }
}

// ============ SELF-PING ============
function selfPing() {
  fetch(SELF_URL + '/api/health').catch(() => {});
}

// ============ AUTH ============
function requireCode(req, res, next) {
  if (!ACCESS_CODE) return next();
  if (req.headers['x-access-code'] === ACCESS_CODE) return next();
  return res.status(401).json({ error: 'Cod de acces lipsă sau greșit' });
}

// ============ API ============
app.get('/api/health', (req, res) => res.json({ ok: true }));

app.get('/api/state', requireCode, (req, res) => {
  res.json({
    connected: !!(xtb && xtb.loggedIn),
    connecting: !!(xtb && xtb.connecting),
    lastError: xtb ? xtb.lastError : null,
    mode: state.config.mode,
    hasCredentials: !!getCreds().userId,
    account: state.account,
    config: state.config,
    positions: Object.values(state.positions),
    history: state.history.slice(0, 50),
    stats: state.stats,
    scan: state.scan,
    botRunning: state.botRunning,
    lastCycle: state.lastCycle,
    logs: state.logs.slice(0, 80),
  });
});

app.post('/api/credentials', requireCode, async (req, res) => {
  const userId = String(req.body.userId || '').trim();
  const password = String(req.body.password || '');
  const mode = req.body.mode === 'real' ? 'real' : 'demo';
  if (!userId || !password) return res.status(400).json({ error: 'Cont și parolă obligatorii' });
  state.credentials.userId = userId;
  state.credentials.password = password;
  state.config.mode = mode;
  symbolInfoCache.clear();
  saveState();
  if (xtb) xtb.disconnect();
  xtb = new XTBClient();
  log(`Date de cont salvate — mod ${mode.toUpperCase()}`);
  xtb.connect();
  res.json({ ok: true });
});

app.post('/api/config', requireCode, (req, res) => {
  const b = req.body || {};
  const cfg = state.config;
  const num = (v, min, max, fallback) => {
    const n = parseFloat(v);
    if (!isFinite(n)) return fallback;
    return Math.max(min, Math.min(max, n));
  };

  if (typeof b.symbols === 'string') {
    const list = b.symbols.split(/[,\s]+/).map(s => s.trim().toUpperCase()).filter(Boolean);
    if (list.length) cfg.symbols = [...new Set(list)].slice(0, 20);
  }
  if (b.timeframe !== undefined) cfg.timeframe = num(b.timeframe, 1, 1440, cfg.timeframe);
  if (b.riskPct !== undefined) cfg.riskPct = num(b.riskPct, 0.05, 5, cfg.riskPct);
  if (b.maxPositions !== undefined) cfg.maxPositions = Math.round(num(b.maxPositions, 1, 10, cfg.maxPositions));
  if (b.minScore !== undefined) cfg.minScore = Math.round(num(b.minScore, 40, 95, cfg.minScore));
  if (b.maxSpreadPct !== undefined) cfg.maxSpreadPct = num(b.maxSpreadPct, 0.01, 2, cfg.maxSpreadPct);
  if (b.dailyLossPct !== undefined) cfg.dailyLossPct = num(b.dailyLossPct, 0.5, 20, cfg.dailyLossPct);
  if (b.slAtr !== undefined) cfg.slAtr = num(b.slAtr, 0.3, 10, cfg.slAtr);
  if (b.tpAtr !== undefined) cfg.tpAtr = num(b.tpAtr, 0.3, 20, cfg.tpAtr);
  if (b.maxHoldHours !== undefined) cfg.maxHoldHours = num(b.maxHoldHours, 1, 720, cfg.maxHoldHours);
  if (b.trailing !== undefined) cfg.trailing = !!b.trailing;
  if (b.mode !== undefined) cfg.mode = b.mode === 'real' ? 'real' : 'demo';

  saveState();
  log('Setări actualizate');
  res.json({ ok: true, config: cfg });
});

app.post('/api/toggle-bot', requireCode, (req, res) => {
  state.botRunning = !state.botRunning;
  log(state.botRunning ? 'Bot pornit' : 'Bot oprit (pozițiile rămân cu SL/TP la broker)');
  saveState();
  if (state.botRunning) runCycle();
  res.json({ botRunning: state.botRunning });
});

app.post('/api/close-position', requireCode, async (req, res) => {
  try {
    await closePosition(req.body.order);
    res.json({ ok: true });
  } catch (e) {
    res.status(400).json({ error: e.message });
  }
});

app.post('/api/close-all', requireCode, async (req, res) => {
  const results = [];
  for (const pos of Object.values(state.positions)) {
    try { await closePosition(pos.order); results.push({ order: pos.order, ok: true }); }
    catch (e) { results.push({ order: pos.order, ok: false, error: e.message }); }
  }
  res.json({ results });
});

app.post('/api/reset-stats', requireCode, (req, res) => {
  state.history = [];
  state.stats = { trades: 0, wins: 0, losses: 0, pnl: 0, dayPnl: 0, dayDate: '', dayStartEquity: 0 };
  log('Statistici resetate');
  saveState();
  res.json({ ok: true });
});

app.post('/api/disconnect', requireCode, (req, res) => {
  if (xtb) xtb.disconnect();
  log('Deconectat manual de la XTB');
  res.json({ ok: true });
});

app.get('/', (req, res) => res.sendFile(path.join(__dirname, 'index.html')));

// ============ START ============
loadState();

app.listen(PORT, () => {
  console.log(`XTB Bot running on port ${PORT}`);
  log('XTB Bot pornit');

  xtb = new XTBClient();
  if (getCreds().userId && getCreds().password) {
    xtb.connect();
  } else {
    log('Fără date de cont — completează contul XTB în dashboard');
  }

  setInterval(() => {
    if (state.botRunning && xtb && xtb.loggedIn) runCycle();
  }, 60 * 1000);

  setInterval(selfPing, 10 * 60 * 1000);
});
