/**
 * GIPPE TRADE — Strategy B (LONG/SHORT) — PAPER ONLY.
 * Separate PostgreSQL tables. Never reads or writes the EMA portfolio tables.
 * Kraken public market data only; no private keys, leverage, or real orders.
 */
"use strict";

const { Pool } = require("pg");
const http = require("node:http");

const DATABASE_URL = process.env.DATABASE_URL;
const BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN;
const CHAT_ID = process.env.TELEGRAM_CHAT_ID;
const CONTROL_TOKEN = process.env.LONG_SHORT_CONTROL_TOKEN || "";
const PAIR = "XBTEUR";
const POLL_MS = 60_000;
const FEE = 0.004;
const START_CAPITAL = 100;
const MAX_EXPOSURE = 0.50;
const RISK_FRACTION = 0.01;
const ATR_MULTIPLIER = 1.5;
const REWARD_RISK = 2;
const API_PORT = Number(process.env.PORT || 8081);
const DASHBOARD_ORIGIN = process.env.DASHBOARD_ORIGIN || "https://gioromano2005-sys.github.io";

if (!DATABASE_URL) {
  console.error("DATABASE_URL mancante.");
  process.exit(1);
}

const pool = new Pool({
  connectionString: DATABASE_URL,
  ssl: process.env.PGSSLMODE === "disable" ? false : { rejectUnauthorized: false },
  max: 5,
  connectionTimeoutMillis: 10000,
  idleTimeoutMillis: 30000
});

let busy = false;
let stopping = false;
let botEnabled = false;
let latestMarketPrice = null;
let lastSuccessfulCycle = null;
let apiServer = null;

function log(message, data) {
  console.log(`[${new Date().toISOString()}] ${message}`, data || "");
}

async function telegram(message) {
  if (!BOT_TOKEN || !CHAT_ID) return;

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 10000);

  try {
    const r = await fetch(`https://api.telegram.org/bot${BOT_TOKEN}/sendMessage`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ chat_id: CHAT_ID, text: message }),
      signal: controller.signal
    });

    if (!r.ok) throw new Error(`Telegram HTTP ${r.status}`);
  } finally {
    clearTimeout(timer);
  }
}

async function getJson(url) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 12000);

  try {
    const r = await fetch(url, {
      headers: { "User-Agent": "GIPPE-TRADE-LongShort-Paper/1.0" },
      signal: controller.signal
    });

    if (!r.ok) throw new Error(`HTTP ${r.status}`);

    const j = await r.json();
    if (j.error?.length) throw new Error(j.error.join(", "));

    return j.result;
  } finally {
    clearTimeout(timer);
  }
}

async function marketData() {
  const [o, t] = await Promise.all([
    getJson(`https://api.kraken.com/0/public/OHLC?pair=${PAIR}&interval=15`),
    getJson(`https://api.kraken.com/0/public/Ticker?pair=${PAIR}`)
  ]);

  const oKey = Object.keys(o).find(k => k !== "last");
  const tKey = Object.keys(t)[0];

  if (!oKey || !tKey) throw new Error("Risposta Kraken incompleta.");

  // Esclude l'ultima candela, ancora in formazione.
  const candles = o[oKey].slice(0, -1).map(x => ({
    time: Number(x[0]),
    open: Number(x[1]),
    high: Number(x[2]),
    low: Number(x[3]),
    close: Number(x[4]),
    volume: Number(x[6])
  }));

  const price = Number(t[tKey].c[0]);

  if (
    !Number.isFinite(price) ||
    price <= 0 ||
    candles.length < 60 ||
    candles.some(c =>
      ![c.time, c.open, c.high, c.low, c.close, c.volume].every(Number.isFinite) ||
      c.close <= 0 ||
      c.high < c.low ||
      c.volume < 0
    )
  ) {
    throw new Error("Dati OHLC/Ticker non validi o insufficienti.");
  }

  return { candles, price };
}

function ema(values, period) {
  const alpha = 2 / (period + 1);
  let value = values[0];
  const out = [value];

  for (let i = 1; i < values.length; i++) {
    value = values[i] * alpha + value * (1 - alpha);
    out.push(value);
  }

  return out;
}

function rsi(values, period = 14) {
  if (values.length <= period) return [];

  let gain = 0;
  let loss = 0;

  for (let i = 1; i <= period; i++) {
    const d = values[i] - values[i - 1];
    if (d > 0) gain += d;
    else loss -= d;
  }

  gain /= period;
  loss /= period;

  const out = Array(period).fill(null);
  out.push(loss === 0 ? 100 : 100 - 100 / (1 + gain / loss));

  for (let i = period + 1; i < values.length; i++) {
    const d = values[i] - values[i - 1];

    gain = (gain * (period - 1) + Math.max(d, 0)) / period;
    loss = (loss * (period - 1) + Math.max(-d, 0)) / period;

    out.push(loss === 0 ? 100 : 100 - 100 / (1 + gain / loss));
  }

  return out;
}

function atr(candles, period = 14) {
  const tr = [];

  for (let i = 0; i < candles.length; i++) {
    const c = candles[i];
    const prevClose = i ? candles[i - 1].close : c.close;

    tr.push(Math.max(
      c.high - c.low,
      Math.abs(c.high - prevClose),
      Math.abs(c.low - prevClose)
    ));
  }

  if (tr.length < period) return [];

  let value = tr.slice(0, period).reduce((a, b) => a + b, 0) / period;
  const out = Array(period - 1).fill(null);

  out.push(value);

  for (let i = period; i < tr.length; i++) {
    value = (value * (period - 1) + tr[i]) / period;
    out.push(value);
  }

  return out;
}

function strategySignal(candles) {
  const closes = candles.map(c => c.close);
  const volumes = candles.map(c => c.volume);

  const e20 = ema(closes, 20);
  const e50 = ema(closes, 50);
  const rs = rsi(closes, 14);
  const at = atr(candles, 14);

  const i = candles.length - 1;

  if (i < 51 || rs[i] == null || at[i] == null || !(at[i] > 0)) {
    return { side: "WAIT", reason: "Indicatori non ancora disponibili" };
  }

  const avgVol = volumes.slice(i - 19, i + 1).reduce((a, b) => a + b, 0) / 20;
  const volumeOk = avgVol > 0 && candles[i].volume >= avgVol;

  const longTrend = e20[i] > e50[i] && closes[i] > e50[i];
  const shortTrend = e20[i] < e50[i] && closes[i] < e50[i];

  const reclaimed = closes[i - 1] <= e20[i - 1] && closes[i] > e20[i];
  const lost = closes[i - 1] >= e20[i - 1] && closes[i] < e20[i];

  if (longTrend && reclaimed && rs[i] >= 50 && rs[i] <= 68 && volumeOk) {
    return {
      side: "LONG",
      reason: "Trend rialzista + recupero EMA20 + RSI e volume confermano",
      atr: at[i],
      rsi: rs[i],
      ema20: e20[i],
      ema50: e50[i]
    };
  }

  if (shortTrend && lost && rs[i] >= 32 && rs[i] <= 50 && volumeOk) {
    return {
      side: "SHORT",
      reason: "Trend ribassista + perdita EMA20 + RSI e volume confermano",
      atr: at[i],
      rsi: rs[i],
      ema20: e20[i],
      ema50: e50[i]
    };
  }

  return {
    side: "WAIT",
    reason: "Condizioni di ingresso non complete",
    atr: at[i],
    rsi: rs[i],
    ema20: e20[i],
    ema50: e50[i]
  };
}

async function initialize() {
  const c = await pool.connect();

  try {
    await c.query("BEGIN");
    await c.query("SELECT pg_advisory_xact_lock(726551902)");

    await c.query(`CREATE TABLE IF NOT EXISTS ls_portfolio (
      id INTEGER PRIMARY KEY CHECK(id=1),
      cash NUMERIC(24,12) NOT NULL,
      position JSONB,
      last_processed_candle BIGINT NOT NULL DEFAULT 0,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )`);

    await c.query(`CREATE TABLE IF NOT EXISTS ls_trades (
      id BIGSERIAL PRIMARY KEY,
      source_key TEXT UNIQUE NOT NULL,
      type TEXT NOT NULL CHECK(type IN ('LONG_OPEN','LONG_CLOSE','SHORT_OPEN','SHORT_CLOSE')),
      price NUMERIC(24,12) NOT NULL,
      quantity NUMERIC(24,16) NOT NULL,
      pnl NUMERIC(24,12),
      reason TEXT NOT NULL,
      executed_at TIMESTAMPTZ NOT NULL,
      candle_time BIGINT,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )`);

    await c.query(`CREATE TABLE IF NOT EXISTS ls_control (
      id INTEGER PRIMARY KEY CHECK(id=1),
      enabled BOOLEAN NOT NULL DEFAULT FALSE,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )`);

    await c.query(
      "INSERT INTO ls_portfolio(id,cash,position,last_processed_candle) VALUES(1,$1,NULL,0) ON CONFLICT(id) DO NOTHING",
      [String(START_CAPITAL)]
    );

    await c.query(
      "INSERT INTO ls_control(id,enabled) VALUES(1,FALSE) ON CONFLICT(id) DO NOTHING"
    );

    const control = await c.query("SELECT enabled FROM ls_control WHERE id=1");
    botEnabled = control.rows[0]?.enabled === true;

    await c.query("COMMIT");
    log("Strategia B inizializzata: tabelle ls_* separate; avvio in pausa.");
  } catch (e) {
    await c.query("ROLLBACK");
    throw e;
  } finally {
    c.release();
  }
}

async function getPortfolioForUpdate(c) {
  const r = await c.query(
    "SELECT cash::text,position,last_processed_candle::text FROM ls_portfolio WHERE id=1 FOR UPDATE"
  );

  if (!r.rowCount) throw new Error("Portafoglio LONG/SHORT non inizializzato.");

  return {
    cash: Number(r.rows[0].cash),
    position: r.rows[0].position,
    last: Number(r.rows[0].last_processed_candle)
  };
}

async function insertTrade(c, t, candleTime) {
  await c.query(`INSERT INTO ls_trades(source_key,type,price,quantity,pnl,reason,executed_at,candle_time)
    VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT(source_key) DO NOTHING`,
    [
      t.key,
      t.type,
      String(t.price),
      String(t.qty),
      t.pnl == null ? null : String(t.pnl),
      t.reason,
      t.time,
      candleTime
    ]
  );
}

function openPosition(p, side, price, atrValue, candleTime, now) {
  // Controlli iniziali
  if (
    p.position ||
    (side !== "LONG" && side !== "SHORT") ||
    !(price > 0) ||
    !(atrValue > 0) ||
    !(p.cash > 0)
  ) {
    return null;
  }

  const equity = p.cash;
  const stopDistance = ATR_MULTIPLIER * atrValue;
  const riskBudget = equity * RISK_FRACTION;

  // Stop loss
  const stop = side === "LONG"
    ? price - stopDistance
    : price + stopDistance;

  if (!(stop > 0)) return null;

  // Rischio effettivo per unità, comprese le commissioni
  const riskPerUnit =
    stopDistance +
    price * FEE +
    stop * FEE;

  if (!(riskPerUnit > 0)) return null;

  // Target netto con rapporto rischio/rendimento 1:2
  const target = side === "LONG"
    ? (
        price * (1 + FEE) +
        REWARD_RISK * riskPerUnit
      ) / (1 - FEE)
    : (
        price * (1 - FEE) -
        REWARD_RISK * riskPerUnit
      ) / (1 + FEE);

  if (!(target > 0) || !Number.isFinite(target)) {
    return null;
  }

  // Dimensionamento della posizione
  const qtyByRisk = riskBudget / riskPerUnit;
  const qtyByExposure = (equity * MAX_EXPOSURE) / price;

  const qty = Math.min(qtyByRisk, qtyByExposure);

  if (!(qty > 0) || !Number.isFinite(qty)) {
    return null;
  }

  // Capitale impegnato e commissione di apertura
  const collateral = qty * price;
  const entryFee = collateral * FEE;

  if (collateral + entryFee > p.cash) {
    return null;
  }

  // Aggiornamento del portafoglio virtuale
  p.cash -= collateral + entryFee;

  p.position = {
    side,
    entry: price,
    quantity: qty,
    collateral,
    entryFee,
    stop,
    target,
    openedAt: now
  };

  const type = side === "LONG"
    ? "LONG_OPEN"
    : "SHORT_OPEN";

  return {
    key: `ls:${candleTime}:${type}`,
    type,
    price,
    qty,
    pnl: null,
    reason: `${side} aperto; stop ATR ${ATR_MULTIPLIER}x, target netto ${REWARD_RISK}R`,
    time: now
  };
}

function closePosition(p, price, reason, key, now) {
  if (!p.position || !(price > 0)) return null;

  const pos = p.position;

  const grossPnl = pos.side === "LONG"
    ? (price - pos.entry) * pos.quantity
    : (pos.entry - price) * pos.quantity;

  const exitFee = price * pos.quantity * FEE;
  const netPnl = grossPnl - pos.entryFee - exitFee;

  p.cash += pos.collateral + grossPnl - exitFee;

  const type = pos.side === "LONG" ? "LONG_CLOSE" : "SHORT_CLOSE";

  p.position = null;

  return {
    key,
    type,
    price,
    qty: pos.quantity,
    pnl: netPnl,
    reason,
    time: now
  };
}

async function cycle() {
  const m = await marketData();
  latestMarketPrice = m.price;

  const c = await pool.connect();
  const notices = [];

  let signal = { side: "WAIT", reason: "In attesa" };

  try {
    await c.query("BEGIN");

    const p = await getPortfolioForUpdate(c);
    const now = new Date().toISOString();
    const latest = m.candles[m.candles.length - 1];

    let exited = false;

    if (p.position) {
      const pos = p.position;

      const hitStop = pos.side === "LONG"
        ? m.price <= Number(pos.stop)
        : m.price >= Number(pos.stop);

      const hitTarget = pos.side === "LONG"
        ? m.price >= Number(pos.target)
        : m.price <= Number(pos.target);

      if (hitStop || hitTarget) {
        const reason = hitStop ? "Stop ATR raggiunto" : "Target 2R raggiunto";

        const trade = closePosition(
          p,
          m.price,
          reason,
          `ls:risk:${latest.time}:${hitStop ? "SL" : "TP"}`,
          now
        );

        if (trade) notices.push(trade);
        exited = true;
      }
    }

    if (latest.time > p.last) {
      signal = strategySignal(m.candles);

      if (!exited) {
        if (
          p.position &&
          (
            (p.position.side === "LONG" && signal.side === "SHORT") ||
            (p.position.side === "SHORT" && signal.side === "LONG")
          )
        ) {
          const trade = closePosition(
            p,
            latest.close,
            "Segnale opposto della strategia",
            `ls:${latest.time}:OPPOSITE_CLOSE`,
            now
          );

          if (trade) notices.push(trade);
        } else if (!p.position && signal.side !== "WAIT" && botEnabled) {
          const trade = openPosition(
            p,
            signal.side,
            latest.close,
            signal.atr,
            latest.time,
            now
          );

          if (trade) notices.push(trade);
        }
      }

      p.last = latest.time;
    }

    await c.query(
      "UPDATE ls_portfolio SET cash=$1,position=$2::jsonb,last_processed_candle=$3,updated_at=NOW() WHERE id=1",
      [String(p.cash), JSON.stringify(p.position), String(p.last)]
    );

    for (const t of notices) {
      await insertTrade(c, t, latest.time);
    }

    await c.query("COMMIT");
  } catch (e) {
    await c.query("ROLLBACK");
    throw e;
  } finally {
    c.release();
  }

  lastSuccessfulCycle = new Date().toISOString();

  for (const t of notices) {
    log("Operazione virtuale LONG/SHORT salvata", {
      type: t.type,
      price: t.price,
      pnl: t.pnl
    });

    try {
      await telegram(
        `GIPPE TRADE B - ${t.type}\n` +
        `BTC/EUR: ${t.price.toFixed(2)} €\n` +
        `Quantità: ${t.qty.toFixed(8)} BTC\n` +
        `${t.pnl == null ? t.reason : `Risultato netto: ${t.pnl.toFixed(2)} € · ${t.reason}`}\n` +
        `SIMULAZIONE PAPER: nessun ordine reale.`
      );
    } catch (e) {
      log("Telegram non inviato", e.message);
    }
  }

  return { price: m.price, signal };
}

async function publicStatus() {
  const [p, trades, control] = await Promise.all([
    pool.query(
      "SELECT cash::text,position,last_processed_candle::text,updated_at FROM ls_portfolio WHERE id=1"
    ),
    pool.query(
      "SELECT type,price::text,quantity::text,pnl::text,reason,executed_at FROM ls_trades ORDER BY id DESC LIMIT 30"
    ),
    pool.query("SELECT enabled FROM ls_control WHERE id=1")
  ]);

  if (!p.rowCount) throw new Error("Portafoglio LONG/SHORT non inizializzato.");

  const row = p.rows[0];
  const cash = Number(row.cash);
  const pos = row.position;
  const qty = pos ? Number(pos.quantity) : 0;

  const priceAvailable = Number.isFinite(latestMarketPrice) && latestMarketPrice > 0;
  const grossUnrealizedPnl = pos && priceAvailable
    ? (pos.side === "LONG"
        ? (latestMarketPrice - Number(pos.entry)) * qty
        : (Number(pos.entry) - latestMarketPrice) * qty)
    : null;
  const estimatedExitFee = pos && priceAvailable
    ? latestMarketPrice * qty * FEE
    : null;

  // Mark-to-market equity includes collateral, unrealized P&L and estimated exit fee.
  const marketValue = pos && priceAvailable
    ? Number(pos.collateral) + grossUnrealizedPnl - estimatedExitFee
    : 0;
  const equity = cash + marketValue;

  return {
    strategy: "B_LONG_SHORT",
    mode: "PAPER_ONLY",
    pair: "BTC/EUR",
    timeframe: "15m",
    pollSeconds: POLL_MS / 1000,
    running: control.rows[0]?.enabled === true && !stopping,
    lastSuccessfulCycle,
    lastPrice: priceAvailable ? latestMarketPrice : null,
    cash,
    position: pos ? {
      side: pos.side,
      entry: Number(pos.entry),
      quantity: qty,
      stop: Number(pos.stop),
      target: Number(pos.target),
      marketValue,
      unrealizedPnl: priceAvailable
        ? grossUnrealizedPnl - Number(pos.entryFee) - estimatedExitFee
        : null
    } : null,
    equity,
    startingCapital: START_CAPITAL,
    trades: trades.rows.map(t => ({
      type: t.type,
      price: Number(t.price),
      quantity: Number(t.quantity),
      pnl: t.pnl == null ? null : Number(t.pnl),
      reason: t.reason,
      time: t.executed_at
    })),
    updatedAt: row.updated_at,
    disclaimer: "SIMULAZIONE PAPER: nessun ordine reale, nessuna leva e nessuna operazione su margine."
  };
}

function startHttpApi() {
  apiServer = http.createServer(async (req, res) => {
    const origin = req.headers.origin;
    const allowed = !origin || origin === DASHBOARD_ORIGIN;

    if (origin && allowed) {
      res.setHeader("Access-Control-Allow-Origin", DASHBOARD_ORIGIN);
      res.setHeader("Vary", "Origin");
    }

    res.setHeader("Content-Type", "application/json; charset=utf-8");
    res.setHeader("Cache-Control", "no-store");

    if (req.method === "OPTIONS") {
      if (!allowed) {
        res.writeHead(403);
        return res.end(JSON.stringify({ error: "Origin non autorizzata." }));
      }

      res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
      res.setHeader("Access-Control-Allow-Headers", "Content-Type, Authorization");
      res.writeHead(204);
      return res.end();
    }

    if (!allowed) {
      res.writeHead(403);
      return res.end(JSON.stringify({ error: "Origin non autorizzata." }));
    }

    const url = new URL(req.url, `http://${req.headers.host || "localhost"}`);

    if (url.pathname === "/health") {
      res.writeHead(200);
      return res.end(JSON.stringify({
        ok: true,
        service: "gippe-trade-long-short-paper",
        lastSuccessfulCycle
      }));
    }

    if (url.pathname === "/api/long-short/status" && req.method === "GET") {
      try {
        const s = await publicStatus();
        res.writeHead(200);
        return res.end(JSON.stringify(s));
      } catch (e) {
        log("Errore status", e.message);
        res.writeHead(503);
        return res.end(JSON.stringify({ error: "Stato non disponibile." }));
      }
    }

    if (url.pathname === "/api/long-short/control" && req.method === "POST") {
      if (!CONTROL_TOKEN) {
        res.writeHead(503);
        return res.end(JSON.stringify({
          error: "Configura LONG_SHORT_CONTROL_TOKEN, distinto dal token del bot EMA."
        }));
      }

      const auth = String(req.headers.authorization || "");
      const supplied = auth.startsWith("Bearer ") ? auth.slice(7) : "";

      const a = Buffer.from(supplied);
      const b = Buffer.from(CONTROL_TOKEN);

      const authorized =
        a.length === b.length &&
        require("node:crypto").timingSafeEqual(a, b);

      if (!authorized) {
        res.writeHead(401);
        return res.end(JSON.stringify({ error: "Token non valido." }));
      }

      let body = "";

      try {
        for await (const chunk of req) {
          body += chunk;
          if (body.length > 1024) throw new Error("Richiesta troppo grande.");
        }

        const data = JSON.parse(body || "{}");

        if (data.action !== "pause" && data.action !== "resume") {
          res.writeHead(400);
          return res.end(JSON.stringify({ error: "Azione non valida." }));
        }

        const enabled = data.action === "resume";

        await pool.query(
          "UPDATE ls_control SET enabled=$1,updated_at=NOW() WHERE id=1",
          [enabled]
        );

        botEnabled = enabled;

        log(enabled ? "Strategia B riattivata" : "Strategia B in pausa");

        try {
          await telegram(
            `GIPPE TRADE B - ${enabled ? "RIATTIVATA" : "IN PAUSA"}. Solo simulazione PAPER.`
          );
        } catch {}

        res.writeHead(200);
        return res.end(JSON.stringify({ ok: true, running: enabled }));
      } catch (e) {
        res.writeHead(400);
        return res.end(JSON.stringify({ error: "Richiesta non valida." }));
      }
    }

    res.writeHead(404);
    return res.end(JSON.stringify({ error: "Endpoint non trovato." }));
  });

  apiServer.listen(API_PORT, "0.0.0.0", () => {
    log(`API LONG/SHORT in ascolto sulla porta ${API_PORT}.`);
  });
}

async function tick() {
  if (busy || stopping) return;

  busy = true;

  try {
    await cycle();
  } catch (e) {
    log("Errore ciclo LONG/SHORT", e.stack || e.message);

    try {
      await telegram(
        `GIPPE TRADE B - ERRORE\n${String(e.message).slice(0, 500)}\nNessun ordine reale eseguito.`
      );
    } catch {}
  } finally {
    busy = false;
  }
}

async function shutdown(sig) {
  if (stopping) return;

  stopping = true;
  log(`Arresto ${sig}`);

  if (apiServer) {
    await new Promise(resolve => apiServer.close(resolve));
  }

  try {
    await pool.end();
  } catch {}

  process.exit(0);
}

async function main() {
  log("Avvio GIPPE TRADE Strategia B PAPER.");

  await initialize();
  startHttpApi();

  await tick();

  const timer = setInterval(tick, POLL_MS);

  process.on("SIGTERM", () => {
    clearInterval(timer);
    shutdown("SIGTERM");
  });

  process.on("SIGINT", () => {
    clearInterval(timer);
    shutdown("SIGINT");
  });
}

main().catch(async e => {
  log("Avvio Strategia B fallito", e.stack || e.message);

  try {
    await pool.end();
  } catch {}

  process.exit(1);
});
