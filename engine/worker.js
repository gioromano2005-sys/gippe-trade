/**
 * GIPPE TRADE — persistent paper-trading worker + read-only HTTP API.
 * PAPER ONLY: Kraken public market data; no private keys or real orders.
 */
"use strict";

const { Pool } = require("pg");
const fs = require("node:fs");
const path = require("node:path");
const http = require("node:http");

const DATABASE_URL = process.env.DATABASE_URL;
const BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN;
const CHAT_ID = process.env.TELEGRAM_CHAT_ID;
const CONTROL_TOKEN = process.env.CONTROL_TOKEN || "";
const PAIR = "XBTEUR";
const POLL_MS = 60_000;
const FEE = 0.004;
const ALLOCATION = 0.50;
const STOP_LOSS = 0.015;
const TAKE_PROFIT = 0.03;
const HEARTBEAT_MS = 4 * 60 * 60 * 1000;
const ERROR_COOLDOWN_MS = 15 * 60 * 1000;
const API_PORT = Number(process.env.PORT || 8080);
const DASHBOARD_ORIGIN = process.env.DASHBOARD_ORIGIN || "https://gioromano2005-sys.github.io";
const legacyPath = path.join(__dirname, "legacy-state.json");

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
let botEnabled = true;
let lastHeartbeat = 0;
let lastErrorAlert = 0;
let latestMarketPrice = null;
let lastSuccessfulCycle = null;
let apiServer = null;
const startedAt = new Date();

function log(message, data) {
  console.log(`[${new Date().toISOString()}] ${message}`, data || "");
}

async function telegram(message) {
  if (!BOT_TOKEN || !CHAT_ID) {
    log("Telegram non configurato: notifica saltata.");
    return;
  }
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
      headers: { "User-Agent": "GIPPE-TRADE-paper-engine/1.0" },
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
  const ok = Object.keys(o).find(k => k !== "last");
  const tk = Object.keys(t)[0];
  if (!ok || !tk) throw new Error("Risposta Kraken incompleta.");
  const candles = o[ok].slice(0, -1).map(x => ({
    time: Number(x[0]),
    close: Number(x[4])
  }));
  const price = Number(t[tk].c[0]);
  if (
    !candles.length ||
    !Number.isFinite(price) ||
    price <= 0 ||
    candles.some(c => !Number.isFinite(c.close) || c.close <= 0)
  ) {
    throw new Error("Dati Kraken non validi.");
  }
  return { candles, price };
}

function ema(values, period) {
  if (!values.length) return [];
  const a = 2 / (period + 1);
  let v = values[0];
  const out = [v];
  for (let i = 1; i < values.length; i++) {
    v = values[i] * a + v * (1 - a);
    out.push(v);
  }
  return out;
}

function signalAt(candles, i) {
  if (i < 1) return null;
  const closes = candles.slice(0, i + 1).map(c => c.close);
  const a = ema(closes, 9);
  const b = ema(closes, 21);
  const prev = a[i - 1] - b[i - 1];
  const curr = a[i] - b[i];
  if (prev <= 0 && curr > 0) return "BUY";
  if (prev >= 0 && curr < 0) return "SELL";
  return null;
}

async function initialize() {
  const c = await pool.connect();
  try {
    await c.query("BEGIN");
    await c.query("SELECT pg_advisory_xact_lock(726551901)");
    await c.query(`CREATE TABLE IF NOT EXISTS paper_portfolio(
      id INTEGER PRIMARY KEY CHECK(id=1),
      cash NUMERIC(24,12) NOT NULL,
      position JSONB,
      last_processed_candle BIGINT NOT NULL,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )`);
    await c.query(`CREATE TABLE IF NOT EXISTS paper_trades(
      id BIGSERIAL PRIMARY KEY,
      source_key TEXT UNIQUE,
      type TEXT NOT NULL CHECK(type IN ('BUY','SELL')),
      price NUMERIC(24,12) NOT NULL,
      quantity NUMERIC(24,16) NOT NULL,
      pnl NUMERIC(24,12),
      reason TEXT NOT NULL,
      executed_at TIMESTAMPTZ NOT NULL,
      candle_time BIGINT,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )`);
    await c.query(`CREATE TABLE IF NOT EXISTS bot_control(
      id INTEGER PRIMARY KEY CHECK(id=1),
      enabled BOOLEAN NOT NULL DEFAULT TRUE,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )`);
    await c.query(
      "INSERT INTO bot_control(id,enabled) VALUES(1,TRUE) ON CONFLICT(id) DO NOTHING"
    );

    const exists = await c.query("SELECT 1 FROM paper_portfolio WHERE id=1");
    if (!exists.rowCount) {
      if (!fs.existsSync(legacyPath)) {
        throw new Error("Portafoglio non presente nel database e legacy-state.json non trovato: importazione interrotta per proteggere il capitale virtuale.");
      }
      const s = JSON.parse(fs.readFileSync(legacyPath, "utf8"));
      if (!Number.isFinite(s.cash) || !Number.isFinite(s.lastProcessedCandle)) {
        throw new Error("Snapshot storico non valido.");
      }
      await c.query(
        "INSERT INTO paper_portfolio(id,cash,position,last_processed_candle) VALUES(1,$1,$2::jsonb,$3)",
        [String(s.cash), JSON.stringify(s.position ?? null), String(s.lastProcessedCandle)]
      );
      for (let i = 0; i < (s.trades || []).length; i++) {
        const t = s.trades[i];
        await c.query(
          `INSERT INTO paper_trades(source_key,type,price,quantity,pnl,reason,executed_at)
           VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(source_key) DO NOTHING`,
          [
            `legacy:${i}:${t.type}:${t.time}`,
            t.type,
            String(t.price),
            String(t.quantity),
            t.pnl == null ? null : String(t.pnl),
            t.reason || "Importazione storico",
            t.time
          ]
        );
      }
      log("Portafoglio storico importato", {
        cash: s.cash,
        trades: (s.trades || []).length
      });
    } else {
      log("Portafoglio già presente: importazione saltata.");
    }
    const control = await c.query("SELECT enabled FROM bot_control WHERE id=1");
    botEnabled = control.rowCount ? control.rows[0].enabled === true : true;
    log(botEnabled ? "Motore abilitato da bot_control." : "Motore in pausa da bot_control.");
    await c.query("COMMIT");
  } catch (e) {
    await c.query("ROLLBACK");
    throw e;
  } finally {
    c.release();
  }
}

async function portfolioForUpdate(c) {
  const r = await c.query(
    "SELECT cash::text,position,last_processed_candle::text FROM paper_portfolio WHERE id=1 FOR UPDATE"
  );
  if (!r.rowCount) throw new Error("Portafoglio non inizializzato.");
  return {
    cash: Number(r.rows[0].cash),
    position: r.rows[0].position,
    last: Number(r.rows[0].last_processed_candle)
  };
}

async function insertTrade(c, t, candleTime = null) {
  await c.query(
    `INSERT INTO paper_trades(source_key,type,price,quantity,pnl,reason,executed_at,candle_time)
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

function buy(p, price, reason, time, candle) {
  if (p.position) return null;
  const budget = p.cash * ALLOCATION;
  const fee = budget * FEE;
  const qty = (budget - fee) / price;
  if (!(qty > 0) || !Number.isFinite(qty)) return null;
  p.cash -= budget;
  p.position = { entry: price, quantity: qty, cost: budget, openedAt: time };
  return {
    key: `candle:${candle}:BUY`,
    type: "BUY",
    price,
    qty,
    pnl: null,
    reason,
    time,
    message:
      `🟢 GIPPE TRADE - ACQUISTO VIRTUALE\n` +
      `BTC/EUR: ${price.toFixed(2)} €\n` +
      `Quantità: ${qty.toFixed(8)} BTC\n` +
      `Capitale utilizzato: ${budget.toFixed(2)} €\n` +
      `Commissione stimata: ${fee.toFixed(2)} €\n` +
      `Motivo: ${reason}\n` +
      `Saldo residuo: ${p.cash.toFixed(2)} €\n` +
      `SIMULAZIONE - nessun ordine reale.`
  };
}

function sell(p, price, reason, time, key) {
  if (!p.position) return null;
  const pos = p.position;
  const gross = pos.quantity * price;
  const fee = gross * FEE;
  const net = gross - fee;
  const pnl = net - pos.cost;
  p.cash += net;
  p.position = null;
  return {
    key,
    type: "SELL",
    price,
    qty: pos.quantity,
    pnl,
    reason,
    time,
    message:
      `🔴 GIPPE TRADE - VENDITA VIRTUALE\n` +
      `BTC/EUR: ${price.toFixed(2)} €\n` +
      `Quantità: ${pos.quantity.toFixed(8)} BTC\n` +
      `Risultato netto: ${pnl.toFixed(2)} €\n` +
      `Commissione stimata: ${fee.toFixed(2)} €\n` +
      `Motivo: ${reason}\n` +
      `Saldo: ${p.cash.toFixed(2)} €\n` +
      `SIMULAZIONE - nessun ordine reale.`
  };
}

async function cycle() {
  const m = await marketData();
  latestMarketPrice = m.price;
  const c = await pool.connect();
  const notices = [];
  try {
    await c.query("BEGIN");
    const p = await portfolioForUpdate(c);
    const now = new Date().toISOString();
    let riskExit = false;

    // Risk exits have priority. If one fires, skip all historical EMA signals
    // in this cycle and advance the candle cursor to prevent stale re-entry.
    if (p.position) {
      const ret =
        (p.position.quantity * m.price * (1 - FEE) - p.position.cost) /
        p.position.cost;
      if (ret <= -STOP_LOSS) {
        const trade = sell(
          p,
          m.price,
          "Stop loss -1,5%",
          now,
          `risk:SL:${Math.floor(Date.now() / POLL_MS)}`
        );
        if (trade) notices.push(trade);
        riskExit = true;
      } else if (ret >= TAKE_PROFIT) {
        const trade = sell(
          p,
          m.price,
          "Take profit +3%",
          now,
          `risk:TP:${Math.floor(Date.now() / POLL_MS)}`
        );
        if (trade) notices.push(trade);
        riskExit = true;
      }
    }

    const pending = m.candles
      .filter(x => x.time > p.last)
      .sort((a, b) => a.time - b.time);

    if (riskExit) {
      if (pending.length) p.last = pending[pending.length - 1].time;
    } else {
      for (const candle of pending) {
        const i = m.candles.findIndex(x => x.time === candle.time);
        const sig = signalAt(m.candles, i);
        if (sig === "BUY" && !p.position) {
          const trade = buy(p, candle.close, "Incrocio EMA rialzista", now, candle.time);
          if (trade) notices.push(trade);
        } else if (sig === "SELL" && p.position) {
          const trade = sell(
            p,
            candle.close,
            "Incrocio EMA ribassista",
            now,
            `candle:${candle.time}:SELL`
          );
          if (trade) notices.push(trade);
        }
        p.last = candle.time;
      }
    }

    await c.query(
      "UPDATE paper_portfolio SET cash=$1,position=$2::jsonb,last_processed_candle=$3,updated_at=NOW() WHERE id=1",
      [String(p.cash), JSON.stringify(p.position), String(p.last)]
    );

    for (const t of notices.filter(Boolean)) {
      const ct = t.key.startsWith("candle:") ? Number(t.key.split(":")[1]) : null;
      await insertTrade(c, t, ct);
    }
    await c.query("COMMIT");
  } catch (e) {
    await c.query("ROLLBACK");
    throw e;
  } finally {
    c.release();
  }

  lastSuccessfulCycle = new Date().toISOString();

  for (const t of notices.filter(Boolean)) {
    log("Trade virtuale salvato", { type: t.type, price: t.price, reason: t.reason });
    try {
      await telegram(t.message);
    } catch (e) {
      log("Telegram non inviato dopo il salvataggio DB", e.message);
    }
  }

  if (Date.now() - lastHeartbeat >= HEARTBEAT_MS) {
    lastHeartbeat = Date.now();
    const r = await pool.query("SELECT cash::text,position FROM paper_portfolio WHERE id=1");
    const p = r.rows[0];
    try {
      await telegram(
        `🚀 GIPPE TRADE - MOTORE ATTIVO\n` +
        `BTC/EUR: ${m.price.toFixed(2)} €\n` +
        `Saldo virtuale: ${Number(p.cash).toFixed(2)} €\n` +
        `Posizione: ${p.position ? "APERTA" : "NESSUNA"}\n` +
        `Controllo ogni 60 secondi.\n` +
        `SIMULAZIONE - nessun ordine reale.`
      );
    } catch (e) {
      log("Heartbeat Telegram non inviato", e.message);
    }
  }
}

async function getPublicStatus() {
  const [p, trades] = await Promise.all([
    pool.query(
      `SELECT cash::text,position,last_processed_candle::text,updated_at
       FROM paper_portfolio WHERE id=1`
    ),
    pool.query(
      `SELECT type,price::text,quantity::text,pnl::text,reason,executed_at
       FROM paper_trades ORDER BY id DESC LIMIT 20`
    )
  ]);

  if (!p.rowCount) throw new Error("Portafoglio non inizializzato.");
  const row = p.rows[0];
  const cash = Number(row.cash);
  const position = row.position;
  const qty = position ? Number(position.quantity) : 0;
  const entry = position ? Number(position.entry) : null;
  const marketValue = position && latestMarketPrice ? qty * latestMarketPrice : 0;
  const equity = cash + marketValue;

  return {
    bot: "GIPPE TRADE",
    mode: "PAPER",
    exchange: "Kraken public market data",
    pair: "BTC/EUR",
    timeframe: "15m",
    pollSeconds: POLL_MS / 1000,
    running: botEnabled && !stopping,
    startedAt: startedAt.toISOString(),
    lastSuccessfulCycle,
    lastPrice: latestMarketPrice,
    cash,
    position: position
      ? {
          entry,
          quantity: qty,
          openedAt: position.openedAt,
          marketValue,
          unrealizedPnl: latestMarketPrice
            ? qty * latestMarketPrice * (1 - FEE) - Number(position.cost)
            : null
        }
      : null,
    equity,
    trades: trades.rows.map(t => ({
      type: t.type,
      price: Number(t.price),
      quantity: Number(t.quantity),
      pnl: t.pnl == null ? null : Number(t.pnl),
      reason: t.reason,
      time: t.executed_at
    })),
    updatedAt: row.updated_at,
    disclaimer: "SIMULAZIONE: nessun ordine reale viene inviato a Kraken."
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
    if (url.pathname === "/api/control" && req.method === "POST") {
      if (!CONTROL_TOKEN) {
        res.writeHead(503);
        return res.end(JSON.stringify({ error: "Controllo remoto non configurato: manca CONTROL_TOKEN." }));
      }
      const auth = String(req.headers.authorization || "");
      const supplied = auth.startsWith("Bearer ") ? auth.slice(7) : "";
      const a = Buffer.from(supplied);
      const b = Buffer.from(CONTROL_TOKEN);
      const authorized = a.length === b.length && require("node:crypto").timingSafeEqual(a, b);
      if (!authorized) {
        res.writeHead(401);
        return res.end(JSON.stringify({ error: "Token di controllo non valido." }));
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
          "UPDATE bot_control SET enabled=$1,updated_at=NOW() WHERE id=1",
          [enabled]
        );
        botEnabled = enabled;
        log(enabled ? "Motore riattivato da dashboard." : "Motore messo in pausa da dashboard.");
        try {
          await telegram(
            `${enabled ? "▶️" : "⏸️"} GIPPE TRADE - ${enabled ? "MOTORE RIATTIVATO" : "MOTORE IN PAUSA"}\n` +
            `Il portafoglio virtuale e lo storico sono conservati.\n` +
            `Modalità PAPER: nessun ordine reale su Kraken.`
          );
        } catch (e) {
          log("Notifica controllo Telegram fallita", e.message);
        }
        res.writeHead(200);
        return res.end(JSON.stringify({ ok: true, running: botEnabled }));
      } catch (e) {
        res.writeHead(400);
        return res.end(JSON.stringify({ error: "Richiesta non valida." }));
      }
    }

    if (req.method !== "GET") {
      res.writeHead(405);
      return res.end(JSON.stringify({ error: "Metodo non consentito." }));
    }

    if (url.pathname === "/health") {
      res.writeHead(200);
      return res.end(JSON.stringify({
        ok: true,
        service: "gippe-trade-engine",
        lastSuccessfulCycle
      }));
    }

    if (url.pathname === "/api/status") {
      try {
        const status = await getPublicStatus();
        res.writeHead(200);
        return res.end(JSON.stringify(status));
      } catch (e) {
        log("Errore API status", e.message);
        res.writeHead(503);
        return res.end(JSON.stringify({ error: "Stato temporaneamente non disponibile." }));
      }
    }

    res.writeHead(404);
    return res.end(JSON.stringify({ error: "Endpoint non trovato." }));
  });

  apiServer.listen(API_PORT, "0.0.0.0", () => {
    log(`API HTTP in ascolto sulla porta ${API_PORT}.`);
  });
}

async function tick() {
  if (busy || stopping || !botEnabled) return;
  busy = true;
  try {
    await cycle();
  } catch (e) {
    log("Errore ciclo motore", e.stack || e.message);
    if (Date.now() - lastErrorAlert >= ERROR_COOLDOWN_MS) {
      lastErrorAlert = Date.now();
      try {
        await telegram(
          `⚠️ GIPPE TRADE - ERRORE MOTORE\n${String(e.message).slice(0, 600)}\nNessun ordine reale eseguito.`
        );
      } catch {}
    }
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
  log("Avvio worker GIPPE TRADE PAPER.");
  if (!CONTROL_TOKEN) log("ATTENZIONE: CONTROL_TOKEN non configurato; comandi remoti disabilitati.");
  await initialize();
  startHttpApi();

  try {
    await telegram(
      "🚀 GIPPE TRADE - Worker Railway avviato.\n" +
      "Modalità SIMULAZIONE: nessun ordine reale su Kraken.\n" +
      "Controllo BTC/EUR ogni 60 secondi."
    );
  } catch (e) {
    log("Notifica avvio Telegram fallita", e.message);
  }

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
  log("Avvio fallito", e.stack || e.message);
  try {
    await telegram(`🚨 GIPPE TRADE - AVVIO FALLITO\n${String(e.message).slice(0, 600)}`);
  } catch {}
  try {
    await pool.end();
  } catch {}
  process.exit(1);
});
