/**
 * GIPPE TRADE — persistent paper-trading worker.
 * PAPER ONLY: Kraken public market data; no private keys or real orders.
 */
"use strict";
const { Pool } = require("pg");
const fs = require("node:fs");
const path = require("node:path");

const DATABASE_URL = process.env.DATABASE_URL;
const BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN;
const CHAT_ID = process.env.TELEGRAM_CHAT_ID;
const PAIR = "XBTEUR";
const POLL_MS = 60_000;
const FEE = 0.004;
const ALLOCATION = 0.50;
const STOP_LOSS = 0.015;
const TAKE_PROFIT = 0.03;
const HEARTBEAT_MS = 4 * 60 * 60 * 1000;
const ERROR_COOLDOWN_MS = 15 * 60 * 1000;
const legacyPath = path.join(__dirname, "legacy-state.json");

if (!DATABASE_URL) {
  console.error("DATABASE_URL mancante.");
  process.exit(1);
}
const pool = new Pool({
  connectionString: DATABASE_URL,
  ssl: process.env.PGSSLMODE === "disable" ? false : { rejectUnauthorized: false },
  max: 5, connectionTimeoutMillis: 10000, idleTimeoutMillis: 30000
});
let busy = false, stopping = false, lastHeartbeat = 0, lastErrorAlert = 0;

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
      method: "POST", headers: {"content-type":"application/json"},
      body: JSON.stringify({chat_id: CHAT_ID, text: message}), signal: controller.signal
    });
    if (!r.ok) throw new Error(`Telegram HTTP ${r.status}`);
  } finally { clearTimeout(timer); }
}
async function getJson(url) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 12000);
  try {
    const r = await fetch(url, {headers: {"User-Agent":"GIPPE-TRADE-paper-engine/1.0"}, signal:controller.signal});
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    const j = await r.json();
    if (j.error?.length) throw new Error(j.error.join(", "));
    return j.result;
  } finally { clearTimeout(timer); }
}
async function marketData() {
  const [o, t] = await Promise.all([
    getJson(`https://api.kraken.com/0/public/OHLC?pair=${PAIR}&interval=15`),
    getJson(`https://api.kraken.com/0/public/Ticker?pair=${PAIR}`)
  ]);
  const ok = Object.keys(o).find(k => k !== "last");
  const tk = Object.keys(t)[0];
  if (!ok || !tk) throw new Error("Risposta Kraken incompleta.");
  const candles = o[ok].slice(0, -1).map(x => ({time:Number(x[0]), close:Number(x[4])}));
  const price = Number(t[tk].c[0]);
  if (!candles.length || !Number.isFinite(price) || price <= 0 ||
      candles.some(c => !Number.isFinite(c.close) || c.close <= 0)) throw new Error("Dati Kraken non validi.");
  return {candles, price};
}
function ema(values, period) {
  if (!values.length) return [];
  const a = 2/(period+1); let v = values[0]; const out = [v];
  for (let i=1;i<values.length;i++) { v = values[i]*a + v*(1-a); out.push(v); }
  return out;
}
function signalAt(candles, i) {
  if (i < 1) return null;
  const closes = candles.slice(0,i+1).map(c=>c.close);
  const a=ema(closes,9), b=ema(closes,21);
  const prev=a[i-1]-b[i-1], curr=a[i]-b[i];
  if (prev<=0 && curr>0) return "BUY";
  if (prev>=0 && curr<0) return "SELL";
  return null;
}
async function initialize() {
  const c=await pool.connect();
  try {
    await c.query("BEGIN");
    await c.query("SELECT pg_advisory_xact_lock(726551901)");
    await c.query(`CREATE TABLE IF NOT EXISTS paper_portfolio(
      id INTEGER PRIMARY KEY CHECK(id=1), cash NUMERIC(24,12) NOT NULL,
      position JSONB, last_processed_candle BIGINT NOT NULL,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`);
    await c.query(`CREATE TABLE IF NOT EXISTS paper_trades(
      id BIGSERIAL PRIMARY KEY, source_key TEXT UNIQUE,
      type TEXT NOT NULL CHECK(type IN ('BUY','SELL')),
      price NUMERIC(24,12) NOT NULL, quantity NUMERIC(24,16) NOT NULL,
      pnl NUMERIC(24,12), reason TEXT NOT NULL, executed_at TIMESTAMPTZ NOT NULL,
      candle_time BIGINT, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`);
    const exists=await c.query("SELECT 1 FROM paper_portfolio WHERE id=1");
    if (!exists.rowCount) {
      const s=JSON.parse(fs.readFileSync(legacyPath,"utf8"));
      if (!Number.isFinite(s.cash) || !Number.isFinite(s.lastProcessedCandle)) throw new Error("Snapshot storico non valido.");
      await c.query("INSERT INTO paper_portfolio(id,cash,position,last_processed_candle) VALUES(1,$1,$2::jsonb,$3)",
        [String(s.cash),JSON.stringify(s.position ?? null),String(s.lastProcessedCandle)]);
      for (let i=0;i<(s.trades||[]).length;i++) {
        const t=s.trades[i];
        await c.query(`INSERT INTO paper_trades(source_key,type,price,quantity,pnl,reason,executed_at)
          VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(source_key) DO NOTHING`,
          [`legacy:${i}:${t.type}:${t.time}`,t.type,String(t.price),String(t.quantity),
           t.pnl==null?null:String(t.pnl),t.reason||"Importazione storico",t.time]);
      }
      log("Portafoglio storico importato", {cash:s.cash, trades:(s.trades||[]).length});
    } else log("Portafoglio già presente: importazione saltata.");
    await c.query("COMMIT");
  } catch(e) { await c.query("ROLLBACK"); throw e; }
  finally { c.release(); }
}
async function portfolioForUpdate(c) {
  const r=await c.query("SELECT cash::text,position,last_processed_candle::text FROM paper_portfolio WHERE id=1 FOR UPDATE");
  if (!r.rowCount) throw new Error("Portafoglio non inizializzato.");
  return {cash:Number(r.rows[0].cash),position:r.rows[0].position,last:Number(r.rows[0].last_processed_candle)};
}
async function insertTrade(c,t,candleTime=null) {
  await c.query(`INSERT INTO paper_trades(source_key,type,price,quantity,pnl,reason,executed_at,candle_time)
    VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT(source_key) DO NOTHING`,
    [t.key,t.type,String(t.price),String(t.qty),t.pnl==null?null:String(t.pnl),t.reason,t.time,candleTime]);
}
function buy(p,price,reason,time,candle) {
  if (p.position) return null;
  const budget=p.cash*ALLOCATION, fee=budget*FEE, qty=(budget-fee)/price;
  if (!(qty>0)) return null;
  p.cash-=budget; p.position={entry:price,quantity:qty,cost:budget,openedAt:time};
  return {key:`candle:${candle}:BUY`,type:"BUY",price,qty,pnl:null,reason,time,
    message:`🟢 GIPPE TRADE - ACQUISTO VIRTUALE\nBTC/EUR: ${price.toFixed(2)} €\nQuantità: ${qty.toFixed(8)} BTC\nCapitale utilizzato: ${budget.toFixed(2)} €\nCommissione stimata: ${fee.toFixed(2)} €\nMotivo: ${reason}\nSaldo residuo: ${p.cash.toFixed(2)} €\nSIMULAZIONE - nessun ordine reale.`};
}
function sell(p,price,reason,time,key) {
  if (!p.position) return null;
  const pos=p.position, gross=pos.quantity*price, fee=gross*FEE, net=gross-fee, pnl=net-pos.cost;
  p.cash+=net; p.position=null;
  return {key,type:"SELL",price,qty:pos.quantity,pnl,reason,time,
    message:`🔴 GIPPE TRADE - VENDITA VIRTUALE\nBTC/EUR: ${price.toFixed(2)} €\nQuantità: ${pos.quantity.toFixed(8)} BTC\nRisultato netto: ${pnl.toFixed(2)} €\nCommissione stimata: ${fee.toFixed(2)} €\nMotivo: ${reason}\nSaldo: ${p.cash.toFixed(2)} €\nSIMULAZIONE - nessun ordine reale.`};
}
async function cycle() {
  const m=await marketData(), c=await pool.connect(), notices=[];
  try {
    await c.query("BEGIN");
    const p=await portfolioForUpdate(c), now=new Date().toISOString();
    if (p.position) {
      const ret=(p.position.quantity*m.price*(1-FEE)-p.position.cost)/p.position.cost;
      if (ret<=-STOP_LOSS) notices.push(sell(p,m.price,"Stop loss -1,5%",now,`risk:SL:${Math.floor(Date.now()/POLL_MS)}`));
      else if (ret>=TAKE_PROFIT) notices.push(sell(p,m.price,"Take profit +3%",now,`risk:TP:${Math.floor(Date.now()/POLL_MS)}`));
    }
    const pending=m.candles.filter(x=>x.time>p.last).sort((a,b)=>a.time-b.time);
    for (const candle of pending) {
      const i=m.candles.findIndex(x=>x.time===candle.time), sig=signalAt(m.candles,i);
      if (sig==="BUY" && !p.position) notices.push(buy(p,candle.close,"Incrocio EMA rialzista",now,candle.time));
      else if (sig==="SELL" && p.position) notices.push(sell(p,candle.close,"Incrocio EMA ribassista",now,`candle:${candle.time}:SELL`));
      p.last=candle.time;
    }
    await c.query("UPDATE paper_portfolio SET cash=$1,position=$2::jsonb,last_processed_candle=$3,updated_at=NOW() WHERE id=1",
      [String(p.cash),JSON.stringify(p.position),String(p.last)]);
    for (const t of notices.filter(Boolean)) {
      const ct=t.key.startsWith("candle:")?Number(t.key.split(":")[1]):null;
      await insertTrade(c,t,ct);
    }
    await c.query("COMMIT");
  } catch(e) { await c.query("ROLLBACK"); throw e; }
  finally { c.release(); }
  for (const t of notices.filter(Boolean)) {
    log("Trade virtuale salvato",{type:t.type,price:t.price,reason:t.reason});
    try { await telegram(t.message); } catch(e) { log("Telegram non inviato dopo il salvataggio DB",e.message); }
  }
  if (Date.now()-lastHeartbeat>=HEARTBEAT_MS) {
    lastHeartbeat=Date.now();
    const r=await pool.query("SELECT cash::text,position FROM paper_portfolio WHERE id=1");
    const p=r.rows[0];
    try { await telegram(`🚀 GIPPE TRADE - MOTORE ATTIVO\nBTC/EUR: ${m.price.toFixed(2)} €\nSaldo virtuale: ${Number(p.cash).toFixed(2)} €\nPosizione: ${p.position?"APERTA":"NESSUNA"}\nControllo ogni 60 secondi.\nSIMULAZIONE - nessun ordine reale.`); }
    catch(e) { log("Heartbeat Telegram non inviato",e.message); }
  }
}
async function tick() {
  if (busy||stopping) return; busy=true;
  try { await cycle(); }
  catch(e) {
    log("Errore ciclo motore",e.stack||e.message);
    if (Date.now()-lastErrorAlert>=ERROR_COOLDOWN_MS) {
      lastErrorAlert=Date.now();
      try { await telegram(`⚠️ GIPPE TRADE - ERRORE MOTORE\n${String(e.message).slice(0,600)}\nNessun ordine reale eseguito.`); } catch {}
    }
  } finally { busy=false; }
}
async function shutdown(sig) {
  if (stopping) return; stopping=true; log(`Arresto ${sig}`);
  try { await pool.end(); } catch {} process.exit(0);
}
async function main() {
  log("Avvio worker GIPPE TRADE PAPER.");
  await initialize();
  try { await telegram("🚀 GIPPE TRADE - Worker Railway avviato.\nModalità SIMULAZIONE: nessun ordine reale su Kraken.\nControllo BTC/EUR ogni 60 secondi."); }
  catch(e) { log("Notifica avvio Telegram fallita",e.message); }
  await tick();
  const timer=setInterval(tick,POLL_MS);
  process.on("SIGTERM",()=>{clearInterval(timer);shutdown("SIGTERM");});
  process.on("SIGINT",()=>{clearInterval(timer);shutdown("SIGINT");});
}
main().catch(async e=>{
  log("Avvio fallito",e.stack||e.message);
  try { await telegram(`🚨 GIPPE TRADE - AVVIO FALLITO\n${String(e.message).slice(0,600)}`); } catch {}
  try { await pool.end(); } catch {}
  process.exit(1);
});
