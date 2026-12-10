# GIPPE TRADE — Railway worker (paper trading only)

## Contenuto
- `package.json`: dipendenza PostgreSQL e comando `npm start`.
- `worker.js`: processo Node.js continuo.
- `legacy-state.json`: fotografia del portafoglio GitHub al 10/12/2026.

## Modalità e sicurezza
- Solo endpoint pubblici Kraken (BTC/EUR, candele 15 minuti e ticker).
- Nessuna API key privata Kraken e nessun ordine reale.
- Capitale storico importato una sola volta nel database, solo se il portafoglio è vuoto.
- Polling ogni 60 secondi; Telegram per operazioni, avvio, heartbeat ogni 4 ore ed errori.
- Stop loss e take profit valutati al prezzo ticker rilevato durante il polling; non garantiscono esecuzione esatta al livello impostato.

## Configurazione Railway (non avviare prima dei controlli)
1. Crea un nuovo servizio dal repository GitHub `gioromano2005-sys/gippe-trade`.
2. Imposta Root Directory a `/engine`.
3. Start Command: `npm start` (se non rilevato automaticamente).
4. Aggiungi le variabili segrete:
   - `DATABASE_URL`: riferimento alla variabile `DATABASE_URL` del servizio Postgres.
   - `TELEGRAM_BOT_TOKEN`: token Telegram, solo come variabile Railway segreta.
   - `TELEGRAM_CHAT_ID`: ID chat Telegram.
5. Non inserire chiavi Kraken private.

## Importazione
Al primo avvio, se la tabella `paper_portfolio` è vuota, importa `legacy-state.json` in una transazione. Se il portafoglio esiste già, lo snapshot non lo sovrascrive.

Prima dell'avvio controllare che `legacy-state.json` coincida ancora con l'ultimo `state/paper-portfolio.json` su GitHub. Durante la migrazione non devono girare contemporaneamente il vecchio workflow GitHub e il nuovo worker.
