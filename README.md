# Market Watcher

A **token-free** market and news watcher that runs on a small always-on PC. It watches open positions and a watchlist every minute, polls primary-source disclosures and press-release feeds, and **wakes an AI trading agent through a signed webhook only when something needs judgment**. The agent spends nothing on routine checks.

It never holds broker credentials and never places orders. Free-feed quotes can lag, so the agent always re-checks with its broker before acting.

## What it watches

- **Position bands, every 60 s:** near stop, stop hit, scale-out trigger, take-profit reached, trailing-stop breach (tightened on vertical moves), big underlying moves, and volume spikes vs. a pro-rated 10-day average. Alerts latch and cool down so a persistent condition doesn't spam.
- **Fills and unknown positions:** it compares the live position snapshot with the rule files and flags anything new during market hours plus 15 minutes.
- **Headline spikes (`headline_watch.py`):** a 15-second batch-quote loop with a detector for sharp single-name moves vs. the index (broad-market moves are suppressed), plus PR Newswire, Business Wire, and GlobeNewswire feeds matched to watchlist names, SEC 8-K item filters, and regulatory dockets (Federal Register, FCC ECFS, state air permits).
- **Research (`research_poll.py`):** House Clerk and Senate eFD periodic transaction reports, the OGE 278 index, OpenInsider cluster buys, and Yahoo/Google News RSS for held tickers, with a seen-set so nothing wakes twice.
- **Overnight digest (`digest.py`):** off-hours items queue up and go out as one wake at 07:30 CT on the next NYSE trading day.
- **Calendar (`common.py`):** US Central time with DST built in (no tzdata needed on Windows) and NYSE holidays and half days.

A small dashboard (`dashboard.html`, served on port 8790) shows bands, alerts, wakes, pending digest items, and research. The server only serves the dashboard files.

## Wake protocol

Each wake is a JSON body POSTed to `WATCHER_WEBHOOK_URL` with an HMAC-SHA256 signature header:

```
X-Watcher-Signature: t=<unix>,v1=<hex(hmac(secret, "<t>.<raw body>"))>
{"type":"stop_hit|trail_breach|headline_spike|filing|overnight_digest|...","symbol":"XYZ","reason":"...","ts":"..."}
```

Rate caps per kind (hourly and daily) are set in `watchlist.json` under `params`. With no webhook URL set, every wake is logged as a dry run.

## Setup

```bash
pip install requests
cp watchlist.example.json watchlist.json        # your tickers and company-name aliases
cp watcher.example.json watcher.json            # optional book_url for a token-free position pull
export WATCHER_WEBHOOK_URL=https://...           # your agent's webhook
export WATCHER_WEBHOOK_SECRET=...                # or put it in a git-ignored sender.key file
export WATCHER_SEC_CONTACT=you@example.com       # SEC fair-access policy wants a contact in the User-Agent
```

Position rules come from plan files named `sim/S05-LIVE-<SYM>-<YYYY-MM-DD>-<strike><C|P>.md` (see `sim-example/`). Live quantities come from `live_positions.json`, or from `book_url` if it's set. The watcher merges them into `alerts.json` every minute.

## Run

```bash
python watcher.py --once                 # one dry check cycle, prints state
python sync_alerts.py --sim sim-example --live live_positions.example.json
python research_poll.py --once --dry
python headline_watch.py --quotes        # one live batch quote + latency
python watcher.py                        # run for real (dashboard on :8790)
```

On Windows, `start_watcher.cmd` starts it hidden and is safe to run from a scheduled task every few minutes as a watchdog (a second copy exits because the port is taken). `stop_watcher.ps1` stops it.

## License

MIT. Not financial advice; this is monitoring plumbing, not a trading strategy.
