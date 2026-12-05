#!/usr/bin/env python3
"""Token-free market watcher for the agent. One process, three threads:
  - price loop: every 60 s during NYSE RTH (8:30-15:00 CT, 12:00 on half days), free Yahoo feed
  - research poll (research_poll.py): every 12 min
  - dashboard HTTP server on PORT (serves only dashboard.html / dashboard.json)
Also starts headline_watch.py (headline_spike / filing / docket loops, see README).
Wakes the agent through the signed webhook only when a band is crossed, a fill/unknown position is seen during RTH+15, or the 07:30 overnight digest is due. See README.md.
Usage: python watcher.py            run forever
       python watcher.py --once     one dry check cycle (no wake sent), prints quotes
       python watcher.py --test-wake   send ONE test wake and print the HTTP status"""
import os, sys, time, json, math, threading, collections, traceback, socket
import http.server, socketserver
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import requests
from common import (p, now_ct, ts_ct, in_rth, in_fill_window, session, next_open, next_digest,
                    get_logger, jload, jsave, send_wake, UA, BASE)
import digest, book

PORT = int(os.environ.get('WATCHER_PORT', '8790'))
LOOP_S = 60
FEED_FAIL_LIMIT = 5
LEVEL = {'stop_hit': 3, 'trail_breach': 3, 'near_stop': 2, 'trigger_hit': 2, 'tp_reached': 3, 'vertical_move': 2,
         'near_trigger': 1, 'underlying_move': 1, 'volume_spike': 1}
REPEAT_L3_MIN = 30      # a level-3 condition that persists re-wakes every 30 min (the agent may not have sold yet)
CLEAR_AFTER_MIN = 15    # a latched reason must be inactive this long before it can wake again
log = get_logger('watcher', 'alerts.log')
ALERTS = collections.deque(jload('dashboard.json', {}).get('alerts', []), maxlen=50)

# ---------------- feed ----------------
class Feed:
    def __init__(self):
        self.s = None; self.crumb = None; self.host = 'query1'

    def _session(self):
        # fc.yahoo.com is often DNS-blocked by ad blockers, so fall back to the consent page for the A1/A3 cookie
        last = None
        for cookie_url in ('https://fc.yahoo.com', 'https://guce.yahoo.com/consent', 'https://login.yahoo.com/'):
            s = requests.Session(); s.headers['User-Agent'] = UA
            try:
                s.get(cookie_url, timeout=15)
                c = s.get('https://query2.finance.yahoo.com/v1/test/getcrumb', timeout=15)
                if c.status_code == 200 and c.text and '<' not in c.text and '{' not in c.text:
                    self.s, self.crumb = s, c.text.strip(); return
                last = f'crumb {c.status_code}'
            except Exception as e:
                last = type(e).__name__
        raise RuntimeError(f'no crumb ({last})')

    def quotes(self, symbols):
        """dict symbol -> quote dict from Yahoo v7 quote (query1, then query2; re-crumb on 401)."""
        last = None
        for attempt in range(2):
            if not self.s:
                self._session()
            for host in (self.host, 'query2' if self.host == 'query1' else 'query1'):
                try:
                    r = self.s.get(f'https://{host}.finance.yahoo.com/v7/finance/quote',
                                   params={'symbols': ','.join(symbols), 'crumb': self.crumb}, timeout=15)
                    if r.status_code == 401:
                        last = '401'; break
                    r.raise_for_status()
                    res = r.json()['quoteResponse']['result']
                    self.host = host
                    return {q['symbol']: q for q in res}
                except Exception as e:
                    last = f'{host}:{type(e).__name__}'
            self.s = None  # force new crumb
        raise RuntimeError(f'feed failed ({last})')

# ---------------- helpers ----------------
def tick_floor(x):
    t = 0.01 if x < 3 else 0.05
    return round(math.floor(x / t + 1e-9) * t, 2)

def elapsed_frac(t):
    s = session(t.date())
    if not s: return 0
    return max(0.0, min(1.0, (t - s[0]).total_seconds() / (s[1] - s[0]).total_seconds()))

def add_alert(kind, occ, msg, woke=None):
    a = {'ts': ts_ct(), 'kind': kind, 'occ': occ, 'msg': msg, 'woke': woke}
    ALERTS.appendleft(a)
    log.info(f"{a['ts']} ALERT {kind} {occ} {msg} woke={woke}")

# ---------------- core check ----------------
def check(feed, state, cfg, dry=False, rth=True):
    t = now_ct(); nowts = time.time()
    pos = cfg.get('positions', []); bands = cfg.get('bands', {})
    syms = sorted({s for s in ([x.get('occ') for x in pos] + [x.get('symbol') for x in pos]) if s})
    fs = state.setdefault('feed', {'fails': 0, 'down_woken': False, 'last_ok': None, 'last_err': None})
    rows = []
    try:
        q = feed.quotes(syms) if syms else {}
        if syms and not any(s in q for s in syms):
            raise RuntimeError('empty result')
        if fs['fails'] >= FEED_FAIL_LIMIT:
            add_alert('feed_recovered', '-', f"feed back after {fs['fails']} failed checks")
        fs.update(fails=0, down_woken=False, last_ok=ts_ct(), last_err=None)
    except Exception as e:
        fs['fails'] += 1 if rth else 0; fs['last_err'] = str(e)[:200]
        log.info(f'{ts_ct()} CHECK feed_error #{fs["fails"]} {e}')
        if rth and fs['fails'] >= FEED_FAIL_LIMIT and not fs['down_woken']:
            st = send_wake({'type': 'feed_down', 'symbol': None, 'option_id': None,
                            'reason': f'free feed failed {fs["fails"]} checks in a row during RTH: {fs["last_err"]}. Watching blind; check your broker directly.'},
                           log, dry=dry)
            fs['down_woken'] = True
            add_alert('feed_down', '-', fs['last_err'], st)
        state['last_check'] = ts_ct()
        return rows
    for x in pos:
        occ = x['occ']; oq = q.get(occ, {}); uq = q.get(x['symbol'], {})
        bid, ask = oq.get('bid'), oq.get('ask')
        und = uq.get('regularMarketPrice'); chg = uq.get('regularMarketChangePercent')
        vol = uq.get('regularMarketVolume'); avg10 = uq.get('averageDailyVolume10Day')
        ps = state.setdefault('pos', {}).setdefault(occ, {'peak_bid': None, 'latched': {}, 'last_wake': 0, 'last_level': 0})
        valid = bid is not None and ask is not None and not (bid == 0 and ask == 0)
        has_rules = x.get('has_rules', True) and x.get('stop') is not None
        armed = (x.get('trail') or {}).get('armed')
        trig = x.get('trail_trigger'); stop = x.get('stop')
        # peak: tracked from the first time bid reaches the trigger (or from the md peak once armed)
        if has_rules and valid and (armed or (trig is not None and bid >= trig) or ps['peak_bid']):
            ps['peak_bid'] = max([v for v in (ps['peak_bid'], bid, (x.get('trail') or {}).get('peak_bid')) if v is not None])
        vertical = (x.get('trail') or {}).get('vertical') or (chg is not None and abs(chg) >= bands.get('vertical_move_pct', 6))
        tp_pct = bands.get('trail_pct_vertical', .15) if vertical else bands.get('trail_pct', .25)
        trail_px = tick_floor(ps['peak_bid'] * (1 - tp_pct)) if (has_rules and armed and ps['peak_bid']) else None
        volx = None
        fr = elapsed_frac(t)
        if vol and avg10 and fr >= 0.08:
            volx = vol / (avg10 * fr)
        active = {}
        if has_rules and valid and rth:
            if bid <= stop: active['stop_hit'] = f'bid {bid} <= stop {stop}'
            elif bid <= stop * (1 + bands.get('near_stop_pct', .1)) + 1e-9: active['near_stop'] = f'bid {bid} within 10% of stop {stop}'
            if not armed:
                if bid >= trig: active['trigger_hit'] = f'bid {bid} >= trail trigger {trig}: {x["action_at_trigger"]}, cancel GTC TP'
                elif bid >= trig * bands.get('near_trigger_frac', .9): active['near_trigger'] = f'bid {bid} >= 0.9x trigger {trig}'
                if x.get('take_profit') and bid >= x['take_profit']: active['tp_reached'] = f'bid {bid} >= GTC TP {x["take_profit"]} (likely filled)'
            elif trail_px is not None and bid <= trail_px:
                active['trail_breach'] = f'bid {bid} <= trail {trail_px} (peak {ps["peak_bid"]}, {int(tp_pct*100)}%)'
            if armed and vertical and not x['trail'].get('vertical'):
                active['vertical_move'] = f'{x["symbol"]} {chg:+.1f}% vertical: tighten trail to 15%'
        if rth and chg is not None and abs(chg) >= bands.get('underlying_move_pct', 4):
            active['underlying_move'] = f'{x["symbol"]} {chg:+.1f}% intraday'
        if rth and volx and volx >= bands.get('volume_spike_x', 3):
            active['volume_spike'] = f'{x["symbol"]} volume {volx:.1f}x pro-rated 10d avg'
        # latch / cooldown
        lat = ps['latched']
        for r in list(lat):
            if r in active: lat[r] = nowts
            elif nowts - lat[r] > CLEAR_AFTER_MIN * 60: del lat[r]
        new = {r: m for r, m in active.items() if r not in lat}
        repeat = {r: m for r, m in active.items() if r in lat and LEVEL[r] == 3 and nowts - ps['last_wake'] >= REPEAT_L3_MIN * 60}
        fire = {**new, **repeat}
        woke = None
        if fire:
            lvl = max(LEVEL[r] for r in fire)
            cooled = nowts - ps['last_wake'] >= bands.get('cooldown_min', 10) * 60
            if cooled or lvl > ps['last_level']:
                reason = '; '.join(f'{r}: {m}' for r, m in sorted(fire.items(), key=lambda kv: -LEVEL[kv[0]]))
                woke = send_wake({'type': 'price_alert', 'symbol': occ, 'option_id': x.get('option_id'), 'reason': reason,
                                  'free_feed_bid': bid, 'free_feed_ask': ask, 'underlying': und}, log, dry=dry)
                for r in fire: lat[r] = nowts
                ps['last_wake'] = nowts; ps['last_level'] = lvl
                add_alert('wake', occ, reason, woke)
            else:
                log.info(f'{ts_ct()} HOLD(cooldown) {occ} {list(fire)}')
        pnl = round((bid - x['cost']) * 100 * x['qty'], 2) if valid else None
        row = {'occ': occ, 'symbol': x['symbol'], 'option_id': x.get('option_id'), 'qty': x['qty'], 'cost': x['cost'],
               'bid': bid, 'ask': ask, 'last': oq.get('regularMarketPrice'), 'opt_volume': oq.get('regularMarketVolume'),
               'quote_time': oq.get('regularMarketTime'), 'stop': stop, 'trigger': trig, 'take_profit': x.get('take_profit'),
               'trail_armed': armed, 'trail_px': trail_px, 'trail_pct': tp_pct, 'peak_bid': ps['peak_bid'],
               'pnl': pnl, 'pnl_pct': round((bid / x['cost'] - 1) * 100, 1) if valid and x['cost'] else None,
               'underlying': und, 'underlying_chg_pct': round(chg, 2) if chg is not None else None,
               'volume_x': round(volx, 2) if volx else None, 'active': list(active), 'time_stop': x.get('time_stop')}
        rows.append(row)
        log.info(f"{ts_ct()} CHECK {occ} bid {bid} ask {ask} und {und} ({row['underlying_chg_pct']}%) peak {ps['peak_bid']} trail {trail_px} active {list(active)} woke {woke}")
    for occ in list(state.get('pos', {})):
        if occ not in {x['occ'] for x in pos}: del state['pos'][occ]
    state['last_check'] = ts_ct()
    return rows


def sync_book(state, cfg, dry=False):
    """Rebuild alerts from local S05 files + live_positions (or a pulled book.json). Detect fills / unknown positions."""
    conf = jload('watcher.json', {})
    pulled = None
    url = conf.get('book_url') or os.environ.get('WATCHER_BOOK_URL')
    if url:
        pulled = book.pull_url(url, log)
        if pulled and pulled.get('live'):
            jsave('live_positions.json', pulled['live'] if 'options' in (pulled.get('live') or {}) else pulled)
        elif pulled and (pulled.get('options') is not None or pulled.get('equities') is not None):
            jsave('live_positions.json', pulled)
            pulled = {'live': pulled}
    try:
        doc, unknown_now, source = book.rebuild(bands=cfg.get('bands'), pulled=pulled)
        book.write_alerts(doc)
        cfg.clear(); cfg.update(doc)
        state['book_source'] = source
    except Exception as e:
        log.info(f'{ts_ct()} BOOK rebuild failed: {type(e).__name__}: {e}')
        return cfg
    curr = book.index_positions(doc.get('positions'))
    if not state.get('book_primed'):
        state['book'] = curr
        state['book_primed'] = True
        state['unknown_latched'] = {k: True for k, v in curr.items() if not v.get('has_rules')}
        log.info(f'{ts_ct()} BOOK primed {len(curr)} position(s) source={source} (no fill/unknown wakes)')
        return cfg
    fills, unks = book.diff_book(state.get('book'), curr)
    # only wake on unknowns we have not already reported
    latched = state.setdefault('unknown_latched', {})
    new_unks = [u for u in unks if u['key'] not in latched]
    for u in unks:
        latched[u['key']] = True
    for k in list(latched):
        if k not in curr:
            del latched[k]
    window = in_fill_window()
    events = [('fill', fills), ('unknown_position', new_unks)]
    for typ, evs in events:
        if not evs:
            continue
        reason = ' || '.join(e['title'] for e in evs)[:3500]
        payload = {'type': typ, 'symbol': evs[0].get('occ') or evs[0].get('symbol'),
                   'option_id': evs[0].get('option_id'), 'reason': reason}
        if window:
            st = send_wake(payload, log, dry=dry)
            add_alert(typ, payload['symbol'] or '-', reason, st)
        else:
            digest.append([{**e, 'kind': typ} for e in evs], log)
            add_alert(typ, payload['symbol'] or '-', reason + ' (queued for overnight digest)', None)
            log.info(f'{ts_ct()} {typ.upper()} off-hours, queued {len(evs)} item(s), no wake')
    state['book'] = curr
    return cfg

def write_dashboard(state, rows, cfg):
    t = now_ct()
    res = jload('research.json', {})
    dg = digest.load()
    nxt = digest.next_fire(t)
    jsave('dashboard.json', {
        'updated': ts_ct(), 'last_check': state.get('last_check'), 'market_open': in_rth(t),
        'fill_window': in_fill_window(t),
        'next_open': next_open(t).strftime('%a %Y-%m-%d %H:%M CT'), 'session_close': (session(t.date()) or (None, None))[1],
        'feed': state.get('feed', {}), 'positions': rows, 'alerts': list(ALERTS),
        'research': res.get('items', [])[:40], 'research_health': res.get('sources', {}), 'research_last': res.get('last_run'),
        'alerts_generated': cfg.get('generated'), 'wakes_today': sum(1 for w in jload('wakes.json', []) if str(w.get('ts', '')).startswith(t.strftime('%Y-%m-%d'))),
        'pending_digest': dg.get('items', []), 'digest_count': len(dg.get('items') or []),
        'digest_last_sent': dg.get('last_sent'),
        'next_digest': nxt.strftime('%a %Y-%m-%d %H:%M CT') if nxt else None,
        'book_source': state.get('book_source'), 'book_asof': cfg.get('live_asof') or cfg.get('generated'),
        'headline': _headline_summary(),
    })

def _headline_summary():
    try:
        import headline_watch
        return headline_watch.summary()
    except Exception as e:
        return {'error': f'{type(e).__name__}: {e}'}

# ---------------- dashboard server ----------------
class H(http.server.BaseHTTPRequestHandler):
    FILES = {'/': ('dashboard.html', 'text/html; charset=utf-8'), '/dashboard.html': ('dashboard.html', 'text/html; charset=utf-8'),
             '/dashboard.json': ('dashboard.json', 'application/json')}
    def do_GET(self):
        f = self.FILES.get(self.path.split('?')[0])
        if not f:
            self.send_error(404); return
        try:
            data = open(p(f[0]), 'rb').read()
        except Exception:
            self.send_error(503); return
        self.send_response(200); self.send_header('Content-Type', f[1]); self.send_header('Cache-Control', 'no-store')
        self.send_header('Content-Length', str(len(data))); self.end_headers(); self.wfile.write(data)
    def log_message(self, *a): pass

def start_server():
    srv = socketserver.ThreadingTCPServer(('0.0.0.0', PORT), H)   # bind failure = another instance is running
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv

# ---------------- main ----------------
def main():
    a = sys.argv[1:]
    if '--test-wake' in a:
        st = send_wake({'type': 'test', 'symbol': 'AAPL270115C00450000', 'option_id': 'c2618e5c-57a7-4d36-b0ea-14b676f496c4',
                        'reason': 'watcher signature test - log only, no action', 'test': True}, log)
        print('test wake HTTP status:', st); return
    feed = Feed(); state = jload('state.json', {}); cfg = jload('alerts.json', {'positions': []})
    if '--once' in a:
        rows = check(feed, state, cfg, dry=True, rth=True)
        print(json.dumps({'feed': state.get('feed'), 'positions': rows}, indent=1, default=str)); return
    try:
        start_server()
    except OSError as e:
        print(f'port {PORT} busy ({e}); another watcher is probably running. Exiting.'); return
    import research_poll
    threading.Thread(target=research_poll.run_forever, args=(log,), daemon=True).start()
    try:
        import headline_watch   # headline_spike / feeds / docket loops (added 2026-11-30)
        headline_watch.start(log)
    except Exception as e:
        log.info(f'{ts_ct()} HEADLINE start failed: {type(e).__name__}: {e}')
    log.info(f'{ts_ct()} START watcher pid {os.getpid()} port {PORT}')
    rows = []; last_off = 0
    while True:
        try:
            cfg = jload('alerts.json', cfg)
            cfg = sync_book(state, cfg)
            digest.flush_if_due(log)
            t = now_ct()
            # Price-band wakes only during RTH. Fill/unknown already handled in sync_book (RTH+15).
            if in_rth(t):
                rows = check(feed, state, cfg)
                jsave('state.json', state)
            elif in_fill_window(t) or time.time() - last_off > 1800:
                # In the 15 min after close, check quotes for the dashboard but rth=False so no price wakes.
                # Also refresh every 30 min off-hours.
                rows = check(feed, state, cfg, rth=False)
                last_off = time.time() if not in_fill_window(t) else last_off
                jsave('state.json', state)
            write_dashboard(state, rows, cfg)
        except Exception:
            log.info(f'{ts_ct()} ERROR {traceback.format_exc()[-800:]}')
        time.sleep(LOOP_S - (time.time() % LOOP_S) + 1)

if __name__ == '__main__':
    main()
