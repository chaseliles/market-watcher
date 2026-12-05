#!/usr/bin/env python3
"""Headline-spike watcher (token-free). Three loops, started as daemon threads by watcher.py:
  spike_loop  : every ~15 s, one Yahoo v7 batch quote for watchlist.json tickers. RTH: fires when the last ~60 s
                volume is >= vol_x times its trailing-20-min median 60 s volume AND price moved >= move_pct (net of SPY).
                Extended hours (07:00-08:30, 15:00-19:00 CT): price-only (>= ext_move_pct in ext_window_s), digest by default.
  feeds_loop  : every 45 s 06:00-19:00 CT (5 min otherwise): SEC EDGAR current 8-K Atom (watchlist CIKs), PR Newswire,
                Business Wire RSS, GlobeNewswire (via Google News RSS; the direct feed often returns 403), matched to watchlist names.
  docket_loop : once a day ~06:45 CT: TCEQ NSR pending air-permit postings, Federal Register API, FCC ECFS (DEMO_KEY).
                Hits go to pending_digest.json only.
Wakes go through common.send_wake (signed; secret never printed). RTH -> wake (type headline_spike / filing);
outside RTH -> pending_digest.json (the existing 07:30 overnight_digest), never a per-item wake.
CLI:  python headline_watch.py --sim          replay the real BE 2026-11-30 15 s tape through the detector (dry, no wake)
      python headline_watch.py --quotes       one live batch quote + latency report (no wake)
      python headline_watch.py --feeds --dry  one feeds poll, print matches (primes seen-set on first run, no wake)
      python headline_watch.py --docket --dry one docket poll (no digest write with --dry)
      python headline_watch.py --test-wake    send ONE wake labeled TEST (type headline_spike, test:true)"""
import os, sys, re, time, json, html, statistics, collections, threading, traceback, datetime as dt
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import requests
from common import p, now_ct, ts_ct, in_rth, session, jload, jsave, send_wake, get_logger, UA
import digest

SEC_UA = 'MarketWatcher/1.0 ' + os.environ.get('WATCHER_SEC_CONTACT', 'you@example.com')   # SEC fair-access policy requires a contact in the UA
STATE = 'headline_state.json'
SEEN = 'headline_seen.json'
_lock = threading.Lock()

def cfg():
    return jload('watchlist.json', {})

def P(c, k, d):
    return (c.get('params') or {}).get(k, d)

def _hm(t):
    return t.strftime('%H:%M')

def in_ext(t, c):
    if not session(t.date()):
        return False
    return any(a <= _hm(t) < b for a, b in P(c, 'ext_hours_ct', [['07:00', '08:30'], ['15:00', '19:00']]))

# ------------------------------------------------------------------ state / caps
_S = None
def st_load():
    """One shared in-memory state for all three threads (no lost updates to caps/debounce); persisted by st_save."""
    global _S
    with _lock:
        if _S is None:
            _S = jload(STATE, {})
            for k, v in (('caps', {}), ('debounce', {}), ('recent', []), ('health', {})):
                _S.setdefault(k, v)
        return _S

def st_save(s):
    with _lock:
        s['recent'] = s['recent'][-60:]
        for _ in range(3):
            try:
                snap = json.loads(json.dumps(s, default=str)); break
            except RuntimeError:   # another thread changed a dict mid-copy; retry
                time.sleep(0.05)
        else:
            return
        jsave(STATE, snap)

def cap_ok(s, kind, per_hour, per_day, take=True):
    """Global rate cap per kind. Returns True if a wake is allowed (and records it when take)."""
    now = time.time(); day = now_ct().strftime('%Y-%m-%d')
    c = s['caps'].setdefault(kind, {'day': day, 'n_day': 0, 'times': []})
    if c['day'] != day:
        c.update(day=day, n_day=0, times=[])
    c['times'] = [x for x in c['times'] if now - x < 3600]
    if len(c['times']) >= per_hour or c['n_day'] >= per_day:
        return False
    if take:
        c['times'].append(now); c['n_day'] += 1
    return True

def note(s, kind, msg, woke=None, log=None):
    r = {'ts': ts_ct(), 'kind': kind, 'msg': msg[:400], 'woke': woke}
    s['recent'].append(r)
    if log: log.info(f"{r['ts']} HEADLINE {kind} {msg[:600]} woke={woke}")

# ------------------------------------------------------------------ quotes
class Quotes:
    def __init__(self):
        from watcher import Feed   # reuse the crumb/cookie logic from watcher.py
        self.f = Feed()
    def get(self, syms):
        out = {}
        for i in range(0, len(syms), 120):
            out.update(self.f.quotes(syms[i:i + 120]))
        return out

# ------------------------------------------------------------------ detector (pure; used live and by --sim)
class Detector:
    def __init__(self, c):
        self.c = c
        self.h = collections.defaultdict(lambda: collections.deque(maxlen=140))   # ticker -> (t, price, cumvol), ~35 min at 15 s
        self.ext = collections.defaultdict(lambda: collections.deque(maxlen=80))  # ticker -> (t, price)

    @staticmethod
    def _at(dq, t_target):
        """sample at or just before t_target"""
        best = None
        for x in dq:
            if x[0] <= t_target: best = x
            else: break
        return best

    def add_rth(self, tk, t, price, cumvol):
        dq = self.h[tk]
        if dq and (cumvol < dq[-1][2] or t - dq[-1][0] > 900):
            dq.clear()          # new day / gap: restart baseline
        if dq and t - dq[-1][0] < 3:
            return
        dq.append((t, price, cumvol))

    def window_vol_series(self, tk, t_end, w):
        """60 s volumes for each sample older than the current window, within baseline_min minutes."""
        dq = list(self.h[tk]); base = P(self.c, 'baseline_min', 20) * 60
        vals = []
        for x in dq:
            if x[0] > t_end - w or x[0] < t_end - base: continue
            prev = self._at(self.h[tk], x[0] - w)
            if prev and x[0] - prev[0] >= w * 0.7:
                vals.append((x[2] - prev[2]) * w / max(1, x[0] - prev[0]))
        return vals

    def eval_rth(self, tk, adv10=None, idx_move=0.0):
        """Returns signal dict or None."""
        dq = self.h[tk]
        if len(dq) < P(self.c, 'warmup_samples', 30): return None
        t, px, cv = dq[-1]; w = P(self.c, 'window_s', 60)
        ref = self._at(dq, t - w)
        if not ref or t - ref[0] < w * 0.7: return None
        wvol = cv - ref[2]
        base = self.window_vol_series(tk, t, w)
        if len(base) < 10: return None
        med = statistics.median(base)
        floor = (adv10 or 0) / 390.0 * (w / 60.0) * P(self.c, 'adv_floor_frac', 0.3)
        b = max(med, floor, 1.0)
        volx = wvol / b
        # price move: now vs window start, and vs the extreme inside the window (catches a spike that started mid-window)
        wprices = [x[1] for x in dq if x[0] >= ref[0]]
        mv_ref = (px / ref[1] - 1) * 100
        mv_ext = max((px / min(wprices) - 1) * 100, (px / max(wprices) - 1) * 100, key=abs)
        mv = max(mv_ref, mv_ext, key=abs)
        rel = mv - idx_move
        dollars = wvol * px
        sig = {'symbol': tk, 'price': round(px, 4), 'ref_price': round(ref[1], 4), 'move_pct': round(mv, 2), 'rel_move_pct': round(rel, 2),
               'index_move_pct': round(idx_move, 2), 'window_s': int(t - ref[0]), 'window_vol': int(wvol), 'baseline_vol': int(b),
               'median_vol': int(med), 'vol_x': round(volx, 1), 'window_dollars': int(dollars), 'dir': 'up' if rel > 0 else 'down'}
        if volx >= P(self.c, 'vol_x', 8.0) and abs(rel) >= P(self.c, 'move_pct', 2.0) and dollars >= P(self.c, 'min_window_dollars', 2e6):
            return sig
        return None

    def add_ext(self, tk, t, price):
        dq = self.ext[tk]
        if dq and t - dq[-1][0] > 900: dq.clear()
        if dq and t - dq[-1][0] < 3: return
        dq.append((t, price))

    def eval_ext(self, tk):
        dq = self.ext[tk]
        if len(dq) < 3: return None
        t, px = dq[-1]; w = P(self.c, 'ext_window_s', 120)
        old = [x for x in dq if x[0] >= t - w]
        if not old or t - old[0][0] < 30: return None
        lo = min(x[1] for x in old); hi = max(x[1] for x in old)
        mv = max((px / lo - 1) * 100, (px / hi - 1) * 100, key=abs)
        if abs(mv) >= P(self.c, 'ext_move_pct', 4.0):
            return {'symbol': tk, 'price': px, 'move_pct': round(mv, 2), 'window_s': int(t - old[0][0]), 'session': 'extended',
                    'dir': 'up' if mv > 0 else 'down'}
        return None

def debounce_ok(s, sig, c, take=True):
    d = s['debounce'].get(sig['symbol'])
    now = time.time()
    if d:
        age = (now - d['t']) / 60
        if age < P(c, 'debounce_min', 45) and not (d['dir'] != sig['dir'] and age >= P(c, 'opposite_dir_min', 15)):
            return False
    if take:
        s['debounce'][sig['symbol']] = {'t': now, 'dir': sig['dir'], 'ts': ts_ct()}
    return True

def spike_reason(sig):
    if sig.get('session') == 'extended':
        return (f"{sig['symbol']} {sig['dir']} {sig['move_pct']:+.2f}% in {sig['window_s']}s (extended hours, price-only, no volume check) "
                f"last {sig['price']}. Unverified price spike; confirm a headline before acting.")
    return (f"{sig['symbol']} {sig['dir']} {sig['move_pct']:+.2f}% ({sig['rel_move_pct']:+.2f}% net of SPY) in {sig['window_s']}s on "
            f"{sig['vol_x']}x normal 60s volume ({sig['window_vol']:,} sh, ~${sig['window_dollars']/1e6:.1f}M); {sig['ref_price']} -> {sig['price']}. "
            f"Free Yahoo feed; unverified price/volume spike - confirm the headline on X (2+ wire/flow accounts) or a filing before any S12 paper ticket. Never live.")

def handle_spikes(sigs, s, c, log, dry=False, broad=False):
    t = now_ct(); rth = in_rth(t)
    if broad:
        note(s, 'broad_move', f"{len(sigs)} names fired together ({', '.join(x['symbol'] for x in sigs[:10])}) - macro move, no per-name wake", None, log)
        return
    for sig in sigs:
        if not debounce_ok(s, sig, c):
            continue
        ext = sig.get('session') == 'extended'
        reason = spike_reason(sig)
        if rth or (ext and P(c, 'extended_wake', False)):
            if cap_ok(s, 'spike', P(c, 'max_spike_wakes_hour', 4), P(c, 'max_spike_wakes_day', 12)):
                st = send_wake({'type': 'headline_spike', 'symbol': sig['symbol'], 'option_id': None, 'reason': reason,
                                'underlying': sig['price'], 'source': 'price_volume', 'signal': sig}, log, dry=dry)
                note(s, 'spike', reason, st, log)
                continue
            note(s, 'spike_capped', reason, None, log)
        digest.append([{'key': f"spike|{sig['symbol']}|{ts_ct()[:16]}", 'source': 'headline_spike', 'kind': 'headline_spike',
                        'ticker': sig['symbol'], 'title': reason}], log)
        note(s, 'spike_digest', reason, None, log)

def spike_loop(log, stop=None):
    q = None; det = None; last_cfg = None; fails = 0
    while not (stop and stop.is_set()):
        c = cfg(); t0 = time.time()
        try:
            if det is None or json.dumps(c.get('params')) != last_cfg:
                det = det or Detector(c); det.c = c; last_cfg = json.dumps(c.get('params'))
            t = now_ct(); rth = in_rth(t); ext = P(c, 'extended', True) and in_ext(t, c) and not rth
            sess = session(t.date())
            if rth or ext:
                q = q or Quotes()
                idx = c.get('index_symbol', 'SPY')
                syms = list(dict.fromkeys(c.get('tickers', []) + [idx]))
                tq = time.time(); res = q.get(syms); lat = time.time() - tq
                fails = 0
                s = st_load(); now = time.time()
                lags = []
                for tk, x in res.items():
                    if rth:
                        pt, px, cv = x.get('regularMarketTime'), x.get('regularMarketPrice'), x.get('regularMarketVolume')
                        if not (pt and px and cv): continue
                        lags.append(now - pt)
                        if now - pt > P(c, 'stale_quote_s', 90): continue
                        det.add_rth(tk, now, float(px), float(cv))
                    else:
                        ms = x.get('marketState', '')
                        px = x.get('preMarketPrice') if ms.startswith('PRE') else x.get('postMarketPrice')
                        pt = x.get('preMarketTime') if ms.startswith('PRE') else x.get('postMarketTime')
                        if not (px and pt) or now - pt > 180: continue
                        lags.append(now - pt)
                        det.add_ext(tk, now, float(px))
                sigs = []
                if rth and sess and (t - sess[0]).total_seconds() >= P(c, 'skip_after_open_min', 10) * 60:
                    idx_move = 0.0
                    dqi = det.h.get(idx)
                    if dqi and len(dqi) > 3:
                        r = Detector._at(dqi, dqi[-1][0] - P(c, 'window_s', 60))
                        if r: idx_move = (dqi[-1][1] / r[1] - 1) * 100
                    for tk in c.get('tickers', []):
                        sg = det.eval_rth(tk, (res.get(tk) or {}).get('averageDailyVolume10Day'), idx_move)
                        if sg: sigs.append(sg)
                    broad = len(sigs) >= P(c, 'broad_move_names', 5) or abs(idx_move) >= P(c, 'broad_index_move_pct', 0.6)
                elif ext:
                    for tk in c.get('tickers', []):
                        sg = det.eval_ext(tk)
                        if sg: sigs.append(sg)
                    broad = len(sigs) >= P(c, 'broad_move_names', 5)
                if sigs:
                    handle_spikes(sigs, s, c, log, broad=broad)
                lags.sort()
                s['health']['quotes'] = {'ok': True, 'last_ok': ts_ct(), 'n': len(res), 'call_s': round(lat, 2),
                                         'median_quote_age_s': round(lags[len(lags) // 2], 1) if lags else None,
                                         'p90_quote_age_s': round(lags[int(len(lags) * .9)], 1) if lags else None,
                                         'session': 'rth' if rth else 'extended'}
                st_save(s)
            else:
                det = None   # fresh baseline each session
                time.sleep(30); continue
        except Exception as e:
            fails += 1; q = None if fails % 3 == 0 else q
            s = st_load(); s['health']['quotes'] = {'ok': False, 'last_err': f'{type(e).__name__}: {str(e)[:150]}', 'fails': fails, 'ts': ts_ct()}
            st_save(s)
            if fails in (1, 5, 20) or fails % 100 == 0:
                log.info(f'{ts_ct()} HEADLINE quotes FAIL #{fails} {type(e).__name__}: {str(e)[:150]}')
            time.sleep(min(120, 15 * fails))
        time.sleep(max(1, P(c, 'spike_poll_s', 15) - (time.time() - t0)))

# ------------------------------------------------------------------ feeds
H = {'User-Agent': UA}
TAG = re.compile(r'\((?:NYSE(?: American| Arca)?|NASDAQ|Nasdaq(?: GS| GM| CM)?|NasdaqGS|NasdaqGM|Cboe BZX|TSX|OTCQX|OTC)\s*:\s*([A-Z][A-Z.]{0,5})', re.I)
STRONG = re.compile(r'\b(acqui\w*|merger|definitive agreement|partnership|strategic|collaborat\w*|selected|award\w*|contract|orders?|supply|supplier|'
                    r'invest(?:s|ed|ing|ment)?|stake|guidance|preliminary|FDA|approv\w*|clearance|phase 3|topline|licens\w*|buyback|repurchase|'
                    r'offering|bankrupt\w*|chapter 11|resign\w*|halt\w*)\b', re.I)
NOISE = re.compile(r'investor conference|to participate|participate in|webcast|conference call|to present at|fireside|annual meeting|'
                   r'declares? (?:quarterly )?dividend|to report|to announce .*results|class action|shareholder alert|investor alert|law firm|'
                   r'investigation on behalf|reminds investors', re.I)
US_TAG = re.compile(r'\((?:NYSE(?: American| Arca)?|NASDAQ|Nasdaq(?: GS| GM| CM)?|NasdaqGS|NasdaqGM)\s*:\s*([A-Z][A-Z.]{0,5})', re.I)
WAKE_8K = re.compile(r'Item (1\.01|1\.02|2\.01|2\.05|2\.06|3\.01|4\.02|7\.01|8\.01)')

def _names_regex(c):
    out = {}
    for tk, al in (c.get('names') or {}).items():
        al = [a for a in al if a]
        if al:
            out[tk] = re.compile(r'(?<![\w&])(' + '|'.join(re.escape(a) for a in al) + r')(?![\w&])')
    return out

def _movers_regex(c):
    m = c.get('movers') or []
    return re.compile(r'(?<!\w)(' + '|'.join(re.escape(a) for a in m) + r')(?!\w)') if m else None

def _rss_items(text):
    out = []
    for it in re.findall(r'<item[ >](.*?)</item>', text, re.S):
        g = lambda tag: html.unescape(re.sub(r'<!\[CDATA\[|\]\]>', '', (re.search(rf'<{tag}[^>]*>(.*?)</{tag}>', it, re.S) or [None, ''])[1])).strip()
        out.append({'title': ' '.join(g('title').split()), 'link': g('link') or g('guid'), 'desc': re.sub(r'<[^>]+>', ' ', g('description'))[:600],
                    'pub': g('pubDate')})
    return out

_cik = {'t': 0, 'map': {}}
def cik_map(c):
    """ticker -> CIK (int) from SEC company_tickers.json, cached on disk for a day."""
    if time.time() - _cik['t'] < 86400 and _cik['map']:
        return _cik['map']
    cache = jload('sec_tickers_cache.json', {})
    if not cache or time.time() - cache.get('t', 0) > 86400:
        try:
            j = requests.get('https://www.sec.gov/files/company_tickers.json', headers={'User-Agent': SEC_UA}, timeout=30).json()
            cache = {'t': time.time(), 'map': {v['ticker']: int(v['cik_str']) for v in j.values()}}
            jsave('sec_tickers_cache.json', cache)
        except Exception:
            pass
    _cik.update(t=time.time(), map=cache.get('map', {}))
    return _cik['map']

def poll_edgar(c):
    x = requests.get('https://www.sec.gov/cgi-bin/browse-edgar?action=getcurrent&type=8-K&company=&dateb=&owner=include&start=0&count=100&output=atom',
                     headers={'User-Agent': SEC_UA}, timeout=30)
    x.raise_for_status()
    cm = cik_map(c); want = {cm[t]: t for t in c.get('tickers', []) if t in cm}
    out = []
    for e in re.findall(r'<entry>(.*?)</entry>', x.text, re.S):
        title = html.unescape((re.search(r'<title>(.*?)</title>', e, re.S) or [None, ''])[1]).strip()
        link = (re.search(r'<link[^>]*href="([^"]+)"', e) or [None, ''])[1]
        summ = html.unescape(re.sub(r'<[^>]+>', ' ', html.unescape((re.search(r'<summary[^>]*>(.*?)</summary>', e, re.S) or [None, ''])[1])))
        m = re.search(r'\((\d{10})\)', title)
        if not m: continue
        cik = int(m.group(1))
        if cik not in want: continue
        items = ' '.join(re.findall(r'Item \d\.\d\d[^I]{0,60}', ' '.join(summ.split())))[:300]
        out.append({'key': f'edgar|{link}', 'source': 'edgar_8k', 'kind': 'filing', 'ticker': want[cik],
                    'title': f"8-K {want[cik]}: {title} {items}".strip(), 'url': link, 'wake': bool(WAKE_8K.search(items))})
    return out

def match_pr(src, items, c, nre, mre):
    """Wake-worthy: (a) a watchlist issuer's own release (exchange tag) with a strong word, or (b) a US-listed issuer's release
    naming a mover (SpaceX, NVIDIA, OpenAI...) with a deal word (partner_pr, the BE/NVTS pattern). A watchlist name merely
    mentioned in someone else's release (e.g. a private company's AWS deal) rides along / goes to the digest, never wakes."""
    out = []; wl = set(c.get('tickers', []))
    deal = re.compile(r'\b(' + c.get('deal_words', 'partner|agreement|order|supply|invest') + r')', re.I)
    for it in items:
        title = it['title']; text = title + ' ' + it.get('desc', '')
        tags = [m.upper() for m in TAG.findall(text)]; us_tags = [m.upper() for m in US_TAG.findall(text)]
        issuer = next((t for t in tags if t in wl), None)
        named = [tk for tk, rx in nre.items() if rx.search(title)]
        mover = mre.search(title) if mre else None
        noisy = bool(NOISE.search(title))
        kind = None; tk = None; wake = False
        if issuer:
            kind, tk = 'press_release', issuer
            wake = bool(STRONG.search(title)) and not noisy
        elif mover and deal.search(title) and us_tags:
            kind, tk = 'partner_pr', us_tags[0]
            wake = not noisy
        elif named and STRONG.search(title) and not noisy:
            kind, tk = 'mention', named[0]
        if not kind: continue
        key = re.sub(r'\W+', ' ', title.lower()).strip()[:120]
        out.append({'key': f'{src}|{key}', 'source': src, 'kind': kind, 'ticker': tk,
                    'title': f"{src} [{tk}] {title}" + (f" (mentions {mover.group(1)})" if kind == 'partner_pr' else ''),
                    'url': it.get('link'), 'wake': wake})
    return out

FEEDS = {
    'prnewswire': 'https://www.prnewswire.com/rss/news-releases-list.rss',
    'businesswire': 'https://feed.businesswire.com/rss/home/?rss=G1QFDERJXkJeGVtRWA==',
    'globenewswire': 'https://news.google.com/rss/search?q=site:globenewswire.com+when:1h&hl=en-US&gl=US&ceid=US:en',
}

def poll_feeds(log, dry=False, only=None):
    c = cfg(); nre = _names_regex(c); mre = _movers_regex(c)
    seen = jload(SEEN, {}); s = st_load(); fresh = []
    srcs = only or (['edgar_8k'] + list(FEEDS))
    for src in srcs:
        try:
            if src == 'edgar_8k':
                items = poll_edgar(c)
            else:
                r = requests.get(FEEDS[src], headers=H, timeout=30); r.raise_for_status()
                raw = _rss_items(r.text)
                if not raw: raise RuntimeError('0 items in feed')
                items = match_pr(src, raw, c, nre, mre)
            prime = src not in seen
            ss = set(seen.get(src, []))
            new = [i for i in items if i['key'] not in ss]
            for i in new:
                i['primed'] = prime; i['found'] = ts_ct()
                if not prime: fresh.append(i)
            seen[src] = list(ss | {i['key'] for i in items})[-3000:]
            s['health'][src] = {'ok': True, 'last_ok': ts_ct(), 'matched': len(items), 'new': len(new), 'primed': prime}
        except Exception as e:
            h = s['health'].get(src, {}); h.update(ok=False, last_err=f'{type(e).__name__}: {str(e)[:150]}', last_fail=ts_ct())
            s['health'][src] = h
            log.info(f'{ts_ct()} HEADLINE feed {src} FAIL {type(e).__name__}: {str(e)[:150]}')
    if not dry:
        jsave(SEEN, seen)
    dispatch_feed_items(fresh, s, c, log, dry)
    st_save(s)
    return fresh

def dispatch_feed_items(fresh, s, c, log, dry=False):
    if not fresh: return
    if not in_rth():
        q = [i for i in fresh if i.get('wake')]
        if q and not dry:
            digest.append(q, log)
        note(s, 'feed_digest', f"{len(q)} of {len(fresh)} new item(s) queued for overnight digest: " + ' || '.join(i['title'][:120] for i in (q or fresh)[:5]), None, log)
        return
    wake = [i for i in fresh if i.get('wake')]
    ride = [i for i in fresh if not i.get('wake')]
    partner = [i for i in wake if i['kind'] == 'partner_pr']
    keep_partner = []
    for i in partner:
        if cap_ok(s, 'partner', 99, P(c, 'max_partner_wakes_day', 3)): keep_partner.append(i)
        else: ride.append(i)
    wake = [i for i in wake if i['kind'] != 'partner_pr'] + keep_partner
    for typ, grp in (('filing', [i for i in wake if i['kind'] == 'filing']),
                     ('headline_spike', [i for i in wake if i['kind'] != 'filing'])):
        if not grp: continue
        if not cap_ok(s, 'feed', P(c, 'max_feed_wakes_hour', 4), P(c, 'max_feed_wakes_day', 12)):
            if not dry: digest.append(grp, log)
            note(s, 'feed_capped', f'{typ}: {len(grp)} item(s) capped -> digest', None, log); continue
        reason = ' || '.join(f"[{i['source']}/{i['kind']}] {i['title']} {i.get('url') or ''}" for i in grp)
        if ride: reason += ' || also: ' + '; '.join(i['title'][:100] for i in ride[:5])
        st = send_wake({'type': typ, 'symbol': ','.join(sorted({i['ticker'] for i in grp if i.get('ticker')})) or None, 'option_id': None,
                        'reason': f"{len(grp)} new item(s): {reason}"[:3500], 'source': 'feeds'}, log, dry=dry)
        note(s, typ, reason, st, log)

def feeds_loop(log, stop=None):
    last_gnw = 0
    while not (stop and stop.is_set()):
        c = cfg(); t = now_ct(); t0 = time.time()
        busy = 6 <= t.hour < 19 and session(t.date())
        only = ['edgar_8k', 'prnewswire', 'businesswire']
        if time.time() - last_gnw >= P(c, 'gnw_poll_s', 300):
            only.append('globenewswire'); last_gnw = time.time()
        try:
            poll_feeds(log, only=only)
        except Exception:
            log.info(f'{ts_ct()} HEADLINE feeds ERROR {traceback.format_exc()[-500:]}')
        wait = P(c, 'feeds_poll_s', 45) if busy else P(c, 'feeds_poll_off_s', 300)
        time.sleep(max(5, wait - (time.time() - t0)))

# ------------------------------------------------------------------ dockets (daily)
def docket_tceq(c):
    r = requests.get('https://www.tceq.texas.gov/assets/public/permitting/air/reports/applications/nsr-pending-permits.html', headers=H, timeout=60)
    r.raise_for_status()
    comp = [x.upper() for x in c.get('docket_companies', [])]
    kw = re.compile(c.get('docket_keywords', 'DATA CENTER'), re.I)
    upd = (re.search(r'Data Updated:\s*([^<]+)', r.text) or [None, '?'])[1].strip()
    out = []
    for row in re.findall(r'<tr.*?</tr>', r.text, re.S):
        tx = ' '.join(html.unescape(re.sub(r'<[^>]+>', ' ', row)).split())
        m = re.search(r'#(\d{5,7})', row.replace('\r\n', ''))
        if not m: continue
        up = tx.upper()
        hit = next((x for x in comp if x in up), None) or (kw.search(tx) and kw.search(tx).group(0))
        if not hit: continue
        pdf = re.findall(r'href="(/assets/public/permitting/air/reports/applications/[^"]+)"', row.replace('\r\n', ''))
        out.append({'key': f'tceq|{m.group(1)}', 'source': 'tceq_nsr', 'kind': 'docket',
                    'title': f"TCEQ NSR pending air permit (match {hit}; page data {upd}): {tx[:220]}",
                    'url': 'https://www.tceq.texas.gov' + pdf[0] if pdf else 'https://www.tceq.texas.gov/assets/public/permitting/air/reports/applications/nsr-pending-permits.html'})
    return out

def docket_fedreg(c):
    out = []; since = (now_ct() - dt.timedelta(days=3)).strftime('%Y-%m-%d')
    for term in c.get('docket_terms', []):
        r = requests.get('https://www.federalregister.gov/api/v1/documents.json',
                         params={'per_page': 20, 'order': 'newest', 'conditions[term]': f'"{term}"', 'conditions[publication_date][gte]': since},
                         headers={'User-Agent': SEC_UA, 'Accept': 'application/json'}, timeout=30)
        r.raise_for_status()
        for d in r.json().get('results', []) or []:
            out.append({'key': f"fedreg|{d.get('document_number')}", 'source': 'federal_register', 'kind': 'docket',
                        'title': f"Federal Register ({term}) {d.get('publication_date')}: {d.get('title', '')[:200]}", 'url': d.get('html_url')})
        time.sleep(1)
    return out

def docket_fcc(c):
    """FCC ECFS full-text search (free DEMO_KEY, ~30 req/h shared). Keeps only filings whose FILER is a docket company
    (full-text hits on public comments are noise). 3 calls/day."""
    out = []; since = (now_ct() - dt.timedelta(days=3)).strftime('%Y-%m-%d')
    comp = [x.upper() for x in c.get('docket_companies', [])]
    for term in ('"Space Exploration Technologies"', '"X.AI"', '"Tesla, Inc."'):
        r = requests.get('https://publicapi.fcc.gov/ecfs/filings', params={'api_key': 'DEMO_KEY', 'q': term, 'sort': 'date_received,DESC',
                         'limit': 25}, headers=H, timeout=30)
        if r.status_code == 429: raise RuntimeError('DEMO_KEY rate limited')
        r.raise_for_status()
        for f in r.json().get('filing', []) or []:
            if str(f.get('date_received', ''))[:10] < since: continue
            filers = ', '.join(x.get('name', '') for x in f.get('filers', []) or [])
            if not any(k in filers.upper() for k in comp): continue
            fid = f.get('id_submission'); proc = ', '.join(x.get('name', '') for x in f.get('proceedings', []) or [])[:80]
            out.append({'key': f'fcc|{fid}', 'source': 'fcc_ecfs', 'kind': 'docket',
                        'title': f"FCC ECFS {str(f.get('date_received', ''))[:10]} {(f.get('submissiontype') or {}).get('short', '')} by {filers[:80]} in docket {proc}",
                        'url': f'https://www.fcc.gov/ecfs/search/search-filings/filing/{fid}'})
        time.sleep(2)
    return out

DOCKETS = {'tceq_nsr': docket_tceq, 'federal_register': docket_fedreg, 'fcc_ecfs': docket_fcc}

def poll_dockets(log, dry=False):
    c = cfg(); seen = jload(SEEN, {}); s = st_load(); fresh = []
    for src, fn in DOCKETS.items():
        try:
            items = fn(c)
            prime = src not in seen; ss = set(seen.get(src, []))
            new = [i for i in items if i['key'] not in ss]
            if not prime: fresh += new
            seen[src] = list(ss | {i['key'] for i in items})[-3000:]
            s['health'][src] = {'ok': True, 'last_ok': ts_ct(), 'matched': len(items), 'new': len(new), 'primed': prime}
        except Exception as e:
            h = s['health'].get(src, {}); h.update(ok=False, last_err=f'{type(e).__name__}: {str(e)[:150]}', last_fail=ts_ct()); s['health'][src] = h
            log.info(f'{ts_ct()} HEADLINE docket {src} FAIL {type(e).__name__}: {str(e)[:150]}')
    if not dry:
        jsave(SEEN, seen)
        if fresh: digest.append(fresh, log)
    if fresh: note(s, 'docket_digest', f"{len(fresh)} docket hit(s) -> digest: " + ' || '.join(i['title'][:120] for i in fresh[:5]), None, log)
    s['docket_last_run'] = now_ct().strftime('%Y-%m-%d'); s['docket_last_ts'] = ts_ct()
    st_save(s)
    return fresh

def docket_loop(log, stop=None):
    while not (stop and stop.is_set()):
        c = cfg(); t = now_ct(); s = st_load()
        due = s.get('docket_last_run') != t.strftime('%Y-%m-%d') and (t.hour, t.minute) >= (P(c, 'docket_hour_ct', 6), P(c, 'docket_minute_ct', 45))
        if due:
            try:
                poll_dockets(log)
            except Exception:
                log.info(f'{ts_ct()} HEADLINE docket ERROR {traceback.format_exc()[-500:]}')
        time.sleep(300)

# ------------------------------------------------------------------ start / dashboard summary
def start(log):
    for fn in (spike_loop, feeds_loop, docket_loop):
        threading.Thread(target=fn, args=(log,), daemon=True, name=fn.__name__).start()
    log.info(f'{ts_ct()} HEADLINE watch started ({len(cfg().get("tickers", []))} tickers)')

def summary():
    s = jload(STATE, {})
    return {'health': s.get('health', {}), 'recent': list(reversed(s.get('recent', [])))[:20], 'debounce': s.get('debounce', {}),
            'docket_last': s.get('docket_last_ts')}

# ------------------------------------------------------------------ CLI tests
def sim(verbose=True):
    """Replay the real BE 15 s tape (2026-11-30 14:15-15:00 CT, broker bars) through the detector."""
    d = json.load(open(p('sim_be_20261130.json'))); c = cfg(); det = Detector(c)
    be, spy = d['BE'], d['SPY']; fired = None
    for i, (ts, px, cv) in enumerate(be):
        t = dt.datetime.strptime(ts[:19], '%Y-%m-%dT%H:%M:%S').replace(tzinfo=dt.timezone.utc).timestamp() + 15  # bar close
        det.add_rth('BE', t, px, cv); det.add_rth('SPY', t, spy[i][1], spy[i][2])
        r = Detector._at(det.h['SPY'], t - 60); im = (spy[i][1] / r[1] - 1) * 100 if r else 0
        sg = det.eval_rth('BE', None, im)
        if sg and not fired:
            ct = dt.datetime.fromtimestamp(t, dt.timezone.utc).replace(tzinfo=None) - dt.timedelta(hours=6)
            fired = (ct.strftime('%H:%M:%S CT'), sg)
    return fired

if __name__ == '__main__':
    a = sys.argv[1:]; lg = get_logger('watcher', 'alerts.log')
    if '--sim' in a:
        f = sim(); print('SIM fired at', f[0] if f else None); print(json.dumps(f[1] if f else None, indent=1))
    elif '--quotes' in a:
        c = cfg(); q = Quotes(); syms = c.get('tickers', []) + [c.get('index_symbol', 'SPY')]
        t0 = time.time(); r = q.get(syms); lat = time.time() - t0; now = time.time()
        ages = sorted(now - (x.get('postMarketTime') or x.get('preMarketTime') or x.get('regularMarketTime') or now) for x in r.values())
        miss = [s for s in syms if s not in r]
        print(json.dumps({'requested': len(syms), 'returned': len(r), 'missing': miss, 'call_s': round(lat, 2),
                          'age_median_s': round(ages[len(ages)//2], 1), 'age_p90_s': round(ages[int(len(ages)*.9)], 1),
                          'states': collections.Counter(x.get('marketState') for x in r.values()),
                          'source': collections.Counter(x.get('quoteSourceName') for x in r.values())}, indent=1, default=str))
    elif '--feeds' in a:
        f = poll_feeds(lg, dry='--dry' in a); print(json.dumps(jload(STATE, {}).get('health'), indent=1)); print('fresh', len(f))
        for i in f[:20]: print(' ', i['kind'], i['title'][:150])
    elif '--docket' in a:
        f = poll_dockets(lg, dry='--dry' in a); print(json.dumps(jload(STATE, {}).get('health'), indent=1)); print('fresh', len(f))
    elif '--test-wake' in a:
        f = sim()
        sig = f[1] if f else {}
        body = {'type': 'headline_spike', 'symbol': 'BE', 'option_id': None, 'test': True, 'source': 'TEST',
                'reason': 'TEST - simulated headline_spike, log only, do not trade or open tickets. Replay of BE 2026-11-30 tape fired at '
                          f"{f[0] if f else '?'}: " + (spike_reason(sig) if sig else '') +
                          ' || TEST feed item: [prnewswire/press_release] TEST Bloom Energy (NYSE: BE) selected by SpaceX for Starbase (simulated)',
                'underlying': sig.get('price'), 'signal': sig}
        print('TEST wake HTTP status:', send_wake(body, lg))
