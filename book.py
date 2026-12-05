"""Self-rebuild of alert lines from local S05-LIVE files + optional live_positions.json.
The watcher host never holds broker credentials; live qty comes from a published snapshot
(the trading agent writes it after a broker pull) or a token-free HTTP pull of book.json.
"""
import os, re, json, glob, requests
from common import p, BASE, ts_ct, jload, jsave, UA

ACCOUNT = os.environ.get('WATCHER_ACCOUNT_LABEL', 'demo')

def default_sim():
    env = os.environ.get('WATCHER_SIM')
    cands = [env, os.path.join(BASE, 'sim'), os.path.join(BASE, 'sim-example')]
    for d in cands:
        if d and os.path.isdir(d) and glob.glob(os.path.join(d, 'S05-LIVE-*.md')):
            return d
    return os.path.join(BASE, 'sim')

def default_live():
    env = os.environ.get('WATCHER_LIVE')
    for f in [env, p('live_positions.json'), os.path.join(default_sim(), 'live_positions.json')]:
        if f and os.path.isfile(f):
            return f
    return p('live_positions.json')

def _num(pat, s, default=None):
    m = re.search(pat, s, re.I | re.S)
    return float(m.group(1)) if m else default

def parse_md(path, include_closed=False):
    s = open(path, encoding='utf-8').read()
    head = s.splitlines()[0] if s else ''
    closed = bool(re.search(r'\bCLOSED\b', head))
    opened = bool(re.search(r'\bOPEN\b', head))
    if not opened and not closed:
        return None
    if closed and not include_closed:
        return None
    m = re.search(r'LIVE\s+([A-Z.]+)\s+(\d{4}-\d{2}-\d{2})\s+([\d.]+)([CP])', head)
    if not m:
        m = re.search(r'S05-LIVE-([A-Z.]+)-(\d{4}-\d{2}-\d{2})-([\d.]+)([CP])', os.path.basename(path))
    if not m:
        return None
    sym, exp, strike, cp = m.group(1), m.group(2), float(m.group(3)), m.group(4)
    occ = f"{sym}{exp[2:4]}{exp[5:7]}{exp[8:10]}{cp}{int(round(strike * 1000)):08d}"
    oid = re.search(r'option_id:?\s*([0-9a-f-]{36})', s)
    qty = _num(r'qty\s+(\d+)', s, 0 if closed else 1)
    cost = _num(r'avg cost\s+([\d.]+)', s) or _num(r'cost\s+([\d.]+)', s)
    stop = _num(r'Hard stop:[^\n]*?bid\s*<=\s*([\d.]+)', s, None if cost is None else round(cost / 2, 2))
    trig = _num(r'Scale-out trigger:[^\n]*?bid\s*>=\s*([\d.]+)', s, None if cost is None else round(cost * 1.5, 3))
    armed = bool(re.search(r'trail_armed:\s*yes', s, re.I))
    peak = _num(r'peak_bid:\s*([\d.]+)', s)
    vertical = bool(re.search(r'trail_vertical:\s*yes', s, re.I))
    tp = _num(r'GTC STC limit\s+([\d.]+)', s) or _num(r'GTC TP[^\n]*?limit\s+([\d.]+)', s)
    tstop = re.search(r'Time stop[^:]*:\s*(\d{4}-\d{2}-\d{2})', s)
    return {
        'file': os.path.basename(path), 'symbol': sym, 'occ': occ, 'expiry': exp, 'strike': strike,
        'type': 'call' if cp == 'C' else 'put', 'option_id': oid.group(1) if oid else None,
        'qty': int(qty or 0), 'cost': cost, 'stop': stop, 'trail_trigger': trig, 'take_profit': tp,
        'time_stop': tstop.group(1) if tstop else None,
        'trail': {'armed': armed, 'peak_bid': peak, 'vertical': vertical},
        'action_at_trigger': 'sell half, trail rest' if (qty or 0) >= 2 else 'arm 25% trail (qty 1)',
        'closed': closed, 'has_rules': True, 'kind': 'option',
    }

def _attach_bands(x, bands):
    sb, tg = x.get('stop'), x.get('trail_trigger')
    if sb is None or tg is None:
        x['bands'] = {}
        return x
    x['bands'] = {
        'near_stop_bid': round(sb * (1 + bands.get('near_stop_pct', 0.10)), 4),
        'stop_bid': sb,
        'near_trigger_bid': round(tg * bands.get('near_trigger_frac', 0.90), 4),
        'trigger_bid': tg,
        'trail_breach': f"bid <= {1-bands.get('trail_pct',0.25):.2f} x peak ({1-bands.get('trail_pct_vertical',0.15):.2f} x if vertical)",
        'underlying_move_pct': bands.get('underlying_move_pct', 4.0),
        'volume_spike_x': bands.get('volume_spike_x', 3.0),
    }
    return x

def pid(o):
    if o.get('option_id'):
        return 'OPT:' + o['option_id']
    if o.get('occ'):
        return 'OCC:' + o['occ']
    if o.get('symbol'):
        return 'EQ:' + o['symbol']
    return None

def _live_occ(o):
    if o.get('occ'):
        return o['occ']
    sym, exp, strike, typ = o.get('symbol'), o.get('expiry'), o.get('strike'), (o.get('type') or '')
    if not (sym and exp and strike is not None and typ):
        return None
    cp = 'C' if typ.lower().startswith('c') else 'P'
    return f"{sym}{exp[2:4]}{exp[5:7]}{exp[8:10]}{cp}{int(round(float(strike) * 1000)):08d}"

def stub_from_live(o, kind):
    occ = _live_occ(o) if kind == 'option' else None
    qty = int(o.get('qty') or 0)
    return {
        'file': None, 'symbol': o.get('symbol'), 'occ': occ, 'expiry': o.get('expiry'),
        'strike': o.get('strike'), 'type': o.get('type'), 'option_id': o.get('option_id'),
        'qty': qty, 'cost': o.get('avg_cost') or o.get('cost'), 'stop': None, 'trail_trigger': None,
        'take_profit': None, 'time_stop': None, 'trail': {'armed': False, 'peak_bid': None, 'vertical': False},
        'action_at_trigger': None, 'closed': False, 'has_rules': False, 'unknown': True, 'kind': kind,
        'bands': {},
    }

def load_live(path):
    try:
        d = json.load(open(path, encoding='utf-8'))
    except Exception:
        return None
    if not isinstance(d, dict):
        return None
    if d.get('options') is None and d.get('equities') is None and d.get('positions') is None:
        return None
    return d

def rebuild(sim=None, live_path=None, bands=None, pulled=None):
    """Rebuild alerts from S05-LIVE md files, overlay live qty when a snapshot is present.
    Returns (alerts_doc, unknown_list, source_tag)."""
    from sync_alerts import BANDS
    bands = dict(bands or BANDS)
    sim = sim or default_sim()
    live_path = live_path or default_live()
    files = sorted(glob.glob(os.path.join(sim, 'S05-LIVE-*.md')))
    rules_open = [x for x in (parse_md(f) for f in files) if x]
    rules_all = [x for x in (parse_md(f, include_closed=True) for f in files) if x]
    by_id = {r['option_id']: r for r in rules_all if r.get('option_id')}
    by_occ = {r['occ']: r for r in rules_all if r.get('occ')}

    live = pulled.get('live') if pulled and pulled.get('live') else load_live(live_path)
    unknown, positions, source = [], [], 's05'
    if live and (live.get('options') is not None or live.get('equities') is not None):
        source = 's05+live'
        for o in live.get('options') or []:
            occ = _live_occ(o)
            r = by_id.get(o.get('option_id')) or (by_occ.get(occ) if occ else None)
            qty = int(o.get('qty') or 0)
            if qty <= 0:
                continue
            if r:
                x = dict(r); x['closed'] = False; x['has_rules'] = True; x['unknown'] = False
                x['qty'] = qty
                if o.get('avg_cost') is not None:
                    x['cost'] = o['avg_cost']
                x['action_at_trigger'] = 'sell half, trail rest' if qty >= 2 else 'arm 25% trail (qty 1)'
                positions.append(x)
            else:
                st = stub_from_live({**o, 'occ': occ}, 'option')
                positions.append(st)
                unknown.append({'key': pid(st), 'kind': 'unknown_position', 'option_id': st.get('option_id'),
                                'symbol': st.get('symbol'), 'occ': st.get('occ'), 'qty_after': qty,
                                'title': f"unknown option position {st.get('occ') or st.get('option_id')} qty {qty} — no S05-LIVE alert lines"})
        for e in live.get('equities') or []:
            qty = int(float(e.get('qty') or 0))
            if qty == 0:
                continue
            # fractional leftover from a funding sell can be tiny; still flag if it's a new bare equity
            st = stub_from_live(e, 'equity')
            st['qty'] = qty
            positions.append(st)
            unknown.append({'key': pid(st), 'kind': 'unknown_position', 'symbol': st.get('symbol'),
                            'qty_after': qty, 'title': f"unknown equity position {st.get('symbol')} qty {qty} — no S05-LIVE alert lines"})
    elif pulled and pulled.get('positions') is not None:
        source = 'book_url'
        positions = pulled['positions']
        unknown = pulled.get('unknown') or [x for x in positions if not x.get('has_rules', True)]
    else:
        positions = rules_open

    for x in positions:
        _attach_bands(x, bands)
    doc = {'generated': ts_ct(), 'account': (live or {}).get('account') or ACCOUNT, 'bands': bands,
           'positions': positions, 'source': source,
           'live_asof': (live or {}).get('asof') or (pulled or {}).get('published'),
           'rules_dir': sim, 'rules_files': [os.path.basename(f) for f in files]}
    return doc, unknown, source

def write_alerts(doc, out=None):
    out = out or p('alerts.json')
    tmp = out + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(doc, f, indent=1, default=str)
    os.replace(tmp, out)
    book = {'published': doc['generated'], 'account': doc['account'], 'source': doc.get('source'),
            'live_asof': doc.get('live_asof'), 'positions': doc['positions'], 'bands': doc['bands'],
            'rules_files': doc.get('rules_files')}
    jsave('book.json', book)
    return out

def index_positions(positions):
    out = {}
    for x in positions or []:
        k = pid(x)
        if not k:
            continue
        out[k] = {'qty': int(x.get('qty') or 0), 'symbol': x.get('symbol'), 'occ': x.get('occ'),
                  'option_id': x.get('option_id'), 'kind': x.get('kind') or 'option',
                  'has_rules': bool(x.get('has_rules', True)), 'cost': x.get('cost')}
    return out

def diff_book(prev, curr):
    """Return (fills, new_unknowns). prev/curr are index_positions dicts."""
    fills, unknowns = [], []
    prev, curr = prev or {}, curr or {}
    for k, p in prev.items():
        c = curr.get(k)
        after = 0 if not c else int(c['qty'])
        before = int(p['qty'])
        if after < before:
            occ = (c or p).get('occ') or (c or p).get('symbol')
            fills.append({'key': f"fill:{k}:{before}->{after}", 'kind': 'fill',
                          'option_id': (c or p).get('option_id'), 'symbol': (c or p).get('symbol'),
                          'occ': (c or p).get('occ'), 'qty_before': before, 'qty_after': after,
                          'title': f"FILL {occ}: qty {before} -> {after}" + (' (position gone)' if after == 0 else ' (partial)')})
    for k, c in curr.items():
        if not c.get('has_rules'):
            unknowns.append({'key': k, 'kind': 'unknown_position', 'option_id': c.get('option_id'),
                             'symbol': c.get('symbol'), 'occ': c.get('occ'), 'qty_after': c['qty'],
                             'title': f"unknown {c.get('kind', 'position')} {c.get('occ') or c.get('symbol')} qty {c['qty']} — no S05-LIVE alert lines"})
    return fills, unknowns

def pull_url(url, log=None):
    """GET book.json or live_positions.json from a token-free HTTP URL. Returns parsed dict or None."""
    if not url:
        return None
    try:
        r = requests.get(url, timeout=10, headers={'User-Agent': UA})
        r.raise_for_status()
        data = r.json()
        jsave('book_pulled.json', data)
        return data
    except Exception as e:
        if log:
            from common import now_ct, ts_ct
            log.info(f'{ts_ct()} BOOK pull failed: {type(e).__name__}: {e}')
        return None
