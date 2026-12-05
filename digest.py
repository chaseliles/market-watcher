"""Overnight research/fill digest. Off-RTH items accumulate here; one wake at 07:30 CT on trading days."""
import datetime as dt
from common import jload, jsave, now_ct, ts_ct, session, in_rth, in_fill_window, next_digest, send_wake

FILE = 'pending_digest.json'
KEEP = ('key', 'source', 'title', 'url', 'ticker', 'found', 'kind',
        'option_id', 'symbol', 'occ', 'qty_before', 'qty_after', 'reason')

def _empty():
    return {'items': [], 'last_sent_date': None, 'last_sent': None, 'leftover_sent_date': None}

def load():
    d = jload(FILE, None)
    if not isinstance(d, dict):
        return _empty()
    d.setdefault('items', []); d.setdefault('last_sent_date', None)
    d.setdefault('last_sent', None); d.setdefault('leftover_sent_date', None)
    return d

def slim(item):
    out = {k: item.get(k) for k in KEEP if item.get(k) is not None}
    out.setdefault('kind', item.get('source') and 'research' or 'research')
    out.setdefault('found', ts_ct())
    out.setdefault('key', out.get('title') or out.get('reason') or str(out))
    return out

def append(items, log=None):
    """Append new items (deduped by key). Returns how many were added."""
    items = [slim(i) for i in (items or [])]
    if not items:
        return 0
    d = load()
    seen = {i.get('key') for i in d['items']}
    n = 0
    for i in items:
        if i['key'] in seen:
            continue
        d['items'].append(i)
        seen.add(i['key'])
        n += 1
    if n:
        jsave(FILE, d)
        if log:
            log.info(f"{ts_ct()} DIGEST +{n} pending={len(d['items'])} ({', '.join(i.get('title') or i.get('reason') or '' for i in items[:3])})")
    return n

def format_reason(items):
    parts = []
    for i in items:
        kind = i.get('kind') or i.get('source') or 'item'
        title = i.get('title') or i.get('reason') or i.get('key')
        url = i.get('url') or ''
        parts.append(f"[{kind}] {title} {url}".strip())
    return f"{len(items)} pending item(s): " + ' || '.join(parts)

def next_fire(t=None):
    d = load()
    return next_digest(t, d.get('last_sent_date'), pending=bool(d.get('items')))

def flush_if_due(log=None, dry=False):
    """Send at most one overnight_digest wake if due. Returns HTTP/dry status or None.
    Due when: (a) it's a trading day at or after 07:30 CT and today's digest has not been sent yet and
    items exist, or (b) RTH has opened and leftover items arrived after the 07:30 send.
    Empty digest: send nothing."""
    t = now_ct()
    d = load()
    items = d['items']
    if not items:
        return None
    sess = session(t.date())
    after_730 = t >= dt.datetime.combine(t.date(), dt.time(7, 30))
    sent_today = d.get('last_sent_date') == t.date().isoformat()
    leftover_today = d.get('leftover_sent_date') == t.date().isoformat()
    # Scheduled window: 07:30 up to the open (not after the close).
    preopen = bool(sess) and after_730 and t < sess[0] and not sent_today
    # Missed 07:30 but still in RTH: send once now.
    late = in_rth(t) and not sent_today
    # Items that arrived after the 07:30 send, flush once at the open.
    leftover = in_rth(t) and sent_today and not leftover_today
    if not (preopen or late or leftover):
        return None
    reason = format_reason(items)[:3500]
    tickers = sorted({i.get('ticker') or i.get('symbol') or '' for i in items if i.get('ticker') or i.get('symbol')})
    st = send_wake({'type': 'overnight_digest', 'symbol': ','.join(tickers) or None, 'option_id': None,
                    'reason': reason}, log, dry=dry)
    d['items'] = []
    d['last_sent'] = ts_ct()
    d['last_sent_date'] = t.date().isoformat()
    if in_rth(t) or leftover:
        d['leftover_sent_date'] = t.date().isoformat()
    jsave(FILE, d)
    if log:
        log.info(f"{ts_ct()} DIGEST flushed {len(items)} item(s) status={st}")
    return st
