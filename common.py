"""Shared helpers: CT clock (no tzdata needed), NYSE calendar, signed webhook wake, rotating log, JSON io."""
import os, json, time, hmac, hashlib, datetime as dt, logging, logging.handlers, threading
import requests

BASE = os.path.dirname(os.path.abspath(__file__))
WEBHOOK = os.environ.get('WATCHER_WEBHOOK_URL', '')  # where signed wakes are POSTed; empty = dry-run only
UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36'
_lock = threading.Lock()

def p(name):
    return os.path.join(BASE, name)

# ---------- time (US Central, DST rule hard-coded so Windows needs no tzdata) ----------
def _nth_sunday(y, m, n):
    d = dt.date(y, m, 1)
    d += dt.timedelta(days=(6 - d.weekday()) % 7)
    return d + dt.timedelta(weeks=n - 1)

# Tests may set _now_hook to a datetime or a callable returning one (never used in production).
_now_hook = None

def now_ct():
    if _now_hook is not None:
        v = _now_hook() if callable(_now_hook) else _now_hook
        return v
    u = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    y = u.year
    start = dt.datetime.combine(_nth_sunday(y, 3, 2), dt.time(8))   # 2am CST = 08:00 UTC
    end = dt.datetime.combine(_nth_sunday(y, 11, 1), dt.time(7))    # 2am CDT = 07:00 UTC
    off = -5 if start <= u < end else -6
    return u + dt.timedelta(hours=off)

def ts_ct(t=None):
    return (t or now_ct()).strftime('%Y-%m-%d %H:%M:%S CT')

# ---------- NYSE calendar ----------
HOLIDAYS = {
    '2026-01-01', '2026-01-19', '2026-02-16', '2026-04-03', '2026-05-25', '2026-06-19', '2026-07-03',
    '2026-09-07', '2026-11-26', '2026-12-25',
    '2027-01-01', '2027-01-18', '2027-02-15', '2027-03-26', '2027-05-31', '2027-06-18', '2027-07-05',
    '2027-09-06', '2027-11-25', '2027-12-24',
}
HALF_DAYS = {'2026-11-27', '2026-12-24', '2027-11-26'}  # close 12:00 CT

def session(d=None):
    """Return (open_dt, close_dt) in naive CT for date d, or None if market closed that day."""
    d = d or now_ct().date()
    if d.weekday() >= 5 or d.isoformat() in HOLIDAYS:
        return None
    o = dt.datetime.combine(d, dt.time(8, 30))
    c = dt.datetime.combine(d, dt.time(12, 0) if d.isoformat() in HALF_DAYS else dt.time(15, 0))
    return o, c

def in_rth(t=None):
    t = t or now_ct()
    s = session(t.date())
    return bool(s and s[0] <= t < s[1])

def in_fill_window(t=None, after_min=15):
    """RTH plus after_min minutes after the close (12:15 CT on half days). Used for fill / unknown-position wakes."""
    t = t or now_ct()
    s = session(t.date())
    return bool(s and s[0] <= t < s[1] + dt.timedelta(minutes=after_min))

def next_digest(t=None, last_sent_date=None, pending=False):
    """Next 07:30 CT on an NYSE trading day.
    If today's 07:30 has passed and there is nothing pending (or it already went out), skip to the next trading day.
    If items are waiting and today's send has not happened, today 07:30 is returned as overdue."""
    t = t or now_ct()
    for i in range(0, 16):
        day = t.date() + dt.timedelta(days=i)
        if not session(day):
            continue
        fire = dt.datetime.combine(day, dt.time(7, 30))
        if last_sent_date == day.isoformat():
            continue
        if i == 0 and t >= fire:
            # Today's 07:30 has passed. It is only still "due" if items are waiting
            # and we are still in the pre-open or RTH window (a late send is allowed).
            # After the close, roll to the next trading day.
            if not pending:
                continue
            if t >= (session(day)[1] if session(day) else fire):
                continue
            return fire
        return fire
    return t + dt.timedelta(days=3)

def next_open(t=None):
    t = t or now_ct()
    d = t.date()
    for i in range(0, 15):
        s = session(d + dt.timedelta(days=i))
        if s and (i > 0 or t < s[0]):
            return s[0]
    return t + dt.timedelta(hours=12)

# ---------- logging ----------
def get_logger(name, fname):
    lg = logging.getLogger(name)
    if not lg.handlers:
        h = logging.handlers.RotatingFileHandler(p(fname), maxBytes=2_000_000, backupCount=5, encoding='utf-8')
        h.setFormatter(logging.Formatter('%(message)s'))
        lg.addHandler(h)
        lg.setLevel(logging.INFO)
    return lg

def jload(name, default):
    path = p(name)
    if not os.path.exists(path) and name.endswith('.json'):
        ex = p(name[:-5] + '.example.json')   # fall back to the shipped example config
        if os.path.exists(ex):
            path = ex
    try:
        with open(path, encoding='utf-8') as f:
            return json.load(f)
    except Exception:
        return default

def jsave(name, obj):
    tmp = p(name) + '.tmp'
    with _lock:
        with open(tmp, 'w', encoding='utf-8') as f:
            json.dump(obj, f, indent=1, default=str)
        os.replace(tmp, p(name))

# ---------- wake ----------
def _secret():
    env = os.environ.get('WATCHER_WEBHOOK_SECRET')
    if env:
        return env.encode()
    with open(p('sender.key'), 'rb') as f:   # git-ignored; never served by the dashboard
        return f.read().strip()

def send_wake(body, log=None, dry=False, hist_file='wakes.json'):
    """POST a signed wake to the agent. Returns HTTP status (or 'dry'/'error:...'). Never logs the secret."""
    body.setdefault('ts', ts_ct())
    for k in ('type', 'symbol', 'option_id', 'reason', 'free_feed_bid', 'free_feed_ask', 'underlying'):
        body.setdefault(k, None)
    raw = json.dumps(body, separators=(',', ':'))
    if dry or not WEBHOOK:
        if log: log.info(f'{ts_ct()} WAKE(dry) {raw}')
        return 'dry'
    t = str(int(time.time()))
    sig = hmac.new(_secret(), f'{t}.{raw}'.encode(), hashlib.sha256).hexdigest()
    try:
        r = requests.post(WEBHOOK, data=raw.encode(), timeout=20,
                          headers={'Content-Type': 'application/json', 'X-Watcher-Signature': f't={t},v1={sig}'})
        st = r.status_code
    except Exception as e:
        st = f'error:{type(e).__name__}'
    if log: log.info(f'{ts_ct()} WAKE status={st} {raw}')
    hist = jload(hist_file, [])
    hist.append({'ts': body['ts'], 'status': st, 'body': body})
    jsave(hist_file, hist[-200:])
    return st
