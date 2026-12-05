#!/usr/bin/env python3
"""Research offload: polls primary sources every 12 min (06:00-22:00 CT, hourly otherwise) with no AI tokens.
During RTH, wakes the agent ONCE per poll cycle when a genuinely new item appears (seen-set in research_seen.json).
Outside RTH, new items go to pending_digest.json and no wake is sent; they flush in one overnight_digest at 07:30 CT on the next NYSE day.
Each source is a public, primary disclosure site; nothing here needs an API key.
Sources: House Clerk member search, Senate eFD PTRs, OGE President/VP 278 index, OpenInsider cluster buys,
Yahoo + Google News RSS for held tickers.
Usage: python research_poll.py --once [--dry]"""
import os, sys, re, time, json, html, datetime as dt, traceback
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import requests
from common import p, now_ct, ts_ct, jload, jsave, send_wake, get_logger, UA, in_rth
import digest

H = {'User-Agent': UA}
NEWS_KEYS = re.compile(r'\b(downgrad|upgrad|cuts? guidance|raises? guidance|probe|lawsuit|antitrust|DOJ|FTC|tariff|banned|recall|'
                       r'acquir|merger|takeover|buyout|plunge|soar|surge|tumble|crash|halt|investigat|bankrupt|resign|delist)', re.I)
NEWS_SPAM = re.compile(r'marketbeat|(stock|shares|stake|position)\s+(acquired|sold|bought|purchased|trimmed|raised|lowered|boosted|cut)\s+by|holdings? (in|of)|\bLLC\b|13F', re.I)
OI_MIN_VALUE = 10_000_000  # OpenInsider cluster buy wakes on its own only at >= $10M; smaller ones ride along on the next research wake
NEWS_WAKE_GAP_H = 4        # at most one news wake per ticker per 4 hours
NEWS_WAKES_PER_DAY = 2     # and at most 2 per ticker per day

def clerk():
    h = requests.post('https://disclosures-clerk.house.gov/FinancialDisclosure/ViewMemberSearchResult',
                      data={'LastName': '', 'FilingYear': str(now_ct().year), 'State': '', 'District': ''}, headers=H, timeout=60).text
    base = set(open(p('clerk_baseline.txt')).read().split()) if os.path.exists(p('clerk_baseline.txt')) else set()
    out = []
    for row in re.findall(r'<tr.*?</tr>', h, re.S):
        m = re.search(r'ptr-pdfs/(\d{4})/(\d+)\.pdf', row)
        if not m or m.group(2) in base: continue
        name = ' '.join(html.unescape(re.sub(r'<[^>]+>', ' ', row)).split())
        out.append({'key': m.group(2), 'title': f'House PTR {m.group(2)}: {name}',
                    'url': f'https://disclosures-clerk.house.gov/public_disc/ptr-pdfs/{m.group(1)}/{m.group(2)}.pdf', 'wake': True})
    if not re.search(r'ptr-pdfs/', h): raise RuntimeError('no PTR links on page')
    return out

def senate():
    last = None
    for attempt in range(2):
        s = requests.Session(); s.headers['User-Agent'] = UA
        r = s.get('https://efdsearch.senate.gov/search/home/', timeout=30)
        m = re.search(r'name="csrfmiddlewaretoken" value="([^"]+)"', r.text)
        if m:
            break
        last = f'no csrf (HTTP {r.status_code}, {len(r.text)} bytes)'
        time.sleep(1)
    else:
        raise RuntimeError(last or 'no csrf')
    tok = m.group(1)
    s.post('https://efdsearch.senate.gov/search/home/', data={'prohibition_agreement': '1', 'csrfmiddlewaretoken': tok},
           headers={'Referer': 'https://efdsearch.senate.gov/search/home/'}, timeout=30)
    s.get('https://efdsearch.senate.gov/search/', timeout=30)
    csrf = s.cookies.get('csrftoken')
    if not csrf:
        raise RuntimeError('no csrftoken cookie')
    since = (now_ct() - dt.timedelta(days=10)).strftime('%m/%d/%Y')
    d = {'start': '0', 'length': '100', 'report_types': '[11]', 'filer_types': '[]', 'submitted_start_date': f'{since} 00:00:00',
         'submitted_end_date': '', 'candidate_state': '', 'senator_state': '', 'office_id': '', 'first_name': '', 'last_name': '',
         'csrfmiddlewaretoken': csrf}
    j = s.post('https://efdsearch.senate.gov/search/report/data/', data=d,
               headers={'Referer': 'https://efdsearch.senate.gov/search/', 'X-CSRFToken': csrf}, timeout=30).json()
    out = []
    for row in j['data']:
        link = re.search(r'href="([^"]+)"', row[3]); link = 'https://efdsearch.senate.gov' + link.group(1) if link else ''
        out.append({'key': link or '|'.join(row[:5]), 'title': f"Senate PTR {row[4]}: {row[0]} {row[1]} - {re.sub('<[^>]+>', '', row[3])}",
                    'url': link, 'wake': True})
    return out

def oge():
    t = requests.get('https://extapps2.oge.gov/201/Presiden.nsf/President%20and%20Vice%20President%20Index?OpenView&Count=1000&ExpandView',
                     headers=H, timeout=45).text
    links = re.findall(r"href='([^']*PAS\+Index[^']*\.pdf)'", t)
    if not links: raise RuntimeError('no PAS links')
    return [{'key': l, 'title': 'OGE 278: ' + l.rsplit('/', 1)[-1], 'url': 'https://extapps2.oge.gov' + l.replace(' ', '%20'),
             'wake': True} for l in links]

def openinsider():
    last = None
    for u in ('http://openinsider.com/latest-cluster-buys', 'https://openinsider.com/latest-cluster-buys'):
        try:
            r = requests.get(u, headers=H, timeout=30)
            if r.status_code == 200 and 'tinytable' in r.text: break
            last = f'HTTP {r.status_code}'
        except Exception as e:
            last = type(e).__name__
    else:
        raise RuntimeError(last)
    tb = r.text.split('tinytable', 1)[1]
    out = []
    for tr in re.findall(r'<tr[^>]*>(.*?)</tr>', tb, re.S):
        c = [html.unescape(re.sub(r'<[^>]+>', '', x)).strip() for x in re.findall(r'<td[^>]*>(.*?)</td>', tr, re.S)]
        if len(c) < 12: continue
        # X, Filing, Trade, Ticker, Company, Industry, Ins, Type, Price, Qty, Owned, dOwn, Value
        filing, trade, tic, co, ins, val = c[1], c[2], c[3], c[4], c[6], c[12] if len(c) > 12 else ''
        # OpenInsider sometimes leaves tooltip JS in the ticker cell; keep the first 1-5 letter ticker.
        tm = re.search(r'([A-Z]{1,5})', tic); tic = tm.group(1) if tm else re.sub(r'[^A-Za-z0-9.-]', '', tic)[:8]
        co = re.sub(r'\s+', ' ', co).strip()[:80]
        v = float(re.sub(r'[^\d.]', '', val) or 0)
        n = int(re.sub(r'\D', '', ins) or 0)
        out.append({'key': f'{tic}|{trade}|{filing[:10]}', 'title': f'Insider cluster buy {tic} ({co}): {n} insiders, {val}, filed {filing}',
                    'url': f'http://openinsider.com/{tic}', 'wake': v >= OI_MIN_VALUE})
    return out

def news(tickers):
    out = []
    for tk in tickers:
        for u in (f'https://feeds.finance.yahoo.com/rss/2.0/headline?s={tk}&region=US&lang=en-US',
                  f'https://news.google.com/rss/search?q={tk}+stock+when:1d&hl=en-US&gl=US&ceid=US:en'):
            x = requests.get(u, headers=H, timeout=30).text
            for it in re.findall(r'<item>(.*?)</item>', x, re.S)[:25]:
                tt = html.unescape(re.sub(r'<!\[CDATA\[|\]\]>', '', (re.search(r'<title>(.*?)</title>', it, re.S) or [None, ''])[1])).strip()
                ln = (re.search(r'<link>(.*?)</link>', it, re.S) or [None, ''])[1].strip()
                if not tt: continue
                key = re.sub(r'\W+', ' ', tt.lower()).strip()[:90]
                out.append({'key': f'{tk}|{key}', 'title': f'{tk}: {tt}', 'url': ln, 'ticker': tk,
                            'wake': bool(NEWS_KEYS.search(tt)) and not NEWS_SPAM.search(tt) and (tk.lower() in tt.lower() or 'apple' in tt.lower() and tk == 'AAPL')})
    return out

SOURCES = ['clerk', 'senate', 'oge', 'openinsider', 'news']

def poll(log, dry=False):
    seen = jload('research_seen.json', {})
    res = jload('research.json', {'items': [], 'sources': {}})
    cfg = jload('alerts.json', {'positions': []})
    tickers = sorted({x['symbol'] for x in cfg.get('positions', [])})
    fresh_wake, fresh_all = [], []
    for src in SOURCES:
        try:
            items = news(tickers) if src == 'news' else globals()[src]()
            prime = src not in seen
            ss = set(seen.get(src, []))
            new = [i for i in items if i['key'] not in ss]
            for i in new:
                i.update(source=src, found=ts_ct(), primed=prime)
                fresh_all.append(i)
                if i['wake'] and not prime: fresh_wake.append(i)
            seen[src] = list(ss | {i['key'] for i in items})[-5000:]
            res['sources'][src] = {'ok': True, 'last_ok': ts_ct(), 'count': len(items), 'new': len(new), 'primed': prime}
            log.info(f'{ts_ct()} RESEARCH {src} ok items {len(items)} new {len(new)}{" (primed, no wake)" if prime else ""}')
        except Exception as e:
            st = res['sources'].get(src, {})
            st.update(ok=False, last_err=f'{type(e).__name__}: {str(e)[:150]}', last_fail=ts_ct())
            res['sources'][src] = st
            log.info(f'{ts_ct()} RESEARCH {src} FAIL {type(e).__name__}: {str(e)[:150]}')
    # news rate limit: one wake per ticker per NEWS_WAKE_GAP_H
    gaps = res.setdefault('news_last_wake', {}); keep = []
    for i in fresh_wake:
        if i['source'] == 'news':
            day = now_ct().strftime('%Y-%m-%d'); cnt = res.setdefault('news_wakes_day', {})
            if cnt.get('day') != day: cnt.clear(); cnt['day'] = day
            if time.time() - gaps.get(i['ticker'], 0) < NEWS_WAKE_GAP_H * 3600 or cnt.get(i['ticker'], 0) >= NEWS_WAKES_PER_DAY:
                i['wake'] = False; continue
            gaps[i['ticker']] = time.time(); cnt[i['ticker']] = cnt.get(i['ticker'], 0) + 1
        keep.append(i)
    # Digest-eligible: wake-worthy items, plus any new (non-primed) filing or cluster.
    # Headlines only if they would have woken (strong keywords, not spam).
    ride = [i for i in fresh_all if i['source'] == 'openinsider' and not i['wake'] and not i.get('primed')]
    filing_extra = [i for i in fresh_all if i['source'] in ('clerk', 'senate', 'oge', 'openinsider')
                    and not i.get('primed') and i not in keep and i not in ride]
    pending = keep + ride + filing_extra
    if pending and not in_rth():
        for i in pending:
            i.setdefault('kind', 'research')
        n = digest.append(pending, log)
        log.info(f'{ts_ct()} RESEARCH off-hours: {n} item(s) queued for overnight digest, no wake')
    elif keep:
        reason = ' || '.join(f"[{i['source']}] {i['title']} {i['url']}" for i in keep)
        if ride: reason += ' || also new smaller insider clusters: ' + '; '.join(i['title'].replace('Insider cluster buy ', '') for i in ride)
        reason = reason[:3500]
        st = send_wake({'type': 'research', 'symbol': ','.join(sorted({i.get('ticker', '') for i in keep if i.get('ticker')})) or None,
                        'option_id': None, 'reason': f'{len(keep)} new item(s): {reason}'}, log, dry=dry)
        for i in keep: i['woke'] = st
    res['items'] = (sorted(fresh_all, key=lambda i: not i['wake']) + res.get('items', []))[:200]
    res['last_run'] = ts_ct()
    jsave('research_seen.json', seen); jsave('research.json', res)
    return fresh_all, keep

def run_forever(log):
    while True:
        try:
            poll(log)
        except Exception:
            log.info(f'{ts_ct()} RESEARCH ERROR {traceback.format_exc()[-600:]}')
        h = now_ct().hour
        time.sleep(12 * 60 if 6 <= h < 22 else 60 * 60)

if __name__ == '__main__':
    lg = get_logger('watcher', 'alerts.log')
    f, k = poll(lg, dry='--dry' in sys.argv)
    print(json.dumps(jload('research.json', {}).get('sources'), indent=1))
    print('new items', len(f), 'would wake on', len(k))
    for i in f[:30]: print(' ', i['source'], 'WAKE' if i['wake'] else '    ', 'primed' if i.get('primed') else '', i['title'][:140])
