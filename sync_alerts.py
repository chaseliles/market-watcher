#!/usr/bin/env python3
"""Rebuild alerts.json (and book.json) from OPEN S05-LIVE-*.md files, optionally overlaying
live_positions.json (authoritative qty from a broker snapshot published by the trading agent).

Usage:
  python3 sync_alerts.py [--sim DIR] [--live PATH] [--out PATH]

The default --sim is ./sim (or ./sim-example). The running watcher calls this itself every minute.
"""
import os, sys, json
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import p
import book

BANDS = {  # edit here (or in alerts.json "bands") to tune alert sensitivity
    'near_stop_pct': 0.10,       # bid within 10% above the stop
    'near_trigger_frac': 0.90,   # bid >= 0.9 x trail trigger
    'trail_pct': 0.25,           # normal trail off peak
    'trail_pct_vertical': 0.15,  # tightened trail on a vertical move
    'underlying_move_pct': 4.0,  # |intraday move| of the stock
    'vertical_move_pct': 6.0,    # stock move that counts as vertical (tightens trail)
    'volume_spike_x': 3.0,       # day volume vs pro-rated 10-day average
    'cooldown_min': 10,
}

# Back-compat for anything that imported parse()
parse = lambda path: book.parse_md(path, include_closed=False)

def main():
    a = sys.argv
    sim = a[a.index('--sim') + 1] if '--sim' in a else None
    live = a[a.index('--live') + 1] if '--live' in a else None
    out = a[a.index('--out') + 1] if '--out' in a else p('alerts.json')
    old = {}
    try:
        old = json.load(open(out, encoding='utf-8'))
    except Exception:
        pass
    bands = old.get('bands', BANDS)
    for k, v in BANDS.items():
        bands.setdefault(k, v)
    doc, unknown, source = book.rebuild(sim=sim, live_path=live, bands=bands)
    book.write_alerts(doc, out)
    pos = doc['positions']
    print(f"alerts.json: {len(pos)} open, source={source}, unknown={len(unknown)}: " +
          ', '.join(f"{x.get('occ') or x.get('symbol')} qty {x.get('qty')} cost {x.get('cost')} rules={x.get('has_rules')}" for x in pos))

if __name__ == '__main__':
    main()
