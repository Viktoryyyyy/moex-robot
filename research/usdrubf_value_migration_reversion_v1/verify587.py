"""Causal verification with real, physically truncated bar and clearing arrays."""
from pathlib import Path
import sys
import numpy as np
import pandas as pd
from centers587 import load, build, write, pin, MAIN
from paths587 import Market, collect, OOS


def compare_rows(a,b,keys):
    a = a[keys].reset_index(drop=True)
    b = b[keys].reset_index(drop=True)
    pd.testing.assert_frame_equal(a,b,check_dtype=False,atol=1e-10,rtol=1e-10)


def prefix(source,ref,private,out):
    b,d,h,_,frozen = load(source,ref)
    inputs,_ = pin(ref)
    xs = build(b,d)
    m = Market(b,d,h)
    ev,book = collect(m,xs)
    et = frozen.replay(b,d)[0]
    checks = []
    for cut in ('2024-01-01','2025-01-01','2026-01-01','2026-07-01','2026-10-01','2026-12-28'):
        bars = b[b.date<cut].copy()
        daily,_ = inputs.aggregate(bars)
        hist = h[h.tradedate<cut].copy()
        pm = Market(bars,daily,hist)
        values = build(bars,daily)
        n = len(daily)
        for key,x in values.items():
            pd.testing.assert_frame_equal(x,xs[key].iloc[:n],check_dtype=False,atol=1e-10,rtol=1e-10)
        e,t = collect(pm,values)
        settled = e.scope!='partial'
        compare_rows(e[settled],ev[ev.j+ev.horizon<n],
                     ['date','model','horizon','outcome','sessions','bars','no_return','pre_return','slots'])
        # Time exits are admitted only after the original planned endpoint.
        known = t[t.scope!='partial']
        main = book['mode'].eq('main')
        # From the full replay independently derive every row that should be
        # resolved by this cutoff. All four delayed exits must also be known.
        last_exit = book.loc[~main].groupby(['model','j']).xi.transform('max')
        eligible = main & (book.j+5<n) & (book.ei.isna() | (book.xi<len(bars)))
        held = book.loc[~main]
        eligible.loc[~main] = (m.day[held.ei.astype(int)]+9<n) & (last_exit<len(bars))
        wanted = book[eligible & book.scope.ne('partial')]
        compare_rows(known,wanted,['date','model','mode','status','confirm','entry_day','exit_day',
                                   'reason','price','exit','net','stress','mae','mfe'])
        before = frozen.replay(bars,daily)[0]
        fields = ('ei','xi','entry','stop','side','exit')
        if [tuple(q[k] for k in fields) for q in before]!=[tuple(q[k] for k in fields) for q in et if q['xi']<len(bars)]:
            raise ValueError('EMA prefix')
        checks.append(dict(cut_exclusive=cut,bars=len(bars),dates=n,variants=len(values),
                           events=sum(x.event.sum() for x in values.values()),horizons=settled.sum(),
                           scenarios=len(known),ema=len(before),identical=True))
    write(pd.DataFrame(checks),out/'prefix.csv')


if __name__=='__main__':
    prefix(*map(Path,sys.argv[1:]))
