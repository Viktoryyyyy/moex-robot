"""Additional diagnostics only. Never used to rank or alter registered rules."""
from pathlib import Path
import sys
import numpy as np
import pandas as pd
from inputs import write
from zones import Profile, cell, center, LABEL, BALANCE, TRANSIT, ci
from execution import Market, run
from frozen import replay
from study585 import fold, FOLDS, metrics


def end_state(p):
    # Also disclose the horizon close, even for intraday-censored episodes.
    final = cell(p.d.close.to_numpy(),p.w)
    rows = []
    for (k,side),v in p.events.groupby(['k','side']):
        for h in [0,1,3,5]:
            valid = v.day+h < p.nd
            days = v.day.to_numpy()[valid]
            distance = side*(final[days+h]-k)
            result = dict(center=center(k,p.w),side=side,h=h,n=len(days),incomplete=(~valid).sum())
            for name,ok in [('origin',distance<0),('inside',distance==0),('beyond',distance>0)]:
                mean,lo,hi = ci(ok,[d[:7] for d in p.dates[days]],True)
                result.update({name:mean,name+'_lo':lo,name+'_hi':hi})
            rows.append(result)
    return pd.DataFrame(rows)


def main(root,out):
    b = pd.read_csv(root/'verified.csv.gz',parse_dates=['ts'])
    m = Market(b,pd.read_csv(root/'clearing.csv'),root)
    ema,orders,_ = replay(b,m.d)
    entries = {t['signal'] for t in ema}
    order_log = []
    for q in orders:
        j = q['signal']+1
        tag = m.tag(j,q['trigger'],.5)
        order_log.append(dict(period=fold(m.dates[j-1]),side=q['side'],zone=tag,
                              closed=int(q['signal'] in entries),orders=1))
    write(pd.DataFrame(order_log).groupby(['period','side','zone'],as_index=False).sum(),out/'orders.csv')
    table = pd.read_csv(root/'trades.csv')
    old = table[table.setting.eq('0.5')].groupby(['name','fold','early']).net.agg(['size','sum','mean'])
    write(old.reset_index(),out/'early_split.csv')
    checks,summary = [],[]
    p = Profile(b,.5)
    write(end_state(p),out/'horizons.csv')
    original = p.rolling(60)
    for cut in ['2024-01-01','2025-01-01','2026-01-01','2026-07-01','2026-10-01','2026-12-28']:
        j = p.d.index.searchsorted(cut)
        first = m.first[j]
        prefix = b.iloc[:first]
        q = Profile(prefix,.5)
        match = np.array_equal(q.rolling(60),original[:j+1,q.ks-p.offset])
        trades,_,_ = replay(prefix,q.d)
        keys = ('signal','ei','xi','entry','exit','side','stop')
        want = [tuple(t[k] for k in keys) for t in ema if t['xi']<first]
        got = [tuple(t[k] for k in keys) for t in trades]
        if not match or want!=got:
            raise ValueError('prefix mismatch')
        checks.append(dict(cutoff_exclusive=cut, prior_bars=first, prior_dates=j,
                           closed=len(trades),ema_identical=want==got,map_identical=match))
    write(pd.DataFrame(checks),out/'prefix.csv')
    for mode in ['vwap','typical','price_only']:
        q = b.copy()
        if mode=='typical':
            q['vwap'] = (q.high+q.low+q.close)/3
        if mode=='price_only':
            q['valid'] = False
        variant = Profile(q,.5)
        mat = variant.rolling(60)
        m.maps[.5] = variant.offset,mat
        trades,_ = run(m,'0.5',ema,set())
        frame = pd.DataFrame(trades)
        frame['fold'] = frame.date.map(fold)
        in_scope = (original>0) | (mat>0)
        same = (original[in_scope]==mat[in_scope]).mean()
        for name in ('H1','H2','H2R','H3'):
            for period,folds in [('OOS',FOLDS),('final',['final'])]:
                t = frame[(frame.name==name)&frame.date.map(fold).isin(folds)]
                summary.append(dict(mode=mode,period=period,name=name,agreement=same,
                                    last825=LABEL[mat[-1,-p.offset]],**metrics(t)))
    write(pd.DataFrame(summary),out/'volume_sensitivity.csv')
    funnel = []
    for w in [.25,.5,1.]:
        arr = np.load(root/f'maps-{w:.2f}.npz')['60'][60:-1]
        adj = ((arr[:,:-1]==BALANCE)&(arr[:,1:]==TRANSIT))|((arr[:,:-1]==TRANSIT)&(arr[:,1:]==BALANCE))
        funnel.append(dict(width=w,days=len(arr),transit_days=(arr==TRANSIT).any(axis=1).sum(),
                           adjacent_days=adj.any(axis=1).sum()))
    write(pd.DataFrame(funnel),out/'transit.csv')


if __name__=='__main__':
    main(*map(Path,sys.argv[1:]))
