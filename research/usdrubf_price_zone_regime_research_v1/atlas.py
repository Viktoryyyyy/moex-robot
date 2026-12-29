"""Stage 1. Diagnostics only. Keep bars, daily map matrices and ledgers private."""
from pathlib import Path
import sys
import json
import numpy as np
import pandas as pd
from inputs import write, bundle
from zones import Profile, FIXED, LABEL, BALANCE, REACTION, TRANSIT, center, cell, normalized

FLATS = [('01-22','03-03'), ('03-24','04-02'), ('04-14','05-06'), ('11-09','12-28')]


def controls(t):
    home = t.loc[t.center.eq(82.5)].iloc[0]
    distance = (t.center-82.5).abs()
    peers = t.loc[(distance > home.width) & (t.resolved >= 5)].copy()
    peers['score'] = (np.log((peers.resolved+1)/(home.resolved+1)).abs()
                      + np.log(peers.atr_fraction/home.atr_fraction).abs())
    return pd.concat([t.loc[distance <= home.width].assign(kind=np.where(
        distance[distance <= home.width].eq(0),'owner','neighbor')),
        peers.nsmallest(3,'score').assign(kind='matched')])


def location(p, matrix):
    i = cell(p.d.close.to_numpy(), p.w)-p.offset
    return matrix[np.arange(p.nd), i]


def rolling(p, root, windows):
    records, latest, manual = [], [], []
    maps = {}
    for n in windows:
        mat = p.rolling(n)
        maps[n] = mat
        known = location(p, mat)
        active = mat[n:] >= 2
        common = active[1:] & active[:-1]
        stable = ((mat[n+1:] == mat[n:-1]) & common).sum()/max(1, common.sum())
        bal = mat == BALANCE
        reactivated = bal[1:] & ~bal[:-1] & np.maximum.accumulate(bal, axis=0)[:-1]
        centers = np.divide(bal @ center(p.ks,p.w), bal.sum(axis=1),
                            out=np.full(len(bal),np.nan), where=bal.any(axis=1))
        shifts = np.abs(np.diff(centers))
        records.append(dict(width=p.w, window=n, observed=p.nd-n+1, stable=stable,
                            reactivations=reactivated.sum(), avg_shift=np.nanmean(shifts),
                            mean_balance=bal[n:].sum(axis=1).mean(), transit_cells=(mat==TRANSIT).sum(),
                            **{name:(known[n:]==i).sum() for i,name in enumerate(LABEL)}))
        t, _ = p.table(p.nd-n)
        latest.append(t.assign(window=n, asof=p.dates[-1]))
        if p.w == .5:
            for a,z in FLATS:
                mask = (p.dates >= '2026-'+a) & (p.dates <= '2026-'+z)
                manual.append(dict(start='2026-'+a, end='2026-'+z, window=n,
                                   observed=mask.sum(), first=p.dates[mask][0], last=p.dates[mask][-1],
                                   flat_er=(p.d.er.shift().to_numpy()[mask]<.3).mean(),
                                   **{name:(known[mask]==i).mean() for i,name in enumerate(LABEL)}))
    np.savez_compressed(root / f'maps-{p.w:.2f}.npz', dates=p.dates.astype('U10'), ks=p.ks,
                        **{str(n):rows for n,rows in maps.items()})
    return records, latest, manual, maps


def overlap(f, s, out):
    fields = ['ts','close']
    common = f[fields].merge(s[fields], on='ts', validate='one_to_one', suffixes=('_f','_s'))
    common['diff'] = common.close_f-common.close_s
    stats, pairs = [], []
    sides = [b[b.ts.isin(common.ts)] for b in [f,s]]
    for label, part in [('all',common), *common.groupby(common.ts.dt.year)]:
        stats.append(dict(period=label, bars=len(part), days=part.ts.dt.normalize().nunique(),
                          first=str(part.ts.min()), last=str(part.ts.max()), median=part['diff'].median(),
                          abs_median=part['diff'].abs().median(), abs_p90=part['diff'].abs().quantile(.9),
                          same_cell=(cell(part.close_f,.5)==cell(part.close_s,.5)).mean()))
    for w in FIXED:
        a,b = [Profile(x,w).table()[0] for x in sides]
        cols = ['center','zone','resolved','bounce','cross','held','time_share']
        t = a[cols].merge(b[cols],on='center',suffixes=('_fo','_fx'))
        usable = ['balance','reaction','transit']
        t['informative'] = t.zone_fo.isin(usable) & t.zone_fx.isin(usable)
        t['match'] = t.zone_fo.eq(t.zone_fx)
        pairs.append(t.assign(width=w))
    write(pd.DataFrame(stats),out/'basis.csv')
    write(pd.concat(pairs),out/'overlap.csv')


def main(root, old, out):
    out.mkdir(exist_ok=True, parents=True)
    f,s,h = bundle(root, old, out)
    overlap(f,s,out)
    history, early, directions, annual, checks, stability, snapshots, flats = [],[],[],[],[],[],[],[]
    pd.DataFrame({'date':h.index, 'swap':h.swaprate.to_numpy()}).to_csv(root/'clearing.csv',index=False)
    f.to_csv(root/'verified.csv.gz', index=False)
    for w in FIXED:
        print('map',w,flush=True)
        p = Profile(f,w)
        t,by = p.table(directional=True)
        history.append(t)
        directions.append(by.assign(market='fo'))
        checks.append(controls(t))
        e = Profile(s[s.date<'2022-04-26'],w)
        t,by = e.table(directional=True)
        early.append(t)
        directions.append(by.assign(market='early'))
        for y in sorted(set(d[:4] for d in p.dates)):
            idx = np.flatnonzero([date.startswith(y) for date in p.dates])
            t, _ = p.table(idx[0],idx[-1]+1)
            annual.append(t.assign(year=y))
        stats, last, manual, maps = rolling(p,root,[20,60,120])
        stability.extend(stats)
        snapshots.extend(last)
        flats.extend(manual)
        if w == .5:
            transitions = []
            for n, mat in maps.items():
                states = location(p,mat)[n:]
                for u in range(len(LABEL)):
                    count = np.bincount(states[1:][states[:-1]==u],minlength=len(LABEL))
                    for v,num in enumerate(count):
                        transitions.append(dict(window=n,source=LABEL[u],target=LABEL[v],count=num,
                                                rate=num/max(1,count.sum())))
            write(pd.DataFrame(transitions),out/'transitions.csv')
            write(p.events.assign(asof=p.dates[p.events.day], lower=center(p.events.k,w)-w/2,
                                  upper=center(p.events.k,w)+w/2),root/'episodes.csv')
            write(pd.DataFrame(dict(date=p.dates,**{f'w{n}':LABEL[mat[1:,-p.offset]]
                                                     for n,mat in maps.items()})),out/'evolution825.csv')
            # Daily compact state for entire main grid. No price series.
            with (out/'rolling.txt').open('w',encoding='utf8',newline='\n') as stream:
                stream.write('asof n lower_center=%.2f step=.50 012345=%s\n' %
                             (center(p.offset,.5),','.join(LABEL)))
                for n, mat in maps.items():
                    for j in range(n,p.nd+1):
                        stream.write(f'{p.dates[j-1]} {n} '+''.join(map(str,mat[j]))+'\n')
    for name,parts in [('profile',history),('spot_early',early),('directions',directions),
                       ('annual',annual),('controls',checks),('latest',snapshots)]:
        write(pd.concat(parts),out/(name+'.csv'))
    write(pd.DataFrame(stability),out/'stability.csv')
    write(pd.DataFrame(flats),out/'manual.csv')
    adaptive = normalized(p.d.atr.shift().to_numpy())
    records = []
    for w in np.unique(adaptive[60:]):
        if w not in FIXED:
            other = Profile(f,w)
            rolling(other,root,[60])
        snap = np.load(root / f'maps-{w:.2f}.npz')
        mat, ks = snap['60'],snap['ks']
        sel = np.flatnonzero((adaptive == w) & (np.arange(p.nd)>=60))
        labels = mat[sel,cell(p.d.close.to_numpy()[sel],w)-ks[0]]
        records.append(dict(width=w, days=len(sel), **{name:(labels==i).sum() for i,name in enumerate(LABEL)}))
    write(pd.DataFrame(records),out/'adaptive.csv')


if __name__ == '__main__':
    main(*map(Path,sys.argv[1:]))
