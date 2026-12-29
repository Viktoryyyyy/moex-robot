"""Evaluate only registered candidates. Write no individual trades to public output."""
import sys
from pathlib import Path
import json
import numpy as np
import pandas as pd
from inputs import write, sha
from execution import Market, run, clearing
from frozen import replay, parity, DATA, ENGINE
from zones import ci, cell, LABEL, Profile

MODELS = ('H1','H2','H2R','H3','B1','B2','EMA','skip')
SETTINGS = ('0.5','0.25','1.0','ATR')
FOLDS = ['2025','26H1','26Q3']
BASE = {'H1':'B1','H2':'B2','H2R':'B2','H3':'EMA'}


def fold(x):
    for end,label in [('2024-01-01','dev'),('2025-01-01','valid'),('2026-01-01','2025'),
                      ('2026-07-01','26H1'),('2026-10-01','26Q3')]:
        if x < end:
            return label
    return 'final'


def metrics(t):
    result = dict(n=len(t),evidence='n>=30' if len(t)>=30 else 'insufficient')
    if not len(t):
        return result
    r = t.net.to_numpy()
    pos,neg = r[r>0],-r[r<0]
    curve = np.r_[0,r.cumsum()]
    avg,lo,hi = ci(r,t.date.str[:7])
    win,wlo,whi = ci(r>0,t.date.str[:7],True)
    result.update(gross=t.gross.sum(),net=r.sum(),stress=t.stress.sum(),mean=avg,lo=lo,hi=hi,
                  pf=pos.sum()/neg.sum() if len(neg) else np.nan,dd=(np.maximum.accumulate(curve)-curve).max(),
                  win=win,win_lo=wlo,win_hi=whi,payoff=pos.mean()/neg.mean() if len(neg)*len(pos) else np.nan,
                  median_minutes=t.minutes.median(),mae=t.mae.mean(),mfe=t.mfe.mean(),
                  without_trade=r.sum()-r.max(),legacy_r=t.legacy.sum(),missing=t.missing.sum(),
                  funding_r=(t.swap/t.risk).sum(),low_liquidity=(~t.liquid).sum(),charges=t.charges.sum())
    for k in ['zone','fold','side_name']:
        totals = t.groupby(k).net.sum()
        result['best_'+k] = totals.idxmax()
        result['without_'+k] = r.sum()-totals.max()
    return result


def evaluate(table):
    decisions = []
    def row(name,period,setting='0.5'):
        return table.loc[(setting,name,period)]
    for name,base in BASE.items():
        t,b = row(name,'OOS'),row(base,'OOS')
        f = row(name,'final')
        enough = min(t.n,b.n,row('skip','OOS').n if name=='H3' else 30)>=30
        checks = dict(sample=bool(enough), windows=all(row(name,x).net>0 for x in FOLDS),
                      final=bool(f.n>=5 and f.net>0 and (name!='H3' or f.net>row('EMA','final').net)),
                      stress=bool(t.stress>0), robust=all(t[k]>0 for k in ('without_trade','without_zone','without_fold')),
                      interval=bool(t.lo>0), widths=bool(sum(row(name,'OOS',w).net>0 for w in SETTINGS[1:])>=2),
                      dd=bool(t.dd<=1.25*max(1,b.dd)), beats=bool(t.net>b.net))
        verdict = 'INSUFFICIENT_EVIDENCE' if not enough else ('PASS_TO_RESEARCH_PAPER' if all(checks.values()) else 'REJECT')
        decisions.append(dict(rule=name,base=base,verdict=verdict,**checks))
    return pd.DataFrame(decisions)


def volume_audit(root,out,market):
    h = pd.concat([pd.read_csv(f) for f in sorted(root.glob('rfud*.csv.gz'))],ignore_index=True)
    b = pd.concat([pd.read_csv(f,low_memory=False) for f in sorted(root.glob('fo*.csv.gz'))],ignore_index=True)
    idx = clearing(h.tradedate).searchsorted(market.ts)
    if idx.max()>=len(h):
        raise ValueError('unmatched clearing')
    x = b.groupby(idx).agg(fo=('vol','sum'),trades=('trades','sum'))
    x['rfud'] = h.volume
    x['same'] = x.fo.eq(h.volume)
    x['same_trades'] = x.trades.eq(h.numtrades)
    write(x.groupby(h.tradedate.str[:4]).agg(fo=('fo','sum'),rfud=('rfud','sum'),dates=('fo','size'),
                                            matched=('same','sum'),trades_matched=('same_trades','sum')).reset_index(),out/'clearing_check.csv')


def summarize(t,signals,m,out):
    periods = ['dev','valid',*FOLDS,'OOS','strict','final','all']
    grid, groups, owner, concentration = [],[],[],[]
    calendar = pd.Series([fold(x) for x in m.dates[60:]])
    controls = pd.read_csv(out/'controls.csv')
    for setting in SETTINGS:
        for name in MODELS:
            sample = t[(t.name==name)&(t.setting==setting)]
            sig = signals[(signals.name==name)&(signals.setting==setting)]
            for period in periods:
                selected = list(calendar.unique()) if period=='all' else FOLDS if period in ('OOS','strict') else [period]
                part = sample[sample.fold.isin(selected)]
                if period=='strict':
                    part = part[part.fold==part.closed.map(fold)]
                n = calendar.isin(selected).sum()
                count = len(sig[sig.fold.isin(selected)]) if name not in ('EMA','skip','H3') else np.nan
                grid.append(dict(setting=setting,name=name,period=period,signals=count,dates=n,per100=100*len(part)/n,
                                 **metrics(part)))
                if period=='all' and name=='EMA' and setting!='ATR':
                    c = controls[controls.width==float(setting)]
                    for band in c.itertuples():
                        for inside in (True,False):
                            subset = part[part.zone.eq(band.center)==inside]
                            owner.append(dict(width=setting,center=band.center,kind=band.kind,inside=inside,**metrics(subset)))
                if setting!='0.5' or period not in ('all','OOS','final'):
                    continue
                for col in ['side_name','regime','location','early','liquid','trigger_class']:
                    for group,subset in part.groupby(col):
                        groups.append(dict(name=name,period=period,by=col,group=group,**metrics(subset)))
                for (loc,side,reg),subset in part.groupby(['location','side_name','regime']):
                    groups.append(dict(name=name,period=period,by='joint',group=f'{loc}/{side}/{reg}',**metrics(subset)))
                for val,subset in part.groupby('zone'):
                    concentration.append(dict(name=name,period=period,center=val,n=len(subset),net=subset.net.sum()))
    grid = pd.DataFrame(grid)
    write(grid,out/'performance.csv')
    write(pd.DataFrame(owner),out/'ema_bands.csv')
    write(pd.DataFrame(groups),out/'groups.csv')
    write(pd.DataFrame(concentration),out/'concentration.csv')
    decisions = evaluate(grid.set_index(['setting','name','period']))
    write(decisions,out/'decisions.csv')
    print(decisions.to_string(index=False))
    print(grid[(grid.setting=='0.5') & grid.period.isin(['OOS','final','all'])][
        ['name','period','signals','n','gross','net','mean','lo','hi','stress','dd','without_trade','without_zone','legacy_r']].round(3).to_string(index=False))


def main(root,out,work=None):
    b = pd.read_csv(root/'verified.csv.gz',parse_dates=['ts'])
    m = Market(b,pd.read_csv(root/'clearing.csv'),root)
    volume_audit(root,out,m)
    spot = pd.read_csv(out/'spot_early.csv')
    early = set(cell(spot.loc[spot.width.eq(.5)&spot.zone.isin(['balance','reaction']),'center'].to_numpy(),.5))
    ema,orders,opened = replay(b,m.d)
    audit = dict(orders=len(orders),closed=len(ema),engine=ENGINE,data=DATA,exact_execution=None)
    if work:
        audit = parity(b,ema,orders,work,root)
    audit['marked_end_excluded'] = opened
    trades,signals = [],[]
    for setting in SETTINGS:
        a,s = run(m,setting,ema,early)
        trades.extend(a)
        signals.extend(s)
    t = pd.DataFrame(trades).sort_values(['setting','name','ei']).reset_index(drop=True)
    sig = pd.DataFrame(signals)
    for df in [t,sig]:
        df['fold'] = df.date.map(fold)
    for _,part in t.groupby(['setting','name']):
        if (part.ei <= part.xi.shift()).any() or (part['asof']>=part.date).any() or (part.entry_at<part.signal_time).any():
            raise ValueError('overlap or time violation')
    if t.missing.sum():
        print('Warning: missing clearing rates, adverse estimates applied')
    write(t,root/'trades.csv')
    write(sig,root/'signals.csv')
    write(pd.DataFrame(orders),root/'ema_orders.csv')
    for key in ['trades','signals','ema_orders']:
        audit[key+'_sha256'] = sha((root/(key+'.csv')).read_bytes())
    audit['protocol_sha256'] = sha((Path(__file__).parent/'PROTOCOL.md').read_bytes().replace(b'\r\n',b'\n'))
    (out/'replay.json').write_text(json.dumps(audit,indent=2)+'\n',encoding='utf8',newline='\n')
    summarize(t,sig,m,out)


if __name__ == '__main__':
    main(*map(Path,sys.argv[1:]))
