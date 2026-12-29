"""Calendar denominators, funding sensitivity and matched episode contrasts."""
import numpy as np
import pandas as pd
from control593 import OOS,save
from uncertainty593 import Boot,bounds,one_to_one,pair_distance

EARLY = ('dev','valid')
FUNDS = ['known','off']


def periods(m):
    years = np.array([s[:4] for s in m.dates])
    yield from ((y,years==y) for y in sorted(set(years)))
    yield 'JanSep26',(years=='2026')&(m.fold!='final')
    yield 'final',m.fold=='final'
    yield 'early',np.isin(m.fold,EARLY)
    yield 'late',np.isin(m.fold,OOS)


def annual(m,models,z,out):
    rows = []
    for name,g in z.groupby('model'):
        for label,days in periods(m):
            u = models[name]
            bars = days[m.day]
            masks = (u['active']&~u['wait'])[bars]
            r = g[days[g.j]]
            x = r[r.approach]
            t = x[(x.scope=='inside')&x.filled]
            known = t[t.net.notna()]
            wins,losses = known.net[known.net>0],known.net[known.net<0]
            dayvol = m.d.volume.to_numpy()[days]
            rows.append(dict(model=name,period=label,dates=days.sum(),bars=bars.sum(),
                starts=len(r),maps=sum(days[q['j']] for q in u['maps']),starts100=len(r)*100/days.sum(),
                active=masks.mean(),no_approach=(~r.approach).sum(),approaches=len(x),
                per100=len(x)*100/days.sum(),upper=(x.side==1).sum(),upper_share=(x.side==1).mean(),
                signals=x.signal.sum(),share=x.signal.mean(),excluded=(x.scope!='inside').sum(),
                **{k:(x.outcome==k).sum() for k in ['far','escape','none','both','gap','censored']},
                far_share=x.y.mean(),hold=x.hold.sum(),safe=x.hold.count(),dirty=x.dirty.sum(),
                wa=x.wa.median(),vol=x.vol.median(),med_daily_vol=np.median(dayvol),
                volume=x.B_volume.median(),v15=x.v15.median(),rejection=x.rejection.median(),
                **{k+'_n':x[k].count() for k in ['v15','B_volume','B_delta','B_oi']},
                current=x.B_live.sum(),lagged=x.B_lagged.sum(),trades=len(t),known=len(known),
                missing=t.net.isna().sum(),rates=t.missing.sum(),target=(t.execution=='target').sum(),
                stop=t.execution.isin(['both','stop']).sum(),time=(t.execution=='time').sum(),
                wins=len(wins),losses=len(losses),avg_win=wins.mean(),avg_loss=losses.mean(),
                gross=known.price_r.sum(),costs=known.costs_r.sum(),funding=known.funding_r.sum(),
                net=known.net.sum(),trade=known.net.mean(),net100=100*known.net.sum()/days.sum(),
                price_all=t.price_r.sum(),costs_all=t.costs_r.sum(),no_fund=t.no_funding.sum(),
                off100=100*t.no_funding.sum()/days.sum(),avg_win_off=t.loc[t.no_funding>0,'no_funding'].mean(),
                avg_loss_off=t.loc[t.no_funding<0,'no_funding'].mean()))
    save(rows,out/'annual.csv')


def funding(g,mode):
    x = g.copy()
    if mode=='off':
        x['funding_r'] = 0.
        x['net'] = x.no_funding
    elif mode=='missing_off':
        x['funding_r'] = x.funding_r.fillna(0.)
        x['net'] = x.net.fillna(x.no_funding)
    x['counted'] = x.filled & x.net.notna()
    # Contribution per opportunity. Unknown trades excluded from the numerator
    # and the counted execution rate. Never impute unknown funding in known net.
    x['contribution'] = x.net.where(x.counted,0.)
    return x


def parts(boot,g,days):
    t = g[g.counted]
    w = boot.mat(g)
    k = boot.mat(t)
    d = [np.r_[len(g),w.sum(axis=0)],np.r_[len(t),k.sum(axis=0)]]
    with np.errstate(invalid='ignore',divide='ignore'):
        a = [d[0]*100/days,d[1]/d[0]]
        for key in ['price_r','costs_r','funding_r']:
            v = t[key].to_numpy()
            a.append(np.r_[v.sum(),(v[:,None]*k).sum(axis=0)]/d[1])
    return np.asarray(a)


def total(p):
    return p[0]*p[1]*(p[2]+p[3]+p[4])


def chain(boot,earlier,later,ne,nl):
    x,y = parts(boot,earlier,ne),parts(boot,later,nl)
    change = total(y)-total(x)
    meta = min(earlier[earlier.counted].block.nunique(),later[later.counted].block.nunique())
    current = x.copy()
    rows = []
    for k,label in enumerate(['approaches100','counted_share','price','costs','funding']):
        before = total(current)
        current[k] = y[k]
        diff = total(current)-before
        rows.append(dict(factor=label,early=x[k,0],late=y[k,0],effect=diff[0],**bounds(diff[1:],meta)))
    np.testing.assert_allclose(sum(r['effect'] for r in rows),change[0],atol=1e-9)
    rows.append(dict(factor='total',early=total(x)[0],late=total(y)[0],
                     effect=change[0],**bounds(change[1:],meta)))
    return rows


def filters(m,x):
    days = m.fold!='final'
    yield 'all',x,days
    yield 'clean',x[~x.dirty],days
    yield 'weekday',x[x.weekend==False],days&~m.weekend
    yield 'old_clearing',x[(x.weekend==False)&(x.date<'2026-03-23')],days&~m.weekend&(m.dates<'2026-03-23')
    yield 'daytime',x[(x.weekend==False)&x.time.between(600,1110)],days&~m.weekend
    for year in range(2022,2027):
        yield 'omit'+str(year),x[x.year!=str(year)],days&~np.char.startswith(m.dates.astype(str),str(year))


def split(x):
    return x[x.fold.isin(EARLY)],x[x.fold.isin(OOS)]


def matching(boot,a,b):
    choices = [(sum(pair_distance(v,u)),v.j,u.j) for v in a.itertuples() for u in b.itertuples()
               if v.side==u.side and max(pair_distance(v,u))<=np.log(1.5)+1e-9]
    pairs = list(one_to_one(choices))
    i,j = [v[0] for v in pairs],[v[1] for v in pairs]
    left = a.set_index('j',drop=False).loc[i].reset_index(drop=True)
    right = b.set_index('j',drop=False).loc[j].reset_index(drop=True)
    for key in ['wa','vol','v15','rejection','signal','y','net','no_funding']:
        good = left[key].notna()&right[key].notna()
        x,y = left[good].copy(),right[good].copy()
        x['diff'] = y[key].astype(float)-x[key].astype(float)
        x1,x2 = x[key].astype(float),y[key].astype(float)
        d = boot.mean(x,'diff')
        _,draws,k = boot.draws(x,'diff',unit='j')
        eb = bounds(draws,k)
        yield dict(key=key,early_n=len(a),late_n=len(b),pairs=len(pairs),used=len(x),
                   lost_early=len(a)-len(x),lost_late=len(b)-len(x),upper=(x.side==1).sum(),
                   early=x1.mean(),late=x2.mean(),abs_gap=(x2-x1).abs().mean(),
                   ep_lo=eb['lo'],ep_hi=eb['hi'],**d)


def analyze(m,z,models,out):
    annual(m,models,z,out)
    composition,attribution,sensitivity,pairs = [],[],[],[]
    for model,g in z.groupby('model'):
        boot = Boot(m,g)
        x = g[g.approach & g.scope.eq('inside') & g.fold.ne('final')].copy()
        x['upper'] = x.side.eq(1).astype(float)
        x['avail'] = x.B_delta.notna().astype(float)
        a,b = split(x)
        pairs.extend(dict(model=model,**r) for r in matching(boot,a,b))
        for key in ['upper','wa','vol','v15','rejection','B_volume','avail','signal','y','hold',
                    'net','no_funding','bounce','remaining']:
            method = 'median' if key in ['wa','vol','v15','rejection','B_volume','bounce','remaining'] else 'mean'
            result = boot.contrast(b,a,key,method)
            composition.append(dict(model=model,key=key,stat=method,late_n=b[key].count(),
                                    early_n=a[key].count(),**result))
        for mode in FUNDS+['missing_off']:
            f = funding(x,mode)
            for label,u,days in list(filters(m,f))+[('omit_best',f,m.fold!='final')]:
                e,l = split(u)
                if label=='omit_best':
                    e = e.drop(e.contribution.idxmax())
                    l = l.drop(l.contribution.idxmax())
                ne,nl = [(days&np.isin(m.fold,folds)).sum() for folds in [EARLY,OOS]]
                if label=='all':
                    attribution.extend(dict(model=model,funding_mode=mode,**r) for r in chain(boot,e,l,ne,nl))
                d = boot.contrast(l,e,'contribution','sum',scales=(100/nl,100/ne))
                sensitivity.append(dict(model=model,mode=mode,case=label,early_days=ne,late_days=nl,
                                       early_approaches=len(e),late_approaches=len(l),early_n=e.counted.sum(),
                                       late_n=l.counted.sum(),**d))
    for label,records in [('composition',composition),('attribution',attribution),
                          ('sensitivity',sensitivity),('matched',pairs)]:
        save(records,out/(label+'.csv'))
