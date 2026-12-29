"""Physical rebuilds at date cuts and intraday information boundaries."""
from copy import copy
import numpy as np
import pandas as pd

from control593 import cards,save
from event593 import assemble,pre,contact,reaction,FEATURES

CUTS = ['2023-01-01','2024-01-01','2025-01-01','2026-01-01','2026-07-01',
        '2026-10-01','2026-11-17','2026-12-28']


def equal(a,b,keys):
    pd.testing.assert_frame_equal(a[keys].reset_index(drop=True),b[keys].reset_index(drop=True),
                                  check_dtype=False,rtol=1e-10,atol=1e-10)


def sliced(m,t):
    short = copy(m)
    short.b = m.b.iloc[:t+1].copy(deep=False)
    for name in ['ts','bt','day','o','h','l','c','vol','stamp','clock']:
        setattr(short,name,getattr(m,name)[:t+1])
    return short


def intraday(m,z):
    from execution591 import tick
    keys = []
    for r in z[z.side.abs()==1].itertuples():
        i,s = r.B,r.side
        for cut,t in [('A',r.A),('B',i),('C',r.C)]:
            if t<0:
                continue
            a = sliced(m,t)
            if cut=='A':
                # Only the scheduled contact timestamp can be appended. No B price or flow.
                a.ts = np.append(a.ts,m.ts[i])
                a.day = np.append(a.day,m.day[i])
                values = pre(a,i,s,r.w)
            elif cut=='B':
                values = contact(a,i,s,r.w,r.edge,r.b)
            else:
                values = reaction(a,i,t,s,r.w,r.target,tick(r.edge+s*.2*r.w,s))
                if r.filled and (r.entry!=t+1 or m.bt[r.entry]<m.ts[t]):
                    raise ValueError('entry clock')
            for field in FEATURES[cut]+[cut+'_live',cut+'_lagged']:
                np.testing.assert_allclose(values[field],getattr(r,field),atol=1e-10,equal_nan=True)
            keys.append(cut)
    return [dict(cut=x,records=keys.count(x),identical=True) for x in FEATURES]


def prefixes(m,h,inputs,paths,z,models,out):
    from bridge591 import market
    save(intraday(m,z),out/'intraday.csv')
    result = []
    for cutoff in CUTS:
        b = m.b[m.b.date<cutoff].copy()
        d,_ = inputs.aggregate(b)
        short = market(b,d,h[h.tradedate<cutoff].copy(),paths)
        local = cards(short)
        n = len(b)
        for name,v in local.items():
            for key in ['active','wait','states']:
                np.testing.assert_array_equal(v[key],models[name][key][:len(v[key])])
        x = assemble(short,local,paths)
        before = z[(z.B>=0)&(z.B<n)]
        key = ['j','model','A','B','side','edge','w','wa','vol','shape']
        equal(x[x.approach],before,key+FEATURES['A']+FEATURES['B'])
        confirmed = before[(before.C>=0)&(before.C<n)]
        equal(x[x.signal],confirmed,key+['C']+FEATURES['C'])
        complete = before[(before.horizon>=0)&(before.horizon<n)]
        equal(x[x.horizon>=0],complete,key+['outcome','when','mid_only','hold','half_before','half_after'])
        done = before[before.filled&(before.exit<n)]
        equal(x[x.filled],done,key+['entry','exit','execution','net','funding_r','no_funding'])
        result.append(dict(before=cutoff,dates=len(d),bars=n,approaches=len(before),signals=len(confirmed),
                           outcomes=len(complete),filled=len(done),identical=True))
    save(result,out/'prefix.csv')


def supplement(m,z,out):
    x = z[(z.model=='V2')&z.approach].copy()
    x['period'] = np.where(x.fold=='final','final',np.where(x.year<'2025','early','late'))
    rows = []
    for (p,s),a in x.groupby(['period','side']):
        t = a[a.filled]
        rows.append(dict(period=p,side=s,approaches=len(a),resolved=a.y.count(),far=a.y.sum(),
                         escape=a.y.eq(0).sum(),filled=len(t),known=t.net.count(),net=t.net.sum(),
                         no_funding=t.no_funding.sum(),per_opportunity=a.no_funding.mean(),
                         price=t.price_r.sum(),**{k:t.loc[t.execution==k,'no_funding'].sum()
                                                for k in ['target','stop','time']}))
    save(rows,out/'side.csv')
    # Exploratory accounting. Keep side weights and entire episodes together.
    from uncertainty593 import Boot,bounds
    boot = Boot(m,z[z.model=='V2'])
    a,b = x[x.period=='early'],x[x.period=='late']
    def components(g):
        inputs = []
        for key,sel in [('upper',g),('no_funding',g[g.side==1]),('no_funding',g[g.side==-1])]:
            point,v,n = boot.draws(sel.assign(upper=sel.side.eq(1)),key)
            inputs.append(np.r_[point,v])
        p,t,l = inputs
        return p,t,l
    p0,t0,l0 = components(a)
    p1,t1,l1 = components(b)
    common = min(k.block.nunique() for g in [a,b] for _,k in g.groupby('side'))
    effects = {'mix':(p1-p0)*(t0-l0),'within_upper':p1*(t1-t0),'within_lower':(1-p1)*(l1-l0)}
    np.testing.assert_allclose(sum(v[0] for v in effects.values()),b.no_funding.mean()-a.no_funding.mean())
    save([dict(effect=key,estimate=v[0],**bounds(v[1:],common)) for key,v in effects.items()],
         out/'side_mix.csv')
    rows = []
    for label,g in [('pool',x[x.period!='final']),('early',a),('late',b)]:
        for key in ['v15','rejection','bounce','remaining']:
            group = g[g.useC].dropna(subset=[key])
            left,right = group[group.y==1],group[group.y==0]
            rows.append(dict(period=label,feature=key,far=len(left),escape=len(right),
                             **boot.contrast(left,right,key)))
    save(rows,out/'confirmed.csv')
    rows = []
    for y,g in x.groupby('year'):
        indices = g.B.to_numpy()-1
        ms = m.b.stamp.to_numpy()[indices]
        lag = (ms-m.ts[indices])/np.timedelta64(1,'s')
        adjacent = (m.ts[indices]==m.bt[indices+1])&(m.day[indices]==m.day[indices+1])
        available = (lag>=0)&(lag<=300)&adjacent
        if available.sum()!=g.B_lagged.sum():
            raise ValueError('field availability mismatch')
        rows.append(dict(year=y,n=len(g),adjacent=adjacent.sum(),invalid=((lag<0)|np.isnan(lag)).sum(),
                         late=(lag>300).sum(),median_seconds=np.nanmedian(lag),
                         eligible=available.sum(),delta=g.B_delta.count(),volume=g.B_volume.count(),
                         oi=g.B_oi.count(),current=g.B_live.sum()))
    save(rows,out/'availability.csv')
    nov = x[x.maps_nov17==True]
    if len(nov):
        r = nov.iloc[0]
        bars = np.flatnonzero(m.dates[m.day]=='2026-11-17')
        from paths591 import first_hit
        half = first_hit(m,r.side,r.edge+r.side*.5*r.w,bars[0],int(r.decision)+1)
        stamp = lambda i: str(m.ts[int(i)]) if i>=0 else ''
        save([dict(contains_8250=r.level,approach=stamp(r.B),signal=stamp(r.C),side=r.side,
                   outcome=r.outcome,first_barrier=stamp(r.when),execution=r.execution,
                   half=stamp(half),breakout=stamp(r.decision))],out/'illustration.csv')
