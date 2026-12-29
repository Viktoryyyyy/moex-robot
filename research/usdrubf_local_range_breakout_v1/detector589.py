"""Rolling, non-overlapping local ranges. No execution or P&L here."""
from pathlib import Path
import sys

import numpy as np
import pandas as pd

from sources589 import CASES, FOLDS, read, save, market

MODELS = {'N10':10,'N5':5,'N20':20,'channel':10}
EPS = 1e-9


def tick(x,direction):
    return direction*np.ceil(direction*x*100-EPS)/100


def visits(closes,edge,mid,s):
    armed = True
    found = []
    for i,p in enumerate(closes):
        if armed and s*(p-edge)>=-EPS:
            found.append(i)
            armed = False
        elif s*(p-mid)<=EPS:
            armed = True
    return found


def bounds(hours,n,atr,channel=False):
    if not np.isfinite(atr) or atr<=0 or len(hours)<n:
        return 'warm',{}
    if min(map(len,hours))<6 or sum(map(len,hours))<8*n:
        return 'coverage',{}
    x = np.concatenate(hours)
    l,u = np.quantile(x,[.1,.9])
    l,u = tick(l,-1),tick(u,1)
    w,c = u-l,(l+u)/2
    if w<.10-EPS:
        return 'narrow',{}
    b = tick(.1*w,1)
    cut = sum(map(len,hours[:n//2]))
    def middle(v):
        a,z = np.quantile(v,[.1,.9])
        return (tick(a,-1)+tick(z,1))/2
    drift = abs(middle(x[:cut])-middle(x[cut:]))/w
    down,up = visits(x,l+b,c,-1),visits(x,u-b,c,1)
    q = dict(L=l,U=u,C=c,W=w,band=b,atr=atr,wa=w/atr,costs=w/.05,
             drift=drift,lower=len(down),upper=len(up),hours=len(x),
             low_tests=down,high_tests=up)
    if drift>.35+EPS:
        return 'drift',q
    if not channel and min(len(down),len(up))<2:
        return 'tests',q
    return 'ok',q


def contiguous(m,i):
    return i>0 and m.day[i]==m.day[i-1] and m.ts[i-1]==m.bt[i]


def outside(q,p):
    return int(p>q['U']+EPS)-int(p<q['L']-EPS)


def breaking(m,q,i,first):
    side = outside(q,m.c[i])
    return side if (i>first and side and contiguous(m,i) and outside(q,m.c[i-1])==side) else 0


def stop_level(q,s):
    return tick((q['U'] if s>0 else q['L'])+s*.2*q['W'],s)


def observe(m,q,end):
    """Scan to the first breakout or expiration. Retests cannot replace H1."""
    first = m.first[q['j']]
    l,u,c = q['L']+q['band'],q['U']-q['band'],q['C']
    ready = {-1:True,1:True}
    excursion = {-1:False,1:False}
    log = []
    a = conf = br = -1
    side = direction = 0
    reason = 'absent'
    fake = False
    for i in range(first,end+1):
        p = m.c[i]
        core = l+EPS<m.c[i-1]<u-EPS
        touched = [s for s,hit in [(-1,m.l[i]<=l+EPS),(1,m.h[i]>=u-EPS)] if hit]
        for s in (-1,1):
            extreme = m.h[i] if s>0 else m.l[i]
            if core and s in touched and ready[s]:
                log.append((i,'touch',s))
                ready[s] = False
            if s*(p-c)<=EPS:
                ready[s] = True
            if outside(q,extreme)==s:
                excursion[s] = True
            if excursion[s] and outside(q,p)==0:
                log.append((i,'false',s))
                excursion[s] = False
        if core and touched and a<0:
            a = i
            if len(touched)==2:
                reason = 'both'
            else:
                side = touched[0]
                reason = 'waiting'
        direction = breaking(m,q,i,first)
        if direction:
            br = i
            log.append((i,'break',direction))
            if reason=='waiting':
                reason = 'breakout'
            break
        if reason!='waiting':
            continue
        near,far = (m.l[i],m.h[i]) if side==1 else (m.h[i],m.l[i])
        edge = u if side>0 else l
        fake |= outside(q,far)==side
        if i>a and not contiguous(m,i):
            reason = 'disjoint'
        elif side*(far-stop_level(q,side))>=-EPS:
            reason = 'stop_before'
        elif side*(near-c)<=EPS:
            reason = 'mid_before'
        elif i>a and side*(p-edge)<-EPS:
            conf,reason = i,'confirmed'
        elif i-a>=12:
            reason = 'timeout'
    if reason=='waiting':
        reason = 'end'
    q.update(last=i,approach=a,edge=side,h1=conf,failed=reason,fake=fake,
             h2=br,direction=direction)
    return log


def hours_by_day(b,d):
    hour = b.ts.dt.ceil('h')
    g = b.groupby(hour).agg(close=('close','last'),n=('time','size'),date=('date','first'))
    kept = g[g.n>=9]
    bydate = {k:(v.close.to_numpy(),v.index.strftime('%Y-%m-%d %H:%M').tolist())
              for k,v in kept.groupby('date')}
    return [bydate.get(k,(np.array([]),[])) for k in d.index]


def detect(m,model,hours):
    n = MODELS[model]
    ranges,events,days = [],[],[]
    free = 0
    for j in range(m.n):
        day = dict(model=model,j=j,date=m.dates[j],fold=m.fold[j],active=0,bars=m.d.bars.iat[j],
                   L=np.nan,U=np.nan,rid=-1)
        if j<free:
            q = ranges[-1]
            if j<=q['end']:
                day.update(state='live',active=min(m.last[j],q['last'])-m.first[j]+1,
                           L=q['L'],U=q['U'],rid=q['j'])
            else:
                day.update(state='reset')
        else:
            window = hours[max(0,j-n):j]
            state,q = bounds([x[0] for x in window],n,m.atr[j],model=='channel')
            day.update(state=state)
            if state=='ok':
                labels = sum((x[1] for x in window),[])
                for key in ('low_tests','high_tests'):
                    q[key] = '|'.join(labels[i] for i in q[key])
                q.update(model=model,j=j,age=n,date=m.dates[j],asof=m.dates[j]+' 00:00',
                         fold=m.fold[j],block=m.block[j],formed=m.dates[j-n])
                log = observe(m,q,m.last[min(j+n-1,m.n-1)])
                q['end'] = m.day[q['last']]
                q['end_at'] = str(m.ts[q['last']])
                q['pending'] = q['h2']<0 and j+n>m.n
                for i,kind,s in log:
                    events.append(dict(model=model,j=j,bar=i,date=m.dates[m.day[i]],side=s,
                                       kind=kind,fold=m.fold[m.day[i]]))
                free = q['end']+1+n
                ranges.append(q)
                day.update(active=min(m.last[j],q['last'])-m.first[j]+1,L=q['L'],U=q['U'],rid=j)
        days.append(day)
    return ranges,events,days


def run_detector(m):
    hours = hours_by_day(m.b,m.d)
    groups = [detect(m,k,hours) for k in MODELS]
    return tuple(pd.DataFrame(sum(x,[])) for x in zip(*groups))


def summarize(m,r,e,d,private,out):
    for name,x in zip(('ranges','visits','days'),(r,e,d)):
        save(x,private/(name+'.csv'))
    funnel = []
    for model in MODELS:
        for fold in FOLDS:
            g = r[(r.model==model)&(r.fold==fold)]
            y = d[(d.model==model)&(d.fold==fold)]
            counts = {k:int(y.state.eq(k).sum()) for k in
                      ('warm','coverage','narrow','drift','tests','reset','live')}
            failed = {k:int(g.failed.eq(k).sum()) for k in
                      ('absent','both','disjoint','stop_before','mid_before','timeout','end','breakout')}
            touches = e[(e.model==model)&e.j.isin(g.j)&(e.kind=='touch')]
            funnel.append(dict(model=model,period=fold,dates=len(y),**counts,ranges=len(g),
                               active_dates=y.active.gt(0).sum(),width=g.W.median(),width_atr=g.wa.median(),
                               width_costs=g.costs.median(),approach=g.approach.ge(0).sum(),
                               visits=len(touches),**failed,h1=g.h1.ge(0).sum(),h2=g.h2.ge(0).sum(),
                               either=((g.h1>=0)|(g.h2>=0)).sum(),unexpired=g.pending.sum()))
    save(funnel,out/'funnel.csv')
    x = d[d.model=='N10'].copy()
    x['label'] = 'outside'
    for a,z in CASES:
        x.loc[x.date.between('2026-'+a,'2026-'+z),'label'] = a
    x['level'] = (x.L<=82.5)&(x.U>=82.5)
    cases = []
    for label,y in [*x.groupby('label'),('outside26',x[(x.label=='outside')&(x.date>='2026')]),
                    ('inside26',x[x.label!='outside']),('contains82.50',x[x.level])]:
        t = e[(e.model=='N10')&e.date.isin(y.date)]
        active = y[y.active>0]
        first = active.iloc[0] if len(active) else None
        stats = {k:int(y.state.eq(k).sum()) for k in ('reset','coverage','tests','drift','warm','narrow')}
        tests = {kind+suffix:((t.kind==kind)&(t.side==s)).sum()
                 for kind in ('touch','false','break') for s,suffix in [(-1,'_lo'),(1,'_hi')]}
        cases.append(dict(case=label,dates=len(y),starts=y.state.eq('ok').sum(),
                          distinct=active.rid.nunique(),covered=len(active),share=len(active)/max(len(y),1),
                          bar_share=y.active.sum()/max(1,y.bars.sum()),contains825=y.level.sum(),
                          first=first.date if first is not None else '',
                          known_from=m.dates[first.rid] if first is not None else '',
                          delay=first.j-y.j.iloc[0] if first is not None else None,**stats,**tests))
    save(cases,out/'cases.csv')
    return x


if __name__=='__main__':
    args = list(map(Path,sys.argv[1:]))
    b,d,h,_,paths,_ = read(*args,detector_only=True)
    m = market(b,d,h,paths)
    summarize(m,*run_detector(m),*args[-2:])
