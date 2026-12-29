"""One opportunity per frozen episode. Features have no outcome argument."""
import numpy as np
import pandas as pd
from control593 import single

NA = np.nan
EPS = 1e-9
FLOW = ['volume','delta','oi','progress']
FEATURES = {
    'A':['v15','v60','accel','straight','expansion'],
    'B':['depth','pierce','wick','settle','outside','rejection'],
    'C':['minutes','bounce','remaining']
}
for cut,names in FEATURES.items():
    names.extend(cut+'_'+k for k in FLOW)


def contiguous(m,a,z):
    return (0<=a<=z<len(m.ts) and m.day[a]==m.day[z] and
            m.ts[z]-m.ts[a]==np.timedelta64(5*(z-a),'m'))


def timely(m,k,t):
    return k>=0 and m.ts[k]<=m.stamp[k]<=m.ts[t]


def flow(m,t,s,w,cut):
    k = t-1
    data = dict.fromkeys(FLOW,NA)
    data.update(live=int(timely(m,t,t)),lagged=0)
    if contiguous(m,k,t) and timely(m,k,t) and m.vol[k]>0:
        data['lagged'] = 1
        day = m.day[k]
        slots = [m.slots_by_time.get((j,m.b.time.iat[k])) for j in range(max(0,day-20),day)
                 if m.weekend[j]==m.weekend[day]]
        prior = [m.vol[x] for x in slots if x is not None and timely(m,x,t) and m.vol[x]>0]
        if len(prior)>=10:
            data['volume'] = m.vol[k]/np.median(prior)
        if m.b.delta_ok.iat[k]:
            data['delta'] = s*m.b.delta.iat[k]/m.vol[k]
        if m.b.oi_ok.iat[k]:
            data['oi'] = m.b.doi.iat[k]/m.vol[k]
        data['progress'] = s*(m.c[k]-m.o[k])/w
    return {cut+'_'+k:v for k,v in data.items()}


def pre(m,i,s,w):
    t = i-1
    data = dict.fromkeys(FEATURES['A']+['A_live','A_lagged'],NA)
    data['shape'] = 'missing'
    if not contiguous(m,t,i):
        return data
    data.update(flow(m,t,s,w,'A'))
    if contiguous(m,t-3,t):
        data['v15'] = s*(m.c[t]-m.c[t-3])/w
    if contiguous(m,t-6,t):
        data['accel'] = data['v15']-s*(m.c[t-3]-m.c[t-6])/w
    if contiguous(m,t-12,t):
        d = np.diff(m.c[t-12:t+1])
        data['v60'] = s*d.sum()/w
        if np.abs(d).sum()>EPS:
            data['straight'] = abs(d.sum())/np.abs(d).sum()
        ranges = m.h[t-11:t+1]-m.l[t-11:t+1]
        if ranges[:-3].mean()>EPS:
            z = ranges[-3:].mean()/ranges[:-3].mean()
            data.update(expansion=z,shape='other')
            if data['v15']>=-EPS and data['accel']<-EPS and z<=1+EPS:
                data['shape'] = 'fade'
            if data['v15']>EPS and data['accel']>EPS and z>1+EPS:
                data['shape'] = 'impulse'
    return data


def contact(m,i,s,w,edge,band):
    high,low = (m.h[i],m.l[i]) if s>0 else (m.l[i],m.h[i])
    top,bot,op,cl = [s*(p-edge)/w for p in (high,low,m.o[i],m.c[i])]
    wick = (top-max(op,cl))/(top-bot) if top-bot>EPS else NA
    return dict(depth=top+band/w,pierce=max(0.,top),wick=wick,settle=cl,
                outside=int(cl>EPS),rejection=top-cl,**flow(m,i,s,w,'B'))


def reaction(m,i,k,s,w,target,stop):
    if not contiguous(m,i,k):
        raise ValueError('confirmation across gap')
    top = m.h[i:k+1].max() if s>0 else m.l[i:k+1].min()
    return dict(minutes=(k-i)*5,bounce=s*(top-m.c[k])/w,
                remaining=s*(m.c[k]-target)/(abs(m.c[k]-stop)+.05),**flow(m,k,s,w,'C'))


def first(m,seq):
    from paths591 import approach
    for q in seq:
        for i in range(q['first'],q['last']+1):
            s = approach(m,q,i)
            if s:
                return q,i,s
    return None,-1,0


def classify(m,start,stop,s,target,outer,first):
    """Independent forward scan for the two disjoint labels. Stop is exclusive."""
    for k in range(start,stop):
        if m.unsafe[k+1]>m.unsafe[first]:
            return 'gap',-1
        if s*(m.o[k]-target)<=EPS:
            return 'far',k
        if s*(m.o[k]-outer)>=-EPS:
            return 'escape',k
        lo,hi = (m.l[k],m.h[k]) if s>0 else (m.h[k],m.l[k])
        far,escape = s*(lo-target)<=EPS,s*(hi-outer)>=-EPS
        if far and escape:
            return 'both',-1
        if far or escape:
            return ('far' if far else 'escape'),k
    return 'none',-1


def passage(m,q,i,s,edge,target):
    from paths591 import ordering,first_hit
    from detector591 import beyond
    w = q['W']
    end = m.day[i]+2
    labels = ['mid_only','false_exit','hold','half_before','half_after','hold_later','stop_hit']
    z = dict.fromkeys(labels,NA)
    z.update(outcome='censored',when=-1,decision=-1,horizon=-1,horizon_gap=False,
             return_min=NA,return_censored=1,y=NA)
    if end>=m.n or m.fold[end]!=m.fold[q['episode']]:
        return z
    stop = m.last[end]+1
    kind,far,away = ordering(m,i,stop,s,target,edge+s*.2*w,q['first'])
    primary,when = classify(m,i,stop,s,target,edge+s*.2*w,q['first'])
    if primary!=kind or (kind in ('far','escape') and when!=(far if kind=='far' else away)):
        raise ValueError('independent ordering mismatch')
    z.update(outcome=kind,horizon=stop-1,horizon_gap=bool(m.unsafe[stop]-m.unsafe[q['first']]))
    if kind in ('far','escape'):
        z.update(when=far if kind=='far' else away,y=float(kind=='far'))
    for k in range(i,stop):
        if not contiguous(m,i,k):
            break
        if s*(m.c[k]-edge)<-q['band']-EPS:
            z.update(return_min=5*(k-i),return_censored=0)
            break
    if z['horizon_gap']:
        return z
    confirm = q['reason']=='exit' and q['exit_side']==s and i<=q['last']<stop
    at = q['last'] if confirm else -1
    cap = min(stop,q['last']+1)
    crossed = back = False
    for k in range(i,cap):
        if s*((m.h[k] if s>0 else m.l[k])-edge)>EPS:
            crossed = True
        if crossed and not beyond(q,m.c[k]):
            back = True
            break
    mid = first_hit(m,-s,q['C'],i,stop)
    half = edge+s*.5*w
    from execution591 import tick
    z.update(mid_only=int(mid>=0 and far<0),false_exit=int(back),hold=int(confirm),decision=at,
             stop_hit=int(first_hit(m,s,tick(edge+s*.2*w,s),i,stop)>=0))
    if confirm:
        z.update(half_before=int(first_hit(m,s,half,i,at+1)>=0),
                 half_after=int(first_hit(m,s,half,at+1,stop)>=0),
                 hold_later=int(z['when']>=0 and at>z['when']) if z['when']>=0 else NA)
    return z


def describe(m,seq,r,status,scope):
    j = seq[0]['episode']
    q,i,s = first(m,seq)
    filled = r.get('status')=='filled'
    k = r.get('si',-1)
    z = dict(j=j,model=seq[0]['model'],block=m.block[j],fold=m.fold[j],
             year=m.dates[j][:4],scope=scope,B=i,A=i-1 if i>=0 else -1,C=k,
             approach=i>=0,signal=bool(r),filled=filled,eligibility=status,side=s,
             execution=r.get('reason',r.get('status','none')),outcome='absent',when=-1,
             hold=NA,y=NA,decision=-1,trade_gap=bool(r.get('uncertain',False)),
             dirty=any(a['formation'] or a['path_gap'] for a in seq) or bool(r.get('uncertain',False)),
             entry=r.get('ei',-1),exit=r.get('xi',-1),shape='missing')
    for a in ['net','price_r','funding_r','costs_r','no_funding','missing','charges']:
        z[a] = r.get(a,NA) if filled else 0.
    if i<0:
        return z
    if abs(s)!=1:
        return dict(z,outcome='both')
    if r and (i!=r['touch'] or k<=i or (filled and r['ei']!=k+1)):
        raise ValueError('event selection or clock changed')
    day = m.day[i]
    edge = q['U'] if s>0 else q['L']
    target = edge-s*(q['W']-q['band'])
    w = q['W']
    z.update(edge=edge,target=target,w=w,b=q['band'],wa=w/m.atr[day],
             vol=m.atr[day]/m.d.close.iat[day-1],date=m.dates[day],weekend=m.weekend[day],
             time=m.clock[i],level=q['L']<=82.50<=q['U'],version_end=q['end'],
             maps_nov17=q['date']<='2026-11-17'<=m.dates[q['end']])
    z.update(pre(m,i,s,w))
    z.update(contact(m,i,s,w,edge,q['band']))
    if k>=0:
        z.update(reaction(m,i,k,s,w,target,r['stop']))
    z.update(passage(m,q,i,s,edge,target))
    z['dirty'] |= z['horizon_gap']
    for size in (3,6,12):
        if contiguous(m,i,i+size):
            z['x'+str(size*5)] = s*(m.c[i+size]-edge)/w
            z['move'+str(size*5)] = s*(m.c[i+size]-m.c[i])/w
    return z


def assemble(m,models,paths):
    rows = [describe(m,seq,r,status,scope) for model in models.values()
            for _,seq,r,status,scope in single(m,model,paths)]
    df = pd.DataFrame(rows)
    if df.duplicated(['j','model']).any():
        raise ValueError('duplicate episode')
    for cut in FEATURES:
        df['use'+cut] = df.y.notna() & df[cut].ge(0) & df.when.gt(df[cut])
    return df
