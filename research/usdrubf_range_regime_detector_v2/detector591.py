"""Causal states on end-stamped bars. No position or payoff logic."""
from dataclasses import dataclass
import numpy as np
import pandas as pd

EPS = 1e-9


@dataclass(frozen=True)
class Variant:
    n: int = 10
    rule: str = 'H1'
    pause: bool = False
    regime: bool = True
    method: str = 'quantile'


MODELS = dict(V1=Variant(rule='M5',pause=True,regime=False),Wait=Variant(pause=True,regime=False),
              Roll=Variant(regime=False),V2=Variant(),N5=Variant(5),N20=Variant(20),
              Pivot=Variant(method='pivot'),M5=Variant(rule='M5'),H4=Variant(rule='H4'),
              D1=Variant(rule='D1'),Channel=Variant(regime=False,method='channel'))


def regime(d,n):
    change = d.close.diff().abs()
    er = d.close.diff(n).abs()/change.rolling(n).sum().replace(0,np.nan)
    width = d.high-d.low
    common = (np.minimum(d.high,d.high.shift())-np.maximum(d.low,d.low.shift())).clip(lower=0)
    overlap = common/np.minimum(width,width.shift()).replace(0,np.nan)
    return er.shift().to_numpy(),overlap.rolling(n).mean().shift().to_numpy()


def balance(er,overlap,wa,active):
    if not np.isfinite([er,overlap,wa]).all():
        return 'unknown'
    if active:
        return 'off' if er>=.65 or overlap<.30 or wa>3.5 else 'hold'
    if er>.40:
        return 'efficiency'
    if overlap<.50:
        return 'overlap'
    return 'ok' if .50<=wa<=2.50 else 'width'


def cluster(x,side,ref,atr):
    z = side*np.asarray(x)
    indices = np.where((z[1:-1]>z[:-2])&(z[1:-1]>z[2:]))[0]+1
    prices = np.asarray(x)[indices]
    groups = []
    for p in prices:
        loc = np.abs(prices-p)<=.20*atr+EPS
        if loc.sum()>=2:
            level = np.median(prices[loc])
            groups.append((-int(loc.sum()),abs(level-ref),level,int(indices[loc].max()+1)))
    return min(groups) if groups else None


def hours(m):
    h = m.b.groupby(m.b.ts.dt.ceil('h')).agg(date=('date','first'),high=('high','max'),
                low=('low','min'),close=('close','last'),n=('close','size'))
    bydate = {day:g for day,g in h[h.n>=9].groupby('date')}
    return [bydate.get(day,h.iloc[:0]) for day in m.dates]


def build(m,conf,series):
    from detector589 import bounds,tick
    n = conf.n
    er,ov = regime(m.d,n)
    result = []
    for j in range(m.n):
        rows = series[max(0,j-n):j]
        state,q = bounds([h.close.values for h in rows],n,m.atr[j],conf.method!='quantile')
        if conf.method=='channel' and state=='drift':
            state = 'ok'
        if state=='ok' and conf.method=='pivot':
            sample = pd.concat(rows)
            a = cluster(sample.low.values,-1,q['L'],m.atr[j])
            z = cluster(sample.high.values,1,q['U'],m.atr[j])
            if not a or not z or not a[2]<q['C']<z[2]:
                state = 'pivots'
            else:
                l,u = tick(a[2],-1),tick(z[2],1)
                w = u-l
                if w<.10-EPS:
                    state = 'narrow'
                q.update(L=l,U=u,C=(l+u)/2,W=w,wa=w/m.atr[j],costs=w/.05,band=tick(w*.1,1),
                         lower=-a[0],upper=-z[0],confirmed=str(sample.index[max(a[-1],z[-1])]))
        if state=='ok' and conf.regime:
            state = balance(er[j],ov[j],q['wa'],False)
        q.pop('low_tests',None)
        q.pop('high_tests',None)
        result.append(dict(q,state=state,er=er[j],overlap=ov[j],j=j))
    return result


def similar(a,b,n):
    common = min(a['U'],b['U'])-max(a['L'],b['L'])
    return b['j']-n<=a['end'] and common+EPS>=.6*min(a['W'],b['W'])


def rearmed(a,closes,j):
    if a['reason'] not in ('exit','timeout'):
        return True
    v = closes[a['end']+1:j]
    return bool(((v>a['L']+a['band']+EPS)&(v<a['U']-a['band']-EPS)).any())


def beyond(q,p):
    return int(p>q['U']+EPS)-int(p<q['L']-EPS)


def full(m,i,size):
    k = i-size+1
    return (k>=0 and m.clock[i]%(size*5)==0 and m.day[k]==m.day[i]
            and m.ts[i]-m.bt[k]==np.timedelta64(size*5,'m'))


def pierce(m,q,i):
    upper,lower = m.h[i]>q['U']+EPS,m.l[i]<q['L']-EPS
    if upper and lower:
        return beyond(q,m.c[i]) or beyond(q,m.o[i]) or 2
    return int(upper)-int(lower)


def confirmed(m,q,i,rule,start,s):
    if s not in (-1,1) or beyond(q,m.c[i])!=s:
        return False
    if rule=='D1':
        return i==m.last[m.day[i]]
    if rule=='H4':
        return full(m,i,48)
    if rule=='M5':
        return (i>start and m.day[i-1]==m.day[i] and m.ts[i-1]==m.bt[i]
                and beyond(q,m.c[i-1])==s)
    return (i-12>=start and full(m,i,12) and full(m,i-12,12) and m.day[i]==m.day[i-12]
            and m.ts[i-12]==m.bt[i-11] and beyond(q,m.c[i-12])==s)


def scan(m,q,conf,candidates,wait):
    """A bar is tagged by the state known before its open. Transitions are at close."""
    first = m.first[q['j']]
    n = conf.n
    start,side = -1,0
    reason = 'partial'
    log = []
    last = m.last[min(m.n-1,q['j']+n-1)]
    for i in range(first,last+1):
        j = m.day[i]
        if conf.regime and i==m.first[j] and j>q['j']:
            value = candidates[j]
            ratio = q['W']/m.atr[j] if m.atr[j]>0 else np.nan
            if balance(value['er'],value['overlap'],ratio,True)!='hold':
                i -= 1
                reason = 'regime'
                break
        wait[i] = bool(side) and conf.rule!='M5'
        side_now = pierce(m,q,i)
        close = beyond(q,m.c[i])
        if side_now and (not side or (close and close!=side)):
            side = close or side_now
            start = i
            log.append((i,'attempt',side))
        if side:
            if not close:
                log.append((i,'return',side))
                start,side = -1,0
            elif confirmed(m,q,i,conf.rule,start,side):
                reason = 'exit'
                log.append((i,'exit',side))
                break
            elif conf.rule!='M5' and i==m.last[j] and j>m.day[start]:
                reason = 'timeout'
                break
        if i==last and q['j']+n<=m.n:
            reason = 'age'
    end = m.day[i]
    at = m.ts[i] if reason=='exit' and conf.rule!='D1' else m.dates64[end]+np.timedelta64(1,'D')
    q.update(first=first,last=i,end=end,reason=reason,exit_side=side if reason=='exit' else 0,
             exit_start=start if reason=='exit' else -1,decided=str(at) if reason!='partial' else '',
             wait=int(wait[first:i+1].sum()),bars=i-first+1,duration=end-q['j']+1,
             path_gap=int(m.unsafe[i+1]-m.unsafe[first]))
    return log


def detect(m,model,candidates):
    conf = MODELS[model]
    n = conf.n
    vwap = m.b.vwap.values
    closes = m.d.close.values
    wait = np.zeros(len(m.c),bool)
    states = [q['state'] for q in candidates]
    active = np.zeros(len(m.c),bool)
    maps,events = [],[]
    free = 0
    for j,c in enumerate(candidates):
        if j<free:
            if j>maps[-1]['end']:
                states[j] = 'reset'
            continue
        if c['state']!='ok':
            continue
        reuse = bool(maps and similar(maps[-1],c,n))
        if reuse and not rearmed(maps[-1],closes,j):
            states[j] = 'blocked'
            continue
        episode = maps[-1]['episode'] if reuse else j
        version = maps[-1]['version']+1 if reuse else 1
        delay = 0
        while (j>delay and candidates[j-delay-1]['state']=='ok'
               and states[j-delay-1]!='start'):
            delay += 1
        a,b = m.first[j-n],m.first[j]
        q = dict(c,episode=episode,version=version,delay=delay,model=model,block=m.block[episode],
                 fold=m.fold[j],origin=m.fold[episode],date=m.dates[j],asof=m.dates[j]+'T00:00',
                 n=n,formation=m.unsafe[b]-m.unsafe[a])
        price,vol = vwap[a:b],m.vol[a:b]
        inside = (price>=q['L']-EPS)&(price<=q['U']+EPS)
        edge = inside&((price<=q['L']+q['band']+EPS)|(price>=q['U']-q['band']-EPS))
        q.update(profile_inside=vol[inside].sum()/vol.sum(),profile_edge=vol[edge].sum()/vol.sum())
        log = scan(m,q,conf,candidates,wait)
        for i,kind,s in log:
            events.append(dict(model=model,episode=episode,j=j,i=i,kind=kind,side=s,
                               date=m.dates[m.day[i]],stamp=q['decided'] if kind=='exit' else str(m.ts[i])))
        active[q['first']:q['last']+1] = True
        for k in range(j,q['end']+1):
            states[k] = 'start' if k==j else 'live'
        maps.append(q)
        free = q['end']+1+(n if conf.pause else 0)
    return maps,events,active,wait,states


def replay(m):
    series = hours(m)
    cache = {}
    models = {}
    er,_ = regime(m.d,10)
    for name,c in MODELS.items():
        key = (c.n,c.regime,c.method)
        if key not in cache:
            cache[key] = build(m,c,series)
        maps,events,active,wait,states = detect(m,name,cache[key])
        models[name] = dict(maps=maps,events=events,active=active,wait=wait,states=states,er=er)
    return models
