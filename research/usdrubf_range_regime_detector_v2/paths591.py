"""Frozen-price paths, independent of whether a detector is still switched on."""
import numpy as np
from detector591 import EPS, beyond, pierce, confirmed


def approach(m,q,i):
    a,b = q['L']+q['band'],q['U']-q['band']
    if not a+EPS<m.c[i-1]<b-EPS:
        return 0
    down,up = m.l[i]<=a+EPS,m.h[i]>=b-EPS
    if down and up:
        return 1 if m.o[i]>=b-EPS else -1 if m.o[i]<=a+EPS else 2
    return int(up)-int(down)


def first_hit(m,s,level,start,stop):
    if start>=stop:
        return -1
    v = m.h if s>0 else m.l
    k = np.flatnonzero(s*(v[start:stop]-level)>=-EPS)
    return start+int(k[0]) if len(k) else -1


def ordering(m,start,stop,s,toward,away,first):
    """s points outside. An unknown interval cannot be resolved by a later open."""
    a = first_hit(m,-s,toward,start,stop)
    b = first_hit(m,s,away,start,stop)
    end = min(k for k in (a,b,stop) if k>=0)
    if m.unsafe[min(stop,end+1)]>m.unsafe[first]:
        return 'gap',a,b
    if end==stop:
        return 'none',a,b
    if a==b:
        if s*(m.o[a]-toward)<=EPS:
            return 'far',a,b
        if s*(m.o[b]-away)>=-EPS:
            return 'escape',a,b
        return 'both',a,b
    return ('far' if end==a else 'escape'),a,b


def path(m,q,h):
    j,start = q['j'],q['first']
    day = j+h-1
    row = {k:q[k] for k in ('model','episode','version','block','fold','j','wa','W','formation')}
    row.update(horizon=h,scope='partial')
    if day>=m.n:
        return row
    if m.fold[day]!=q['fold']:
        return dict(row,scope='boundary')
    stop = m.last[day]+1
    l,u,w = q['L'],q['U'],q['W']
    a = first_hit(m,1,u+w/2,start,stop)
    b = first_hit(m,-1,l-w/2,start,stop)
    c = m.c[start:stop]
    unsafe = m.unsafe[stop]-m.unsafe[start]
    row.update(scope='inside',inside=((c>=l-EPS)&(c<=u+EPS)).mean(),
               held=(m.l[start:stop].min()>=l-EPS and m.h[start:stop].max()<=u+EPS),
               beyond_half=a>=0 or b>=0,gaps=unsafe,clean=not (unsafe or q['formation']),
               outcome='absent',side=0,at=-1,mid=-1,far=-1,outer=-1,half=-1)
    for i in range(start,stop):
        s = approach(m,q,i)
        if not s:
            continue
        row.update(side=s,at=i,wait_bars=i-start+1)
        if s==2:
            return dict(row,outcome='both')
        edge = u if s>0 else l
        target = l+q['band'] if s>0 else u-q['band']
        outcome,far,outer = ordering(m,i,stop,s,target,edge+s*.2*w,start)
        mid = first_hit(m,-s,q['C'],i,stop)
        half = first_hit(m,s,edge+s*.5*w,i,stop)
        row.update(outcome=outcome,mid=mid,far=far,outer=outer,half=half)
        for key,k in [('mid',mid),('far',far),('outer',outer),('half',half)]:
            row[key+'_bars'] = k-i+1 if k>=0 else np.nan
        return row
    if unsafe:
        row['outcome'] = 'gap'
    return row


def fields(m,i,rule):
    """Only fields from an already recorded closed bar, not the eventual exit fill."""
    k = i if rule=='D1' else i-1
    ts = m.dates64[m.day[i]]+np.timedelta64(1,'D') if rule=='D1' else m.ts[i]
    data = dict(volume=np.nan,delta=np.nan,oi=np.nan)
    if k<0 or not m.ts[k]<=m.stamp[k]<=ts:
        return data
    day = m.day[k]
    slots = [m.slots_by_time.get((d,m.b.time.iat[k])) for d in range(max(0,day-20),day)
             if m.weekend[d]==m.weekend[day]]
    hist = [m.vol[v] for v in slots if v is not None and m.ts[v]<=m.stamp[v]<=ts]
    if len(hist)>=10:
        data['volume'] = m.vol[k]/np.median(hist)
    if m.b.delta_ok.iat[k]:
        data['delta'] = m.b.delta.iat[k]
    if m.b.oi_ok.iat[k]:
        data['oi'] = m.b.doi.iat[k]
    return data


def attempt(m,q,rule,start,stop):
    """The same FIRST penetration and the same observation end for all four clocks."""
    s = beyond(q,m.c[start]) or pierce(m,q,start)
    row = {k:q[k] for k in ('model','j','block','episode','fold','formation')}
    row.update(rule=rule,side=s,attempt=start,confirm=-1,late=False,error=False,unknown=False,
               volume=np.nan,delta=np.nan,oi=np.nan,lag=np.nan,depth=np.nan,post='none')
    if s==2:
        return dict(row,unknown=True,loss=1)
    edge = q['U'] if s==1 else q['L']
    goal = edge+s*.5*q['W']
    for i in range(start,stop):
        if beyond(q,m.c[i])!=s:
            break
        if confirmed(m,q,i,rule,start,s):
            row.update(confirm=i,lag=i-start+1,depth=s*(m.c[i]-edge)/q['W'],**fields(m,i,rule))
            row['delta'] *= s
            break
        if i==m.last[m.day[i]] and m.day[i]>m.day[start]:
            break
    row['late'] = first_hit(m,s,goal,start,i+1)>=0
    row['unknown'] = bool(m.unsafe[i+1]-m.unsafe[q['first']])
    if row['confirm']>=0 and not row['late']:
        hit,_,_ = ordering(m,i+1,stop,s,q['C'],goal,q['first'])
        row.update(post=hit,error=hit=='far',unknown=row['unknown'] or hit in ('gap','both'))
    if row['unknown']:
        row.update(late=False,error=False)
    row['loss'] = int(row['late'] or row['error'] or row['unknown'])
    return row


def exits(m,q):
    day = q['j']+2
    if day>=m.n or m.fold[day]!=q['fold']:
        return []
    stop = m.last[day]+1
    for i in range(q['first'],stop):
        if pierce(m,q,i):
            return [attempt(m,q,rule,i,stop) for rule in ('M5','H1','H4','D1')]
    return []
