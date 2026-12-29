"""Stage 3 only. Identical entries and a joint lock across alternative exits."""
from itertools import groupby
import numpy as np
import pandas as pd

from detector591 import EPS,MODELS,beyond
from paths591 import approach,first_hit


def tick(x,s):
    return s*np.ceil(s*x*100-EPS)/100


def bounce(m,q,i,s):
    """First attempt only. s points OUT of the range."""
    if s==2:
        return -1,'double'
    edge = q['L']+q['band'] if s<0 else q['U']-q['band']
    stop = tick((q['L'] if s<0 else q['U'])+s*.2*q['W'],s)
    for k in range(i,min(i+12,q['last'])+1):
        if k>i and (m.day[k]!=m.day[k-1] or m.bt[k]!=m.ts[k-1]):
            return -1,'disjoint'
        if q['reason']=='exit' and k==q['last']:
            return -1,'break'
        near,far = (m.l[k],m.h[k]) if s>0 else (m.h[k],m.l[k])
        if s*(far-stop)>=-EPS:
            return -1,'early_stop'
        if s*(near-q['C'])<=EPS:
            return -1,'early_mid'
        if k>i and s*(m.c[k]-edge)<-EPS and not beyond(q,m.c[k]):
            return k,'signal'
    return -1,'expired'


def entry_status(price,stop,gate,s,already):
    if already:
        return 'early_target'
    if s*(price-stop)<=EPS:
        return 'gap_stop'
    if s*(price-gate)>=-EPS:
        return 'gap_target'
    return 'filled'


def fill(m,paths,q,i,s,rule,h):
    from execution589 import hit,deadline
    e = i+1
    outer = q['U'] if s>0 else q['L']
    origin = q['L'] if s>0 else q['U']
    if rule=='break':
        stop = outer
        goal = gate = tick(stop+s*.5*q['W'],-s)
        already = first_hit(m,s,goal,q['exit_start'],i+1)>=0
    else:
        stop = tick(origin-s*.20*q['W'],-s)
        gate = tick(q['C'],-s)
        goal = gate if rule=='mid' else tick(outer-s*q['band'],-s)
        already = False
    r = dict(model=q['model'],episode=q['episode'],version=q['version'],j=q['j'],si=i,position=s,
             horizon=h,rule=rule,target=goal,stop=stop,remaining=s*(goal-m.c[i])/q['W'],
             progress=s*(m.c[i]-outer)/q['W'] if rule=='break' else np.nan,
             status='partial',plan=len(m.o),xi=len(m.o),adverse=False,uncertain=False)
    if e>=len(m.o):
        return r
    last = deadline(m,m.day[e]+h-1)
    r.update(ei=e,plan=last)
    price = m.o[e]
    status = entry_status(price,stop,gate,s,already)
    if status!='filled':
        return dict(r,status=status,xi=-1,uncertain=m.unknown[e]>0)
    for k in range(e,min(last+1,len(m.o))):
        o = m.o[k]
        why,value,at_open = hit(o,m.h[k],m.l[k],s,stop,goal)
        if k==last and not at_open:
            why,value,at_open = 'time',o,True
        if why!='none':
            break
    else:
        return r
    last_adverse = k+12 if why in ('stop','both') else k-int(at_open)
    adverse = (rule!='break' and q['reason']=='exit' and q['exit_side']==-s and
               e<=q['last']<=last_adverse)
    r.update(status=status,price=price,xi=k,exit=value,exit_open=at_open,reason=why,
             adverse=adverse,uncertain=bool(m.unsafe[k+1]-m.unsafe[q['first']]) or why=='both')
    r.update(paths.payoff(m,r))
    r.update(tick_net=r['net']-.02/r['risk'],entry_remaining=s*(goal-price)/q['W'])
    return r


def attempts(m,cards,paths,horizons,repeat,occupied):
    """Repeat is impossible if the first approach failed to produce an execution."""
    book = []
    count = touches = 0
    need = 0
    reason = 'absent'
    for q in cards:
        i = q['first']
        while i<=q['last']:
            if need:
                if i>occupied and need*(m.c[i]-q['C'])>=-EPS:
                    need = 0
                i += 1
                continue
            side = approach(m,q,i)
            if not side:
                i += 1
                continue
            touches += 1
            signal,status = bounce(m,q,i,side)
            if count==0:
                reason = status
            if signal<0:
                if not count:
                    return book,occupied,touches,reason
                # Wait through this entire failed test before arming another.
                need = -side if abs(side)==1 else book[-1]['position']
                i += 1
                while i<=q['last'] and need:
                    if need*(m.c[i]-q['C'])>=-EPS:
                        need = 0
                    i += 1
                continue
            if signal+1<=occupied:
                return book,occupied,touches,'busy'
            rows = [fill(m,paths,q,signal,-side,rule,h)
                    for rule in ['edge','mid'] for h in horizons]
            for v in rows:
                v.update(number=count+1,touch=i)
            book.extend(rows)
            if any(v['status']=='partial' for v in rows):
                return book,len(m.c),touches,reason
            if rows[0]['status']!='filled':
                if not count:
                    return book,occupied,touches,reason
                i,need = signal+1,-side
                continue
            if not all(v['status']=='filled' for v in rows):
                raise ValueError('paired execution')
            count += 1
            occupied = max(v['xi'] for v in rows)
            if not repeat:
                return book,occupied,touches,reason
            need,i = -side,occupied+1
    return book,occupied,touches,reason


def breakout(m,cards,paths,horizons,occupied):
    q = next((q for q in cards if q['reason']=='exit'),None)
    if not q:
        return [],occupied,0,'absent'
    i = q['last']
    if i+1<=occupied:
        return [],occupied,1,'busy'
    rows = [dict(fill(m,paths,q,i,q['exit_side'],'break',h),number=1,touch=q['exit_start'])
            for h in horizons]
    return rows,max(occupied,max(r['xi'] for r in rows)),1,'signal'


def replay_trades(m,models,paths):
    episodes,ledger = [],[]
    for model in ['V1','V2','N5','N20','M5','H4','D1','Pivot']:
        maps = models[model]['maps']
        for panel,horizons in [('main',[3]),('common',[1,3,5])]:
            if panel=='common' and model!='V2':
                continue
            for book in ('once','repeat','break'):
                if model in ('M5','H4','D1') and book!='break':
                    continue
                busy = -1
                for key,group in groupby(maps,key=lambda q:q['episode']):
                    cards = list(group)
                    if book=='break':
                        orders,busy,n,status = breakout(m,cards,paths,horizons,busy)
                    else:
                        orders,busy,n,status = attempts(m,cards,paths,horizons,book=='repeat',busy)
                    last = max([cards[-1]['last']]+[r['plan'] for r in orders])
                    state = ('partial' if last>=len(m.o) or cards[-1]['reason']=='partial'
                             else 'inside' if m.fold[m.day[last]]==m.fold[key] else 'boundary')
                    dirty = any(q['formation'] or q['path_gap'] for q in cards)
                    meta = dict(model=model,episode=key,panel=panel,book=book,fold=m.fold[key],
                                block=m.block[key],scope=state,year=m.dates[key][:4])
                    episodes.append(dict(meta,versions=len(cards),touches=n,first=status,
                                         dirty=dirty or any(r['uncertain'] for r in orders),last=last))
                    ledger.extend(dict(v,**meta) for v in orders)
    ep,t = pd.DataFrame(episodes),pd.DataFrame(ledger)
    filled = t[t.status=='filled']
    for _,g in filled.groupby(['model','panel','book','rule','horizon']):
        if (g.ei<=g.xi.shift()).any() or (g.ei!=g.si+1).any():
            raise ValueError('overlap or wrong bar')
    for _,g in filled.groupby(['model','panel','book','episode','number']):
        if g.ei.nunique()!=1 or g.price.nunique()!=1:
            raise ValueError('different paired entries')
    return ep,t
