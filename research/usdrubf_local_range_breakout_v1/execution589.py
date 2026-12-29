"""One trade per independent range and hypothesis. Time is Moscow time."""
import numpy as np
import pandas as pd
from detector589 import EPS, stop_level, tick


def factors(m,q,hyp,i,s):
    day = m.day[i]
    row = dict(simple=m.simple[day],add=m.add[day],remove=m.remove[day],shift=m.shift[day],
               volat=m.atr[day]/q['C'],squeeze=q['wa']<=1.5,group='missing',timely=False,
               volume=np.nan,delta=np.nan,oi=np.nan)
    if day>=65:
        outward = s if hyp=='H2' else -s
        a,z = m.first[day-65],m.first[day]
        stamps = m.stamp[a:z]
        row['timely'] = bool(((stamps>=m.ts[a:z])&(stamps<=m.ts[i])).all())
        addition = outward*row['add']
        row['group'] = ('old' if abs(row['remove'])>abs(addition) else
                        'with' if addition>0 else 'against' if addition<0 else 'flat')
    if hyp!='H2' or not m.ts[i-1]<=m.stamp[i-1]<=m.ts[i]:
        return row
    t = m.b.time.iat[i-1]
    comp = [m.slots_by_time.get((d,t)) for d in range(max(0,day-20),day)
            if m.weekend[d]==m.weekend[day]]
    prior = [m.vol[k] for k in comp if k is not None and m.ts[k]<=m.stamp[k]<=m.ts[i]]
    if len(prior)>=10:
        row['volume'] = m.vol[i-1]/np.median(prior)
    if m.b.delta_ok.iat[i-1]:
        row['delta'] = s*m.b.delta.iat[i-1]
    if m.b.oi_ok.iat[i-1]:
        row['oi'] = m.b.doi.iat[i-1]
    return row


def deadline(m,day):
    if day>=m.n:
        return len(m.o)
    date = m.dates[day]
    early = m.weekend[day] or date in ('2026-03-20','2026-11-04')
    return m.bt.searchsorted(np.datetime64(date+('T18:35' if early else 'T23:35')))


def hit(o,h,l,s,stop,goal):
    """Open precedes intrabar tests. No intrabar price improvement."""
    if s*(o-stop)<=EPS:
        return 'stop',o,True
    if s*(o-goal)>=-EPS:
        return 'target',o,True
    fav,adv = (h,l) if s==1 else (l,h)
    good,bad = s*(fav-goal)>=-EPS,s*(adv-stop)<=EPS
    if bad:
        return 'both' if good else 'stop',stop,False
    if good:
        return 'target',goal,False
    return 'none',None,False


def post_mid(m,q,r):
    """H1 only. Stop as soon as the sequence is known, never look beyond exit."""
    s = r['position']
    origin = q['L']+q['band'] if s==1 else q['U']-q['band']
    mid = tick(q['C'],-s)
    reached = False
    state = 'no_mid'
    e = r['ei']
    for k in range(e,r['xi']+1):
        if m.b.unsafe.iat[k]:
            return 'gap_after' if reached else 'gap_before'
        o = m.o[k]
        if s*(o-mid)>=-EPS:
            reached = True
        if reached:
            if s*(o-r['target'])>=-EPS:
                return 'opposite'
            if s*(o-origin)<=EPS:
                return 'origin'
            state = 'mid_only'
        if k==r['xi'] and r['exit_open']:
            break
        fav,adv = (m.h[k],m.l[k]) if s==1 else (m.l[k],m.h[k])
        new = not reached and s*(fav-mid)>=-EPS
        if new or reached:
            far = s*(fav-r['target'])>=-EPS
            back = s*(adv-origin)<=EPS
            if back and (new or far):
                return 'ambiguous'
            if far:
                return 'opposite'
            if back:
                return 'origin'
            reached,state = True,'mid_only'
    return state


def scenario(m,paths,q,hyp,rule,horizon):
    bounce = hyp=='H1'
    s = -q['edge'] if bounce else q['direction']
    i = q[hyp.lower()]
    j,e = q['j'],i+1
    if bounce:
        goal = (q['U']-q['band'] if s==1 else q['L']+q['band'])
        stop = stop_level(q,-s)
        gate = tick(q['C'],-s)
        if rule=='mid':
            goal = q['C']
    else:
        stop = q['U'] if s==1 else q['L']
        goal = gate = tick(stop+s*q['W']/2,-s)
    goal = tick(goal,-s)
    r = dict(model=q['model'],hyp=hyp,rule=rule,horizon=horizon,j=j,fold=q['fold'],block=q['block'],
             date=q['date'],signal=str(m.ts[i]),si=i,position=s,stop=stop,target=goal,
             wa=q['wa'],width=q['W'],fake=q['fake'] if bounce else False,
             remain=s*(goal-m.c[i])/q['W'],status='censored',scope='partial',reason='skip',
             sequence='skip',formation=m.unsafe[m.first[j]]-m.unsafe[m.first[j-q['age']]],
             **factors(m,q,hyp,i,s))
    if e>=len(m.o):
        return r
    last = deadline(m,m.day[e]+horizon-1)
    if last>=len(m.o):
        return r
    r.update(scope='inside' if m.fold[m.day[last]]==q['fold'] else 'boundary',
             plan=last,gap=m.unsafe[e+1]-m.unsafe[m.first[j]],path_gap=m.unsafe[e+1]-m.unsafe[e])
    price = m.o[e]
    if not bounce:
        extreme = max(m.h[i-1:i+1]) if s==1 else min(m.l[i-1:i+1])
        if s*(extreme-goal)>=-EPS:
            return dict(r,status='early_target')
    if s*(price-stop)<=EPS or s*(price-gate)>=-EPS:
        return dict(r,status='gap_stop' if s*(price-stop)<=EPS else 'gap_target')
    for k in range(e,last+1):
        o = m.o[k]
        why,value,at_open = hit(o,m.h[k],m.l[k],s,stop,goal)
        if k==last and not at_open:
            why,value,at_open = 'time',o,True
        if why!='none':
            break
    risk = s*(price-stop)+.05
    r.update(status='filled',price=price,ei=e,xi=k,exit=value,exit_open=at_open,reason=why,
             path_gap=m.unsafe[k+1]-m.unsafe[e],gap=m.unsafe[k+1]-m.unsafe[m.first[j]],
             remaining_r=s*(goal-price)/risk,remaining_w=s*(goal-price)/q['W'],
             bars=k-e+int(not at_open))
    r.update(paths.payoff(m,r))
    if bounce and rule=='edge':
        r['sequence'] = post_mid(m,q,r)
    # Observed execution remains reproducible even if the true order is unknown.
    r['order'] = 'uncertain' if r['gap'] or why=='both' else why
    return r


def collect(m,ranges,paths):
    ledger = []
    for q in ranges.to_dict('records'):
        for hyp,rule in [('H1','edge'),('H1','mid'),('H2','break')]:
            if q[hyp.lower()]<0 or (q['model']=='channel' and rule!='edge'):
                continue
            for h in (1,3,5):
                ledger.append(scenario(m,paths,q,hyp,rule,h))
    t = pd.DataFrame(ledger)
    t['common'] = t.scope.eq('inside').groupby([t.model,t.j,t.rule]).transform('all')
    for _,g in t[t.status=='filled'].groupby(['model','rule','horizon']):
        if (g.ei<=g.xi.shift()).any() or (g.ei!=g.si+1).any():
            raise ValueError('overlap or delayed execution')
    return t
