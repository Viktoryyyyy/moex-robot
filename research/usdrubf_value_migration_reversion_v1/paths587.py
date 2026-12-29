"""First passage and execution have different clocks, denominators and objectives."""
import math
import numpy as np
import pandas as pd
from centers587 import bucket, periods, OOS

HORIZONS = (1,3,5,10)
EPS = 1e-10


class Market:
    def __init__(self,b,d,h):
        self.b,self.d = b,d
        self.dates = d.index.to_numpy()
        self.fold = periods(self.dates)
        self.day = d.index.get_indexer(b.date)
        self.last = d.bars.cumsum().to_numpy()-1
        self.first = np.r_[0,self.last[:-1]+1]
        self.o,self.h,self.l,self.c,self.vol = (b[k].to_numpy() for k in ('open','high','low','close','volume'))
        self.ts = b.ts.to_numpy(dtype='datetime64[m]')
        self.bt = self.ts-np.timedelta64(5,'m')
        self.slots = np.r_[0,b.groupby('date').gap.sum().cumsum().to_numpy()]
        self.fees = h.swaprate.to_numpy()
        self.clears = clear_clock(h.tradedate)
        self.n = len(d)
        self.block = np.array([str(f)+'-'+str((i-np.searchsorted(self.dates,self.dates[self.fold==f][0]))//40)
                               for i,f in enumerate(self.fold)])


def clear_clock(dates):
    return np.array([day+('T18:50' if day<'2026-03-23' else 'T23:50')
                     for day in dates],dtype='datetime64[m]')


def cashflow(clock,rates,start,end,side):
    l,r = clock.searchsorted([start,end],side='left')
    values = rates[l:r]
    return -side*values.sum(),int(np.isnan(values).sum()),int(r-l)


def observation(x,j):
    row = x.iloc[j]
    s = 1 if row.D>0 else -1
    return dict(j=j,date=x.index[j],as_of=row['as_of'],fold=row.fold,group=row.group,
                side=row.side,s=s,A=row.A,C=row.C,E=row.close,B=row.close+s*row.A,
                M=row.M,D=row.D,volatility=row.volatility)


def hit(s,c,b,o,h,l):
    """Return the FIRST side, allowing a known open to resolve an ambiguous range."""
    if s*(o-c)<=EPS:
        return 'center'
    if s*(o-b)>=-EPS:
        return 'adverse'
    toward,away = (l,h) if s==1 else (h,l)
    a,z = s*(toward-c)<=EPS,s*(away-b)>=-EPS
    if a and z:
        return 'ambiguous'
    return 'center' if a else 'adverse' if z else 'none'


def scope(m,j,last):
    if last>=m.n:
        return 'partial'
    return 'inside' if m.fold[j]==m.fold[last] else 'boundary'


def passage(m,q,h):
    j,s,c,b,e = (q[k] for k in ('j','s','C','B','E'))
    p = dict(q,horizon=h,scope=scope(m,j,j+h),block=m.block[j])
    if j+h>=m.n:
        return dict(p,outcome='censored',slots=np.nan)
    start,stop = m.first[j+1],m.last[j+h]
    outcome = 'none'
    excursion = 0.
    p.update(sessions=np.nan,bars=np.nan,pre_return=np.nan,first_at='',return_at='')
    for k in range(start,stop+1):
        result = hit(s,c,b,m.o[k],m.h[k],m.l[k])
        toward,away = (m.l[k],m.h[k]) if s==1 else (m.h[k],m.l[k])
        if outcome=='none' and result!='none':
            outcome = result
            p.update(sessions=m.day[k]-j,bars=k-start+1,first_at=str(m.ts[k]))
        excursion = max(excursion,s*(m.o[k]-e))
        if s*(toward-c)<=EPS:
            p.update(pre_return=excursion/q['A'],return_at=str(m.ts[k]))
            break
        excursion = max(excursion,s*(away-e))
    return dict(p,outcome=outcome,no_return=int(not p['return_at']),
                slots=m.slots[j+h+1]-m.slots[j+1])


def tick(x,side):
    # Negative position rounds toward a higher buy-to-cover price.
    return (math.floor(x*100+1e-8) if side>0 else math.ceil(x*100-1e-8))/100


def entry(m,q):
    j,s,c,b = (q[k] for k in ('j','s','C','B'))
    prev = q['E']
    for day in (j+1,j+2):
        if day>=m.n:
            return dict(status='wait_censored')
        for k in range(m.first[day],m.last[day]+1):
            why = hit(s,c,b,m.o[k],m.h[k],m.l[k])
            if why!='none':
                return dict(status='cancel_'+why)
        price = m.c[m.last[day]]
        if 0 < s*(price-c) < s*(prev-c):
            decision = dict(confirm=m.dates[day])
            if day+1>=m.n:
                return dict(decision,status='entry_censored')
            k = m.first[day+1]
            target,stop = tick(c,-s),tick(b,-s)
            if s*(m.o[k]-target)<=EPS:
                return dict(decision,status='gap_target')
            if s*(m.o[k]-b)>=-EPS:
                return dict(decision,status='gap_stop')
            return dict(decision,status='filled',ei=k,price=m.o[k],position=-s,target=target,stop=stop)
        prev = price
    return dict(status='unconfirmed')


def deadline(date):
    short = pd.Timestamp(date).day_of_week>=5 or date in ('2026-03-20','2026-11-04')
    return np.datetime64(date+('T18:35' if short else 'T23:35'))


def exit_order(m,order,expiry):
    s,t,b = order['position'],order['target'],order['stop']
    when = deadline(m.dates[expiry]) if expiry<m.n else None
    for k in range(order['ei'],len(m.o)):
        o = m.o[k]
        at_open = True
        if s*(o-b)<=EPS:
            price,why = o,'stop_gap'
        elif s*(o-t)>=-EPS:
            price,why = o,'target_gap'
        elif when is not None and m.bt[k]>=when:
            price,why = o,'timeout'
        else:
            outcome = hit(-s,t,b,o,m.h[k],m.l[k])
            if outcome=='none':
                continue
            at_open = False
            price = t if outcome=='center' else b
            why = {'center':'target','adverse':'stop','ambiguous':'stop_first'}[outcome]
        return dict(xi=k,exit=price,exit_open=at_open,reason=why,carryover=int(m.day[k]>expiry))
    return None


def payoff(m,r,ema=False):
    e,x,s,v = (r[k] for k in ('ei','xi','position','price'))
    risk = s*(v-r['stop'])+.05
    if risk<=.05 or x<e:
        raise ValueError('invalid fill')
    a = m.bt[e]
    z = m.bt[x] if r['exit_open'] else m.ts[x]
    fund,missing,charges = cashflow(m.clears,m.fees,a,z,s)
    gross = s*(r['exit']-v)
    # Only completed exposure bars. Exclude unknown part of EMA stop-entry bar.
    start = e+int(ema and m.o[e]!=v)
    points = [v,r['exit']]
    if start<x:
        points.extend([m.h[start:x].max(),m.l[start:x].min()])
    if x>=start:
        points.append(m.o[x])
    excursions = s*(np.array(points)-v)/risk
    return dict(entry_day=m.dates[m.day[e]],exit_day=m.dates[m.day[x]],entry_at=str(a),exit_at=str(z),
                risk=risk,zone=82.5+.50*bucket(np.float64(v)),price_r=gross/risk,funding_r=fund/risk,
                costs_r=-.05/risk,net=(gross+fund-.05)/risk,stress=(gross+fund-.10)/risk,
                no_funding=(gross-.05)/risk,low_volume=int(m.vol[e-1]<20),
                missing=missing,charges=charges,mae=-excursions.min(),mfe=excursions.max(),
                hold_days=m.day[x]-m.day[e]+1,hours=float((z-a)/np.timedelta64(1,'h')))


def trades(m,q):
    j = q['j']
    order = entry(m,q)
    base = dict(q,**order,block=m.block[j],candidate=q['group']=='stable')
    result = []
    for mode in ('main','hold1','hold3','hold5','hold10'):
        r = dict(base,mode=mode)
        if order['status']!='filled':
            if mode=='main':
                result.append(dict(r,scope=scope(m,j,j+5)))
            continue
        e = order['ei']
        expiry = j+5 if mode=='main' else m.day[e]+int(mode[4:])-1
        required = expiry if mode=='main' else m.day[e]+9
        fill = exit_order(m,order,expiry)
        if fill is None:
            result.append(dict(r,scope='partial',status='exit_censored'))
        else:
            r.update(fill)
            r.update(payoff(m,r))
            r['scope'] = scope(m,j,max(required,m.day[fill['xi']]))
            result.append(r)
    return result


def ema_reference(m,frozen):
    closed,orders,opened = frozen.replay(m.b,m.d)
    if (len(closed),len(orders),opened)!=(48,66,1):
        raise ValueError('EMA replay differs from #586')
    rows = []
    for t in closed:
        j = m.day[t['ei']]
        r = dict(t,price=t['entry'],position=t['side'],fold=m.fold[j],block=m.block[j],
                 scope=scope(m,j,m.day[t['xi']]),date=m.dates[j],status='filled',mode='EMA')
        r.update(payoff(m,r,ema=True))
        rows.append(r)
    return pd.DataFrame(rows)


def collect(m,xs):
    events,ledger = [],[]
    for name,x in xs.items():
        for j in np.flatnonzero(x.event):
            q = dict(observation(x,j),model=name)
            events.extend(passage(m,q,h) for h in HORIZONS)
            ledger.extend(trades(m,q))
    ev,book = pd.DataFrame(events),pd.DataFrame(ledger)
    if 'ei' not in book:
        raise ValueError('no executions in any model')
    # Enforce a common set for the four holding periods, including delayed exits.
    holds = book['mode']!='main'
    for _,g in book.loc[holds].groupby(['model','j']):
        if len(g)!=4:
            raise ValueError('unequal holding panels')
        worst = 'partial' if 'partial' in g.scope.values else 'boundary' if 'boundary' in g.scope.values else 'inside'
        book.loc[g.index,'scope'] = worst
    for _,g in book.loc[book.status=='filled'].groupby(['model','mode']):
        if (g.ei<=g.xi.shift()).any() or (g.confirm>=g.entry_day).any() or (g['as_of']>=g.date).any():
            raise ValueError('noncausal or overlapping executions')
    return ev,book
