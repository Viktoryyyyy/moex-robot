"""Causal simulated orders. All times MSK, entries after signal, no broker access."""
import numpy as np
import pandas as pd
from moex_research.intelligence.usdrubf_level_structure import LevelZone, classify_level_history
from inputs import aggregate
from zones import cell, center, normalized, LABEL, BALANCE, REACTION, TRANSIT
from frozen import tick

ETS = '2026-03-23'


def clearing(dates, legacy=False):
    return np.array([d+('T18:50' if legacy or d<ETS else 'T23:50') for d in dates], dtype='datetime64[m]')


def funding(clock, rates, start, end, side):
    # A trade ending at the last bar stamp is already flat at the clearing.
    left, right = clock.searchsorted([start,end], side='left')
    flow = rates[left:right]
    return side*np.nansum(flow), np.isnan(flow).sum(), right-left


class Market:
    def __init__(self,b,h,root):
        self.b = b
        self.d,_ = aggregate(b)
        self.dates = self.d.index.to_numpy()
        self.day = self.d.index.get_indexer(b.date)
        self.first = np.r_[0,self.d.bars.cumsum().to_numpy()[:-1]]
        self.last = self.d.bars.cumsum().to_numpy()-1
        self.o,self.h,self.l,self.c,self.v = (b[k].to_numpy() for k in ('open','high','low','close','volume'))
        self.ts = b.ts.to_numpy(dtype='datetime64[m]')
        self.bt = self.ts - np.timedelta64(5,'m')
        self.join = np.r_[False,self.bt[1:]==self.ts[:-1]]
        self.start = (b.time.between('10:15:00','16:55:00') & (b.volume>=20)).to_numpy()
        self.late = (b.time >= '18:10:00').to_numpy()
        self.maps = {}
        for file in root.glob('maps-*.npz'):
            with np.load(file) as data:
                if not np.array_equal(self.dates,data['dates']):
                    raise ValueError('map dates')
                self.maps[float(file.stem[5:])] = data['ks'][0],data['60']
        self.er = self.d.er.shift().to_numpy()
        self.widths = normalized(self.d.atr.shift().to_numpy())
        self.clock, self.old = clearing(h.date),clearing(h.date,True)
        self.rates = h.swap.to_numpy()

    def width(self,j,setting):
        return self.widths[j] if setting=='ATR' else float(setting)

    def grid(self,j,w):
        offset, matrix = self.maps[w]
        return {i+offset:int(x) for i,x in enumerate(matrix[j]) if x}

    def tag(self,j,price,w):
        k = cell(np.float64(price),w)
        off,mat = self.maps[w]
        return LABEL[mat[j,k-off]] if 0<=k-off<mat.shape[1] else LABEL[0]

    def canonical(self,lower,upper,i):
        # Independent structural annotation. The production engine uses inclusive bounds.
        j = self.day[i]
        zone = LevelZone(f'{j}-{lower}', 'RANGE_BOUNDARY', (lower+upper)/2, lower, upper,
                         str(self.ts[self.last[j-1]]),'5m','ACTIVE')
        bars = [dict(end=str(self.ts[k]),high=float(self.h[k]),low=float(self.l[k]),close=float(self.c[k]))
                for k in range(max(self.first[j],i-7),i+1)]
        return classify_level_history(zone,bars).state


def signal_candidates(m,j,w):
    """First qualified confirmation per model and date, ordered by decision time."""
    grid = m.grid(j,w)
    a,z = m.first[j],m.last[j]
    c = cell(m.c[a:z+1],w)
    choices = {}
    for k in range(2,len(c)):
        i = a+k
        if not m.join[i] or not m.join[i-1] or c[k-1]==c[k-2]:
            continue
        origin = c[k-2]
        direction = 1 if c[k-1]>origin else -1
        for simple in (False,True):
            if not simple and grid.get(origin) != BALANCE:
                continue
            left = right = origin
            if not simple:
                while grid.get(left-1)==BALANCE:
                    left -= 1
                while grid.get(right+1)==BALANCE:
                    right += 1
            edge = right if direction==1 else left
            if origin != edge:
                continue
            lo,hi = center(left,w)-w/2,center(right,w)+w/2
            boundary = hi if direction==1 else lo
            mid = (lo+hi)/2

            def record(name,at,s,stop,target):
                if m.start[at] and (name not in choices or choices[name]['si'] > at):
                    choices[name] = dict(name=name, si=at, side=s, lower=lo, upper=hi, w=w,
                                         stop=tick(stop,s), target=tick(target,s), edge=boundary,
                                         asof=m.dates[j-1], confirm_start=str(m.ts[i-2]),
                                         signal_time=str(m.ts[at]), break_bar=str(m.ts[i-1]))

            if c[k] == origin and direction*(m.c[i]-mid)>=.25*w-1e-9:
                record('B1' if simple else 'H1',i,-direction,boundary+direction*w/2,mid)
            if c[k-1]!=edge+direction or c[k]!=edge+direction:
                continue
            stop = boundary-direction*w/2
            if simple:
                record('B2',i,direction,stop,boundary+direction*w)
            elif grid.get(edge+direction)==TRANSIT:
                dest = next((n for n in range(2,6) if grid.get(edge+direction*n) in (BALANCE,REACTION)),None)
                if dest is None:
                    continue
                target = boundary+direction*(dest-1)*w
                record('H2',i,direction,stop,target)
                for r in range(i+1,min(i+5,z+1)):
                    if not m.join[r] or c[r-a]!=edge+direction:
                        break
                    if m.l[r]<=boundary<=m.h[r]:
                        record('H2R',r,direction,stop,target)
                        break
    return choices


def execute(m,q):
    i,s = q['si'],q['side']
    e = i+1
    if e>=len(m.c) or not m.join[e]:
        return None
    price = m.o[e]
    stop,target = q['stop'],q['target']
    if s*(price-stop)<=0 or s*(target-price)<.25*q['w']-1e-9:
        return None
    entry = dict(q,ei=e,entry=price)
    streak = 0
    cancel = None
    for k in range(e,len(m.c)):
        if s*(m.o[k]-stop)<=0:
            return dict(entry,xi=k,exit=m.o[k],reason='gap_stop',exit_open=True)
        if s*(m.o[k]-target)>=0:
            return dict(entry,xi=k,exit=target,reason='gap_target',exit_open=True)
        if cancel or not m.join[k]:
            return dict(entry,xi=k,exit=m.o[k],reason=cancel or 'gap',exit_open=True)
        if (m.l[k]<=stop if s==1 else m.h[k]>=stop):
            return dict(entry,xi=k,exit=stop,reason='stop',exit_open=False)
        if (m.h[k]>=target if s==1 else m.l[k]<=target):
            return dict(entry,xi=k,exit=target,reason='target',exit_open=False)
        if q['name'].endswith('1'):
            outside = m.c[k]<q['lower'] if s==1 else m.c[k]>=q['upper']
            streak = streak+1 if outside else 0
            if streak>=2:
                cancel = 'failed'
        elif (m.c[k]<q['upper'] if s==1 else m.c[k]>=q['lower']):
            cancel = 'return'
        elif k-e>=5 and s*(m.c[k]-price)<=0:
            cancel = 'stalled'
        if k-e>=11 or m.late[k]:
            cancel = cancel or 'timeout'
    return None


def excursions(m,t):
    e,x,s = t['ei'],t['xi'],t['side']
    # Only full bars, never the extreme of an exit bar. Skip an intrabar stop-entry bar.
    first = e+int(m.o[e]!=t['entry'])
    low = min(t['entry'],t['exit'])
    high = max(t['entry'],t['exit'])
    if first < x:
        low = min(low,m.l[first:x].min())
        high = max(high,m.h[first:x].max())
    distances = sorted([s*(low-t['entry']),s*(high-t['entry'])])
    return -distances[0],distances[1]


def account(m,t,setting,early):
    e,x,s = t['ei'],t['xi'],t['side']
    j = m.day[e]
    w = m.width(j,setting)
    start,end = m.bt[e], m.bt[x] if t['exit_open'] else m.ts[x]
    risk = s*(t['entry']-t['stop'])+.05
    gross = s*(t['exit']-t['entry'])
    swap,miss,charges = funding(m.clock,m.rates,start,end,s)
    legacy,_,_ = funding(m.old,m.rates,start,end,s)
    mae,mfe = excursions(m,t)
    k = cell(np.float64(t['entry']),w)
    return dict(t,setting=setting, date=m.dates[j],closed=m.dates[m.day[x]],entry_at=str(start),exit_at=str(end),
                side_name='long' if s==1 else 'short',location=m.tag(j,t['entry'],w),
                regime='trend' if m.er[j]>=.30 else 'range',zone=center(k,w),risk=risk,
                early=cell(np.float64(t['entry']),.5) in early,liquid=m.v[e-1]>=20,minutes=float((end-start)/np.timedelta64(1,'m')),
                mae=mae/risk,mfe=mfe/risk,swap=swap,missing=miss,charges=charges,
                gross=gross/risk,net=(gross-.05-swap-.20*miss)/risk,stress=(gross-.10-swap-.40*miss)/risk,
                legacy=(gross-.05-legacy)/risk)


def run(m,setting,ema,early):
    trades,signals = [],[]
    for j in range(60,len(m.d)):
        w = m.width(j,setting)
        for q in signal_candidates(m,j,w).values():
            q['canonical'] = m.canonical(q['lower'],q['upper'],q['si'])
            t = execute(m,q)
            signals.append(dict(q,setting=setting,date=m.dates[j],filled=t is not None))
            if t:
                trades.append(account(m,t,setting,early))
    for order in ema:
        j = order['signal']+1
        w = m.width(j,setting)
        trigger = order['trigger']
        tag = m.tag(j,trigger,w)
        mid = center(cell(np.float64(trigger),w),w)
        t = dict(order, name='EMA', lower=mid-w/2, upper=mid+w/2, w=w, asof=m.dates[j-1],
                 trigger_class=tag, signal_time=str(m.ts[m.last[j-1]]))
        row = account(m,t,setting,early)
        trades.append(row)
        trades.append(dict(row,name='skip' if tag=='balance' else 'H3'))
    return trades,signals
