"""Independent single-config replay. Parity check against the private engine in #582."""
import math
import tempfile
import sys
import shutil
from pathlib import Path
import numpy as np
import pandas as pd
from inputs import NAMES, pinned

ENGINE = 'f8fd688561d3e561ef16d698db2b2df74288bb78673d6e0746ef63ac21c7d962'
DATA = '7babf67655d834e4d45e766475a60238ff15a6df1b713dfaeae8a6ada2cddcc0'


def tick(x, side):
    return (math.floor(100*x+1e-7) if side == 1 else math.ceil(100*x-1e-7))/100


def replay(b, d):
    first = np.r_[0, d.bars.cumsum().to_numpy()[:-1]]
    last = d.bars.cumsum().to_numpy()-1
    o, h, l = (b[k].to_numpy() for k in ('open','high','low'))
    atr, close, high, low = (d[k].to_numpy() for k in ('atr','close','high','low'))
    slow = d.close.ewm(span=38,adjust=False).mean()
    sign = np.sign(d.close.ewm(span=3,adjust=False).mean()-slow).to_numpy().astype(int)
    slope = slow.diff(5).to_numpy()
    edge = {1:d.high.rolling(10).max().shift().to_numpy(), -1:d.low.rolling(10).min().shift().to_numpy()}
    pending = pos = None
    orders, completed = [], []
    reverse = False

    def finish(i, price, why, opened):
        completed.append(dict(**pos, xi=i, exit=price, reason=why, exit_open=opened))

    for j in range(d.index.searchsorted('2023-04-01'), len(d)):
        a,z = first[j],last[j]
        scan = a
        if pos and reverse:
            gap = pos['side']*(o[a]-pos['live']) <= 0
            finish(a,o[a],'stop_gap' if gap else 'reverse',True)
            pos, reverse = None, False
        if pending and (j > pending['signal']+3 or sign[j-1] != pending['side']):
            pending = None
        if pending and not pos:
            s,t = pending['side'],pending['trigger']
            ids = np.flatnonzero(h[a:z+1] >= t if s == 1 else l[a:z+1] <= t)
            if ids.size:
                scan = a+ids[0]
                price = s*max(s*o[scan],s*t)
                stop = tick(price-s*max(s*(price-pending['initial']), .75*atr[pending['signal']]),s)
                pos = dict(**pending,ei=scan,entry=price,stop=stop,live=stop,best=price)
                pending = None
        if pos:
            s,stop = pos['side'],pos['live']
            hits = np.flatnonzero(l[scan:z+1] <= stop if s == 1 else h[scan:z+1] >= stop)
            if hits.size:
                i = scan+hits[0]
                finish(i,s*min(s*o[i],s*stop),'stop',s*(o[i]-stop)<=0)
                pos = None
            else:
                pos['best'] = max(pos['best'],h[scan:z+1].max()) if s == 1 else min(pos['best'],close[j])
                pos['live'] = s*max(s*stop,s*tick(pos['best']-2*s*atr[j],s))
                reverse = sign[j] != s
        if (not pos or reverse) and j < len(d)-1:
            if pending and (j >= pending['signal']+3 or sign[j] != pending['side']):
                pending = None
            s = sign[j]
            if not s or pending:
                continue
            if sign[j-1] != s:
                kind = 'cross'
            elif not pos and s*(close[j]-edge[s][j]) > 0 and s*slope[j] > 0:
                kind = 'break10'
            else:
                continue
            t = round(high[j]+.01 if s == 1 else low[j]-.01,2)
            stop = (low[j] if s == 1 else high[j])-s*.1*atr[j]
            order = dict(signal=j,side=s,kind=kind,trigger=t,initial=stop)
            orders.append(order)
            if max(s*(t-stop),.75*atr[j]) <= 3*atr[j]:
                pending = order
    return completed, orders, int(pos is not None)


def parity(b, trades, orders, private_work, root):
    """Only use verified engine copies, mocked empty carry for execution comparison."""
    import importlib.util
    with tempfile.TemporaryDirectory(dir=root) as temp:
        base = Path(temp).resolve()/'work'
        for name, digest in [('ema-trailing-20261007/study.py', DATA), ('ema-asymmetric-20261007/asym.py', ENGINE)]:
            target = base/name
            target.parent.mkdir(parents=True)
            shutil.copyfile(pinned(private_work/name,digest),target)
        for name in ['excel-statistics-20261003/pullback_funding.json','ema-practical-20261007/funding_refresh.json']:
            path = base/name
            path.parent.mkdir()
            path.write_text('{"records":[]}')
        np.savez(base/'ema-trailing-20261007/bars.npz',
                 **{k:b[k].to_numpy(dtype='U10' if k in ('date','time') else float) for k in NAMES})
        spec = importlib.util.spec_from_file_location('reference585',target)
        mod = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = mod
        spec.loader.exec_module(mod)
        if Path(mod.old.__file__).resolve().parent != base/'ema-trailing-20261007':
            raise ValueError('wrong study import')
        x = mod.load_data(end=b.date.iloc[-1])
        cfg = mod.Config(lf=3,ls=38,sf=3,ss=38,le='break10',se='break10',lx='atr',sx='close_atr',
                         lk=2,sk=2,policy='skip_conflict',atr_kind='simple',side=0,cost=.025)
        ref, original, _ = mod.Engine(x).run(cfg)
        ref = [t for t in ref if t['reason'] != 'marked_end']
        if len(trades)!=len(ref) or len(orders)!=len(original):
            raise ValueError('different replay counts')
        for a,r in zip(trades,ref):
            if (a['reason']!=r['reason'] or a['kind']!=r['kind'] or a['signal']!=r['signal_i']
                    or a['stop']!=r['stop0'] or a['exit']!=r['legs'][0]['price']
                    or any(a[k]!=r[k] for k in ('entry','side','ei','xi'))):
                raise ValueError('execution mismatch')
        for a,r in zip(orders,original):
            if a['signal']!=r['i'] or any(a[k]!=r[k] for k in ('side','kind','trigger')):
                raise ValueError('order mismatch')
    return dict(orders=len(orders), closed=len(trades), engine=ENGINE, data=DATA, exact_execution=True)
