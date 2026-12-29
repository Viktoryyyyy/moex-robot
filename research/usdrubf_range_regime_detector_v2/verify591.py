"""Rebuild D1, states, events and orders on physically truncated data."""
import numpy as np
import pandas as pd

from bridge591 import market
from detector591 import replay
from execution591 import replay_trades
from quality591 import collect

CUTS = ['2024-01-01','2025-01-01','2026-01-01','2026-07-01','2026-10-01','2026-11-17','2026-12-28']


def equal(before,after,cols):
    pd.testing.assert_frame_equal(before[cols].reset_index(drop=True),after[cols].reset_index(drop=True),
                                  check_dtype=False,atol=1e-10,rtol=1e-10)


def prefixes(m,h,inputs,paths,models,t):
    full = collect(m,models)[0]
    rows = []
    for cutoff in CUTS:
        b = m.b[m.b.date<cutoff].copy()
        d,_ = inputs.aggregate(b)
        pre = market(b,d,h[h.tradedate<cutoff].copy(),paths)
        variants = replay(pre)
        n = len(b)
        count = events = 0
        for key,old in variants.items():
            now = models[key]
            for state in ['active','wait','states']:
                actual = old[state]
                np.testing.assert_array_equal(actual,now[state][:len(actual)])
            a = pd.DataFrame(old['maps'])
            z = pd.DataFrame(now['maps'])
            equal(a,z[z.j<len(d)],['episode','version','asof','L','C','U','band','W','wa','er',
                                   'overlap','profile_inside','profile_edge','first','delay'])
            if old['events']!=[v for v in now['events'] if v['i']<n]:
                raise ValueError('event history changed '+key)
            events += len(old['events'])
            count += len(a)
        x = collect(pre,variants)[0]
        equal(x[x.scope=='inside'],full[(full.scope=='inside')&(full.j+full.horizon<=len(d))],
              ['model','j','horizon','outcome','clean','at','mid','far','half','outer'])
        _,orders = replay_trades(pre,variants,paths)
        # Future versions may change episode eligibility. Compare decisions, not
        # ex-post labels, and leave the final twelve bars for the adverse tag.
        keys = ['model','book','episode','version','j','si','rule','horizon','number','position',
                'target','stop','remaining','panel']
        equal(orders,t[t.si<n],keys)
        done = orders[orders.plan<n-12]
        equal(done,t[t.plan<n-12],keys+['ei','xi','price','exit','status','mae','mfe','adverse',
                                        'net','stress','funding_r','tick_net'])
        rows.append(dict(cut_exclusive=cutoff,bars=n,days=len(d),trajectories=len(variants),
                         versions=count,transitions=events,orders=len(orders),complete=len(done),identical=True))
    return rows
