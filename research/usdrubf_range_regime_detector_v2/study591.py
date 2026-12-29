"""Trading replay, conditional on the pre-published, checksummed detector."""
from pathlib import Path
import sys
import numpy as np
import pandas as pd

from bridge591 import load,market,save,digest,OOS
from detector591 import replay
from execution591 import replay_trades
from metrics591 import stage


def validate(m,models,orders,history):
    from replay589 import funding_check
    for r in orders[orders.status=='filled'].itertuples():
        if r.price!=m.o[int(r.ei)]:
            raise ValueError('entry')
        if r.rule!='break':
            if not models[r.model]['active'][r.si]:
                raise ValueError('inactive entry')
            if r.si+1<len(m.o) and models[r.model]['wait'][r.si+1]:
                raise ValueError('pending after signal')
        entry,exit_time = np.datetime64(r.entry_at),np.datetime64(r.exit_at)
        amount,k,n = funding_check(history,entry,exit_time,r.position)
        if (r.missing,r.charges)!=(k,n):
            raise ValueError('clearings')
        gross = (r.exit-r.price)*r.position
        np.testing.assert_allclose([r.net,r.stress,r.tick_net,r.no_funding],
            [(gross+amount-fee)/r.risk for fee in [.05,.10,.07]]+[(gross-.05)/r.risk],atol=1e-10)
    original = orders[(orders.model=='V1')&(orders.panel=='main')&(orders.scope=='inside')&
                      orders.fold.isin(OOS)&(orders.book=='once')&(orders.rule=='edge')]
    if len(original)!=13 or abs(original.net.sum()-6.54201623)>1e-7:
        raise ValueError('V1 execution mismatch')


def run(args,verify=False):
    b,d,h,centers,paths,frozen = load(*args)
    private,out = args[-2:]
    m = market(b,d,h,paths)
    models = replay(m)
    maps = [q for u in models.values() for q in u['maps']]
    frame = pd.DataFrame(maps)
    frame['end_fold'] = m.fold[frame.end]
    save(frame,private/'replayed.csv')
    frozen_csv = Path(__file__).with_name('results')/'frozen.csv'
    hashes = pd.read_csv(frozen_csv).set_index('name').sha256
    if digest(private/'replayed.csv')!=hashes['maps']:
        raise ValueError('maps changed after freeze')
    ep,t = replay_trades(m,models,paths)
    validate(m,models,t,h)
    ema = paths.ema_reference(m,frozen)
    stage(m,ep,t,ema,out)
    from findings591 import supplement
    supplement(m,ep,t,out)
    audit = []
    for name,data in [('orders',t),('episodes',ep),('ema',ema)]:
        file = private/(name+'.csv')
        save(data,file)
        audit.append(dict(name=name,rows=len(data),sha256=digest(file)))
    save(audit,out/'trade_audit.csv')
    if verify:
        from verify591 import prefixes
        inputs,_ = centers.pin(args[1])
        save(prefixes(m,h,inputs,paths,models,t),out/'prefix.csv')


if __name__=='__main__':
    run(list(map(Path,sys.argv[1:7])),verify='--verify' in sys.argv[7:])
