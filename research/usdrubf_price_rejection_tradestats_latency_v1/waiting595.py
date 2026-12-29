"""Counterfactual fills with the original absolute exit deadline. No new trade signal."""
import numpy as np
import pandas as pd

from source595 import save,windows
from latency595 import TIMES
from candles595 import contact_flow,interval,ready,next_open
from score595 import ci

NA = np.nan
COSTS = ['net','off','stress','tick']
FIXED = ['T'+str(t) for t in TIMES]+['M15','H1']
SCHEDULES = [('base','original')]+[(k,mode) for k in FIXED for mode in ['price','flow']]+[
    (k,'source') for k in ['C','T5','T15','T30','M15','H1']]+[('C','all_history'),('T15','continuous'),('T30','continuous')]


def timing(m,r,cut,mode):
    i = r.B
    if cut in ('M15','H1'):
        a = interval(m,r,cut)
        if a is None:
            return None
        first,last = a
        moment = m.ts[last]
    else:
        first = i
        minutes = 0 if cut=='C' else int(cut[1:])
        moment = m.ts[i]+np.timedelta64(minutes,'m')
        last = m.ts.searchsorted(moment,side='right')-1
    if r.C>=0:
        moment = max(moment,m.ts[r.C])
        last = max(last,r.C)
    if mode=='continuous' and interval(m,r,'P'+cut[1:]) is None:
        return None
    if mode in ('source','all_history'):
        start = 0 if mode=='all_history' else min(i-1,first)
        if cut.startswith('T') and interval(m,r,'P'+cut[1:]) is None:
            return None
        released = ready(m,start,last)
        return None if np.isnat(released) else max(moment,released)
    return moment


def missed(m,order,candidate,hit):
    """Only inspect bars before the candidate and the open itself, never its future range."""
    start = order['ei']
    deadline = order['plan']
    if candidate<start:
        raise ValueError('anticipatory fill')
    final = min(candidate,deadline,len(m.o)-1)
    for k in range(start,final+1):
        if m.unknown[k]>0:
            return 'gap'
        o = m.o[k]
        h,l = (o,o) if k in (candidate,deadline) else (m.h[k],m.l[k])
        why,_,_ = hit(o,h,l,order['position'],order['stop'],order['target'])
        if why!='none':
            return why
    if candidate>=deadline or candidate>=len(m.o):
        return 'expired'
    return ''


def reprice(m,order,entry,paths):
    # Changing only the entry cannot change the first subsequent exit on a
    # still-live path. Recheck the frozen exit with a fresh scan from entry.
    from execution589 import hit
    kmax = order['plan']
    side = order['position']
    for k in range(entry,kmax+1):
        why,value,at_open = hit(m.o[k],m.h[k],m.l[k],side,order['stop'],order['target'])
        if k==kmax and not at_open:
            why,value,at_open = 'time',m.o[k],True
        if why!='none':
            break
    if (k,value,at_open)!=(order['xi'],order['exit'],order['exit_open']):
        raise ValueError('exit changed on a live path')
    r = dict(order,ei=entry,price=m.o[entry])
    v = paths.payoff(m,r)
    return dict(net=v['net'],off=v['no_funding'],stress=v['stress'],tick=v['net']-.02/v['risk'],
                fixed_r=v['net']*v['risk']/order['risk'],risk=v['risk'],fund=v['funding_r'],
                movement=side*(r['price']-order['price'])/order['risk'],
                original_left=side*(order['target']-order['price'])/order['risk'],
                left=side*(order['target']-r['price'])/v['risk'],hours=v['hours'],
                outcome=why,entry=entry,delay=(m.bt[entry]-m.bt[order['ei']])/np.timedelta64(1,'m'),
                from_B=(m.bt[entry]-m.ts[order['touch']])/np.timedelta64(1,'m'))


def simulate(m,models,z,paths):
    from control593 import single
    from execution589 import hit
    rows = []
    for model,group in z[z.approach&z.scope.eq('inside')].groupby('model'):
        orders = {j:d for j,_,d,_,_ in single(m,models[model],paths)}
        for r in group.itertuples():
            order = orders[r.j]
            for cut,mode in SCHEDULES:
                if model!='V2' and cut not in ['base','T5','T15','T30','C']:
                    continue
                row = {k:getattr(r,k) for k in ['j','fold','model','block','side']}
                row.update(cut=cut,mode=mode,original=r.filled,base_net=r.net,base_off=r.no_funding,
                           base_stress=order['stress'] if r.filled else 0.,
                           base_tick=order['tick_net'] if r.filled else 0.,
                           net=0.,off=0.,stress=0.,tick=0.,fixed_r=0.,fund=0.,filled=False,
                           decision=NA,delta=False,oi=False,volume=False)
                time = m.ts[r.C] if mode=='original' and r.C>=0 else (
                    m.ts[r.B] if mode=='original' else timing(m,r,cut,mode))
                if time is not None:
                    info = contact_flow(m,r.B,time,r.side)
                    row.update({key:bool(np.isfinite(v)) for key,v in info.items()})
                if not r.filled:
                    row['reason'] = 'no_base'
                elif time is None:
                    row['reason'] = 'incomplete'
                else:
                    q = next_open(m,time)
                    row['decision'] = (time-m.ts[r.B])/np.timedelta64(1,'m')
                    reason = '' if mode=='original' else missed(m,order,q,hit)
                    # Availability after expiry never counts as usable.
                    if q>=order['plan']:
                        row.update(delta=False,oi=False,volume=False)
                    if mode=='flow' and not reason and not row['delta']:
                        reason = 'no_delta'
                    if reason:
                        row['reason'] = reason
                    else:
                        row.update(reprice(m,order,q,paths))
                        row.update(filled=True,reason='filled',uncertain=order['uncertain'])
                        if mode=='original':
                            np.testing.assert_allclose([row[k] for k in COSTS],
                                [row['base_'+k] for k in COSTS],equal_nan=True)
                rows.append(row)
    return pd.DataFrame(rows)


def summarize(m,z,t,out):
    from uncertainty593 import Boot
    results,effects = [],[]
    for model,data in t.groupby('model'):
        boot = Boot(m,z[z.model==model])
        for (cut,mode),g in data.groupby(['cut','mode']):
            for window,x in windows(g):
                if window in ['upper','lower'] or (model!='V2' and window!='pool'):
                    continue
                tag = dict(model=model,cut=cut,mode=mode,window=window)
                base = x[x.original]
                y = x[x.filled]
                valid = x[x.net.notna()&x.base_net.notna()].copy()
                shared = valid[valid.filled]
                metrics = dict(n=len(x),reference=len(base),filled=len(y),kept=len(shared),
                    missing_rate=y.net.isna().sum(),pair_n=len(valid),paired_sum=valid.net.sum(),
                    base_sum=valid.base_net.sum(),net=y.net.sum(),off=y.off.sum(),
                    net_per_fill=y.net.mean(),off_per_fill=y.off.mean(),funding=y.fund.sum(),
                    stress=y.stress.sum(),tick=y.tick.sum(),fixed_r=y.fixed_r.sum(),
                    wait=y.delay.median(),from_B=y.from_B.median(),delayed=(y.delay>0).sum(),
                    left=y.left.median(),risk=y.risk.median(),prior_left=y.original_left.median(),
                    lost_move=y.movement.median(),move_q25=y.movement.quantile(.25),move_q75=y.movement.quantile(.75),
                    uncertain=x.loc[x.filled,'uncertain'].eq(True).sum(),
                    delta=base.delta.sum(),oi=base.oi.sum(),volume=base.volume.sum(),
                    **{k:base.reason.eq(k).sum() for k in
                       ['target','stop','both','expired','gap','no_delta','incomplete']})
                if mode=='flow':
                    prices = data[(data.cut==cut)&(data['mode']=='price')].set_index('j')
                    same = prices.loc[y.j]
                    if not same.filled.all():
                        raise ValueError('flow cohort')
                    np.testing.assert_allclose(same.net,y.net,equal_nan=True)
                    metrics.update(matched_price= same.net.sum(),matched_price_off=same.off.sum())
                results.append(dict(**tag,**metrics))
                for key in COSTS:
                    v = x[x[key].notna()&x['base_'+key].notna()].copy()
                    v['gain'] = v[key]-v['base_'+key]
                    live = v[v.filled]
                    late = v[~v.filled & v.reason.ne('no_delta')]
                    lost = v[v.reason.eq('no_delta')]
                    np.testing.assert_allclose(live.gain.sum()+late.gain.sum()+lost.gain.sum(),v.gain.sum(),atol=1e-10)
                    fills = ci(boot,live,'gain')
                    effects.append(dict(**tag,measure=key,n=len(v),reference=v['base_'+key].sum(),
                        result=v[key].sum(),per_event=v[key].mean(),per_execution=live[key].mean(),
                        paired_fills=len(live),base_on_fills=live['base_'+key].mean(),
                        **{'fill_'+k:x for k,x in fills.items()},kept_change=live.gain.sum(),missed=late.gain.sum(),unavailable=lost.gain.sum(),
                        **ci(boot,v,'gain')))
    save(results,out/'waiting.csv')
    save(effects,out/'paired.csv')
