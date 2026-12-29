"""Run after the pinned reconstruction. None of these checks need an HTTP client."""
import numpy as np
import pandas as pd
from source595 import save,windows
from candles595 import snapshot,CUTS
from score595 import designs,forward


def audit(m,z,data,logs,t,out):
    from audit593 import sliced,CUTS as DATES
    rows = []
    for model,group in z.groupby('model'):
        for window,g in windows(group)[:4]:
            a = g[g.approach]
            rows.append(dict(model=model,window=window,episodes=len(g),absent=(~g.approach).sum(),
                contacts=len(a),inside=a.scope.eq('inside').sum(),C=a.signal.sum(),filled=a.filled.sum(),
                holds=a.hold.sum(),known=a.hold.count(),after=a.hold_later.sum(),
                **{'hold_'+k:a.loc[a.outcome==k,'hold'].sum() for k in ('far','escape','none')}))
    save(rows,out/'cohort.csv')
    if not logs.last_label.lt(logs.B).all() or (logs.train<0).any():
        raise ValueError('horizon overlap')
    if not t[t.filled].original.all() or (t.delay<0).any() or t[t.filled].left.le(0).any():
        raise ValueError('invalid waiting path')
    rows = []
    for year,g in m.b.groupby(m.b.date.str[:4]):
        rows.append(dict(year=year,n=len(g),zero_vol=(m.vol[g.index]<=0).sum(),
                         bad_delta=(~g.delta_ok).sum(),bad_oi=(~g.oi_ok).sum()))
    save(rows,out/'quality.csv')
    # Drop every price, flow, and release record after the nominal observation.
    # Future opens are deliberately not known on this prefix.
    events = {(r.model,r.j):r for r in z.itertuples()}
    counts = []
    for cut in CUTS:
        obs = data[data.available&data.cut.eq(cut)]
        for row in obs.itertuples():
            r = events[row.model,row.j]
            k = int(row.k)
            prefix = sliced(m,k)
            if cut=='A':
                prefix.ts = np.append(prefix.ts,m.ts[r.B])
            got = snapshot(prefix,r,cut)
            if got.pop('source_open')!=k+1:
                raise ValueError('unexpected future open')
            np.testing.assert_allclose(list(got.values()),[getattr(row,f) for f in got],
                                       rtol=0,atol=1e-10,equal_nan=True)
        counts.append(dict(cut=cut,observations=len(obs),identical=True))
    save(counts,out/'intraday.csv')
    # Refit every design at dated cuts on the fully resolved prefixes.
    # #594 also reconstructs the upstream maps, contacts and labels at these cuts.
    counts = []
    for day in DATES:
        end = m.ts.searchsorted(np.datetime64(day))
        previous = data[data.horizon.between(0,end-1)]
        total,scored = 0,0
        for (model,cut,name,clock),ref in logs.groupby(['model','cut','comparison','clock']):
            _,a,b = next(d for d in designs(cut) if d[0]==name)
            key = dict(ideal='eligible',nominal='same_clock',source='ready_before')[clock]
            x = previous[previous.model.eq(model)&previous.cut.eq(cut)&previous[key]]
            pred = forward(x,a,b)
            old = ref[ref.j.isin(x.j)]
            keys = ['j','B','train','last_label','base_p','plus_p','gain']
            np.testing.assert_allclose(pred[keys].to_numpy(float),old[keys].to_numpy(float),
                                       rtol=0,atol=1e-10,equal_nan=True)
            total += len(pred)
            scored += pred.gain.count()
        counts.append(dict(before=day,bars=end,rows=total,scored=scored,identical=True))
    save(counts,out/'prefix.csv')
