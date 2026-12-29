"""Paired probability scores. Train strictly before each approach, never on overlapping labels."""
import numpy as np
import pandas as pd
from candles595 import CONTEXT,SHAPE,RESPONSE,DIST,FLOW,CUTS
from source595 import save,windows

NA = np.nan


def interval(boot,g,key,unit,adjust=False):
    val,v,n = boot.draws(g,key,unit=unit)
    valid = v[np.isfinite(v)]
    p = [.025,.975]+([.0125,.9875] if adjust else [])
    ends = np.quantile(valid,p) if n>=2 and len(valid)>=.8*len(v) else [NA]*len(p)
    return dict(zip(['lo','hi','adj_lo','adj_hi'],ends))


def ci(boot,g,key,adjust=False):
    d = interval(boot,g,key,'block',adjust)
    e = interval(boot,g,key,'j',adjust)
    return dict(mean=g[key].mean(),median=g[key].median(),q25=g[key].quantile(.25),q75=g[key].quantile(.75),**d,**{'ep_'+k:v for k,v in e.items()})


def predict(x,y,point):
    if len(np.unique(y))!=2:
        return NA
    sd = x.std(axis=0)
    scale = np.where(sd>1e-12,sd,1.)
    X = np.column_stack([np.ones(len(x)),(x-x.mean(axis=0))/scale])
    coef = np.zeros(X.shape[1])
    h = np.eye(len(coef))
    h[0,0] = 0
    for _ in range(80):
        p = 1/(1+np.exp(-np.clip(X@coef,-35,35)))
        grad = X.T@(p-y)+h@coef
        step = np.linalg.solve((X.T*(p*(1-p)))@X+h,grad)
        coef -= step
        if abs(step).max()<1e-9:
            break
    else:
        raise ValueError('fit did not converge')
    z = np.r_[1.,(point-x.mean(axis=0))/scale]@coef
    return 1/(1+np.exp(-np.clip(z,-35,35)))


def forward(g,a,b):
    data = g.dropna(subset=sorted(set(a+b))).sort_values('B').copy()
    if not data.j.is_unique:
        raise ValueError('one row per independent episode required')
    y = data.y.to_numpy(float)
    ends = data.horizon.to_numpy()
    if (ends<0).any() or not set(y)<=set([0.,1.]):
        raise ValueError('ineligible target')
    X = [data[keys].to_numpy(float) for keys in [a,b]]
    result = []
    for i,start in enumerate(data.B):
        train = ends<start
        if train[i] or train[i:].any():
            raise ValueError('non-causal split')
        p,q = [predict(x[train],y[train],x[i]) for x in X]
        result.append([train.sum(),ends[train].max() if train.any() else -1,p,q])
    for key,values in zip(['train','last_label','base_p','plus_p'],np.asarray(result).reshape(-1,4).T):
        data[key] = values
    data['base_loss'] = (data.base_p-data.y)**2
    data['plus_loss'] = (data.plus_p-data.y)**2
    data['gain'] = data.base_loss-data.plus_loss
    return data


def designs(cut):
    b = CONTEXT+['rB']
    if cut=='M5':
        yield 'rejection',CONTEXT,b
    if cut in ['M15','H1']:
        yield 'aggregate',CONTEXT,CONTEXT+['rejection']
        yield 'same_time',CONTEXT+['r5'],CONTEXT+['rejection']
    if cut in ['P5','P15','P30','C']:
        yield 'reaction',b,b+['pull']
        b = b+['pull']
    if cut in ['M5','P5','P15','P30']:
        for name in FLOW:
            yield name,b,b+[name]


def scored(m,data,z,out):
    from uncertainty593 import Boot
    from compare593 import describe
    tables = {name:[] for name in ['funnel','shapes','bias','brier','effort','response']}
    logs = []
    for model,full in data.groupby('model'):
        boot = Boot(m,z[z.model==model])
        for cut in CUTS:
            raw = full[full.cut==cut]
            for window,g in windows(raw):
                if model!='V2' and window in ['upper','lower']:
                    continue
                tag = dict(model=model,cut=cut,window=window)
                a = g[g.available]
                y = g[g.eligible]
                left,right = y[y.y==1],y[y.y==0]
                ready = a[a.ready_before]
                tables['funnel'].append(dict(**tag,n=len(g),complete=len(a),missing=len(g)-len(a),
                    far=g.outcome.eq('far').sum(),escape=g.outcome.eq('escape').sum(),
                    timed=g.outcome.eq('none').sum(),gap=g.outcome.eq('gap').sum(),both=g.outcome.eq('both').sum(),
                    censored=g.outcome.eq('censored').sum(),hold=g.hold.sum(),known_hold=g.hold.count(),
                    elapsed=a.lag.median(),max_elapsed=a.lag.max(),median_source_sec=a.source_lag.median(),
                    already=a.resolved.sum(),target_before=a.resolved_target.sum(),stop_before=a.resolved_stop.sum(),
                    resolved_share=a.resolved.mean(),eligible=len(y),far_left=len(left),escape_left=len(right),
                    price_nominal=a.nominal_ready.eq(True).sum(),strict=y.same_clock.sum(),delayed=y.ready_before.sum(),
                    by_C=y.by_entry.sum(),C_by_cut=y.c_by.sum(),
                    timely=a.timely_source.sum(),late_resolution=a.late_resolution.sum(),
                    source_by_C=ready.source_by_entry.sum(),open_minutes=ready.open_lag.median(),
                    source_seconds=ready.source_lag.median(),
                    target_w=y.target_w.median(),stop_w=y.stop_w.median(),target_r=y.target_r.median(),
                    **{k:a[k].count() for k in FLOW}))
                if model=='V2':
                    keys = DIST+(['v15','v60','prior'] if cut=='A' else SHAPE+['r5']+RESPONSE+FLOW)
                    for key in keys:
                        tables['shapes'].append(dict(**tag,feature=key,**describe(left,key,'far'),
                            **describe(right,key,'escape'),**boot.contrast(left,right,key)))
                    if cut in ['M5','P5','P15','P30','C']:
                        for field in ['returned','inside_now','new_extreme','c_by']:
                            tables['response'].append(dict(**tag,field=field,far=len(left),escape=len(right),
                                **boot.contrast(left,right,field,'mean')))
                    if cut in ['M5','P5','P15','P30']:
                        for field in FLOW:
                            u,v = y[y[field].notna()],y[y[field].isna()]
                            tables['bias'].append(dict(**tag,field=field,known=len(u),missing=len(v),
                                upper=u.side.eq(1).mean(),upper_missing=v.side.eq(1).mean(),
                                **boot.contrast(u,v,'y','mean')))
                if cut=='P5':
                    tables['effort'].append(dict(**tag,**absorption(y,boot)))
            for name,a,b in designs(cut):
                primary = (cut,name) in [('M5','rejection'),('P5','delta')]
                if model!='V2' and not primary:
                    continue
                for clock in (['ideal','nominal','source'] if primary else
                              ['ideal','source'] if name in ['aggregate','same_time','reaction'] else ['ideal']):
                    flag = dict(ideal='eligible',nominal='same_clock',source='ready_before')[clock]
                    predictions = forward(raw[raw[flag]],a,b)
                    if len(predictions):
                        logs.append(predictions[['j','model','cut','B','train','last_label','base_p','plus_p','gain']].
                                    assign(comparison=name,clock=clock))
                    for window,g in windows(predictions):
                        if model!='V2' and window in ['upper','lower']:
                            continue
                        v = g[g.gain.notna()]
                        n1,n0 = int((v.y==1).sum()),int((v.y==0).sum())
                        before = v[v.source_by_entry if clock=='source' else v.by_entry]
                        effect = ci(boot,v,'gain',primary)
                        tables['brier'].append(dict(model=model,cut=cut,comparison=name,clock=clock,
                            window=window,primary=primary and model=='V2' and clock=='ideal' and window=='pool',
                            complete=len(g),available_far=g.y.eq(1).sum(),available_escape=g.y.eq(0).sum(),
                            scored=len(v),far=n1,escape=n0,rate=v.y.mean(),by_C=len(before),by_C_far=before.y.sum(),
                            by_C_base=before.base_loss.mean(),by_C_plus=before.plus_loss.mean(),by_C_gain=before.gain.mean(),
                            base=v.base_loss.mean(),plus=v.plus_loss.mean(),train_min=v.train.min(),
                            extra_far=max(0,30-n1),extra_escape=max(0,30-n0),**effect))
    for k,rows in tables.items():
        save(rows,out/(k+'.csv'))
    result = pd.DataFrame(tables['brier'])
    decisions = []
    for a in result[result.primary].itertuples():
        w = result[(result.model=='V2')&(result.clock=='ideal')&(result.comparison==a.comparison)&
                   (result.cut==a.cut)&result.window.isin(['early','late'])]
        sign = bool(len(w)==2 and w['mean'].gt(0).all())
        sufficient = min(a.far,a.escape)>=30
        passes = bool(sign and sufficient and min(a.adj_lo,a.ep_adj_lo)>0)
        status = 'NOT_ESTIMABLE' if not a.scored else 'INSUFFICIENT_EVIDENCE' if not sufficient else (
                 'DELIVERY_UNKNOWN' if passes else 'NOT_SUPPORTED')
        decisions.append(dict(test=a.comparison,cut=a.cut,scored=a.scored,far=a.far,escape=a.escape,
                            delta_brier=a.mean,stable=sign,delivery='unknown',verdict=status))
    save(decisions,out/'decisions.csv')
    return pd.concat(logs,ignore_index=True)


def absorption(x,boot):
    from uncertainty593 import one_to_one
    y = x[x.delta>=.20]
    candidates = [(abs(a.delta-b.delta),a.j,b.j) for a in y.itertuples() for b in y.itertuples()
                  if a.j<b.j and a.side==b.side and abs(a.delta-b.delta)<=.10+1e-9
                  and max(a.vol/b.vol,b.vol/a.vol)<=1.5 and abs(a.bodyB-b.bodyB)>1e-9]
    ref = y.set_index('j')
    points = []
    for i,j in one_to_one(candidates):
        a,b = sorted([ref.loc[i],ref.loc[j]],key=lambda q:q.bodyB)
        points.append([i,ref.loc[i,'block'],a.y,b.y,a.y-b.y])
    pairs = pd.DataFrame(points,columns=['j','block','small','large','diff'])
    return dict(eligible=len(x),known=x.delta.count(),strong=len(y),pairs=len(pairs),
                small=pairs.small.mean(),large=pairs.large.mean(),**ci(boot,pairs,'diff'))
