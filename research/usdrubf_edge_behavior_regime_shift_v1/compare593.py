"""Descriptive and pre-specified contrasts. H1 events can overlap either outcome."""
import numpy as np
import pandas as pd
from control593 import save,OOS
from event593 import FEATURES
from uncertainty593 import Boot,effort,brier_scores,bounds

PRIMARY = ['v15','rejection','flow']
SCENARIOS = ['far','escape','none','gap','both','censored']


def windows(df):
    x = df[df.fold!='final']
    return [('pool',x),('early',x[~x.fold.isin(OOS)]),('late',x[x.fold.isin(OOS)]),
            ('final',df[df.fold=='final']),('upper',x[x.side==1]),('lower',x[x.side==-1])]


def describe(g,key,prefix):
    a = g[key].dropna()
    v = np.quantile(a,[.25,.5,.75]) if len(a) else [np.nan]*3
    return {prefix+'_'+k:z for k,z in zip(['base','n','q25','median','q75'],[len(g),len(a),*v])}


def features(g,boot,window):
    out = []
    for cut,names in FEATURES.items():
        risk = g[g['use'+cut]]
        a,b = risk[risk.y==1],risk[risk.y==0]
        h = g[(g.hold==1)&(g[cut]>=0)&(g.decision>g[cut])&
              (g.y.isna()|(g.when>g[cut]))]
        for key in names:
            row = dict(window=window,cut=cut,feature=key,**describe(a,key,'far'),
                       **describe(b,key,'escape'),**describe(h,key,'hold'))
            row.update(boot.contrast(a,b,key,primary=key in PRIMARY))
            out.append(row)
    return out


def binary_estimates(g,boot,window):
    rows = []
    for cut,key in [('A','v15'),('B','rejection')]:
        x = g[g['use'+cut]].dropna(subset=[key])
        a,b = x[x.y==1],x[x.y==0]
        rows.append(dict(feature=key,n=len(x),n1=len(a),n0=len(b),
                         **boot.contrast(a,b,key,primary=True)))
    n,pairs = effort(g[g.useB])
    row = boot.mean(pairs,'gain',True)
    _,draws,k = boot.draws(pairs,'gain',unit='j')
    ci = bounds(draws,k)
    rows.append(dict(feature='flow',n=n,n1=len(pairs),n0=len(pairs),left=pairs.less.mean(),
                     right=pairs.more.mean(),ep_lo=ci['lo'],ep_hi=ci['hi'],**row))
    for r in rows:
        r.update(window=window,model=g.model.iloc[0] if len(g) else 'empty')
    return rows


def value_added(g,boot,window):
    price = ['v15','rejection','settle']
    rows = []
    for name in ['B_volume','B_delta','B_oi']:
        complete = g[g.useB].dropna(subset=price+[name]).copy()
        complete['base'] = brier_scores(complete,price)
        complete['plus'] = brier_scores(complete,price+[name])
        scored = complete.dropna(subset=['base','plus']).copy()
        scored['gain'] = scored.base-scored.plus
        rows.append(dict(window=window,feature=name,available=len(complete),scored=len(scored),
                         far=(scored.y==1).sum(),escape=(scored.y==0).sum(),
                         price=scored.base.mean(),augmented=scored.plus.mean(),**boot.mean(scored,'gain')))
    return rows


def summarize(g,label):
    yield dict(group=label,n=len(g),**{k:(g.outcome==k).sum() for k in SCENARIOS},
               signal=g.signal.sum(),filled=g.filled.sum(),unknown_net=(g.filled&g.net.isna()).sum(),
               net=g.net.sum(min_count=1),no_funding=g.no_funding.sum(min_count=1),
               stop=g.execution.isin(['stop','both']).sum(),target=(g.execution=='target').sum(),
               timed=(g.execution=='time').sum(),clean_paths=g.hold.count(),
               **{k:g[k].sum(min_count=1) for k in ['hold','false_exit','mid_only','half_before',
                                                    'half_after','hold_later','stop_hit']},
               fresh_half=((g.half_after==1)&(g.half_before==0)).sum(),
               returned=g.return_min.count(),return_min=g.return_min.median(),
               **{k:g[k].median() for k in ['x15','x30','x60','move15','move30','move60']},
               **{k+'_n':g[k].count() for k in ['x15','x30','x60']})


def cuts_and_groups(x,window):
    rows,counts = [],[]
    for cut in FEATURES:
        g = x[x[cut]>=0]
        for key in SCENARIOS:
            y = g[g.outcome==key]
            counts.append(dict(window=window,cut=cut,outcome=key,n=(x.outcome==key).sum(),
                               available=len(y),resolved=((y.when>=0)&(y.when<=y[cut])).sum(),
                               used=y['use'+cut].sum(),same_bar=y[cut].eq(y.when).sum(),
                               current=y[cut+'_live'].sum(),lagged=y[cut+'_lagged'].sum(),
                               **{k:y[cut+'_'+k].count() for k in ['volume','delta','oi']}))
    groups = [('all',x),('signal',x[x.signal]),('no_signal',x[~x.signal]),
              ('known',x[x.y.notna()]),('hold',x[x.hold==1]),('no_hold',x[x.hold==0]),
              ('filled',x[x.filled]),('inside_B',x[x.outside==0]),('outside_B',x[x.outside==1])]
    for name in ['outcome','shape','execution','eligibility']:
        groups.extend((name+'_'+str(k),v) for k,v in x.groupby(name))
    for key in SCENARIOS:
        z = x[x.outcome==key]
        groups.extend([('filled_'+key,z[z.filled]),('no_signal_'+key,z[~z.signal])])
    for label,g in groups:
        if len(g):
            rows.extend(dict(row,window=window) for row in summarize(g,label))
    return rows,counts


def compare(m,z,out):
    tables = {k:[] for k in ['features','scenarios','timing','increment','primary','diagnostic']}
    for name,data in z.groupby('model'):
        boot = Boot(m,data)
        for window,g in windows(data):
            g = g[g.approach]
            tables['primary'].extend(dict(r,model=name) for r in binary_estimates(g,boot,window))
            if name!='V2':
                continue
            tables['features'].extend(features(g,boot,window))
            rows,counts = cuts_and_groups(g,window)
            tables['scenarios'].extend(rows)
            tables['timing'].extend(counts)
            tables['increment'].extend(value_added(g,boot,window))
            for key in ['return_min','x15','x30','x60','move15','move30','move60']:
                a,b = g[g.y==1],g[g.y==0]
                tables['diagnostic'].append(dict(window=window,feature=key,
                    **describe(a,key,'far'),**describe(b,key,'escape'),**boot.contrast(a,b,key)))
    for k,v in tables.items():
        save(v,out/(k+'.csv'))
    result = []
    p = pd.DataFrame(tables['primary'])
    for key,direction in zip(PRIMARY,[-1,1,1]):
        g = p[(p.model=='V2')&(p.feature==key)].set_index('window')
        both = g.loc[['early','late']]
        a = g.loc['pool']
        stable = (both['diff']*direction>0).all()
        adequate = min(a.n1,a.n0)>=30
        positive = a.adj_hi<0 if direction<0 else a.adj_lo>0
        hint = (a.hi<0 if direction<0 else a.lo>0) and stable and both[['n0','n1']].min().min()>=5
        verdict = ('INSUFFICIENT_EVIDENCE' if not adequate else
                   'SUPPORTED' if positive and stable else 'NOT_PROVEN')
        result.append(dict(feature=key,verdict=verdict,direction_stable=stable,
                           independent_test=bool(hint and not any(r['independent_test'] for r in result))))
    save(result,out/'decisions.csv')
