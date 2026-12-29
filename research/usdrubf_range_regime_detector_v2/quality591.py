"""Stage 2. Only structural outcomes. No trades."""
from pathlib import Path
import sys
import numpy as np
import pandas as pd

from bridge591 import load,market,save,split,CASES,OOS,digest
from blocks591 import Blocks
from detector591 import MODELS,replay,similar
from paths591 import path,exits,ordering,first_hit,fields

STEPS = [('Wait','V1'),('Roll','Wait'),('V2','Roll'),('V2','V1'),
         *[(k,'V2') for k in ['N5','N20','Pivot','M5','H4','D1','Channel']]]


def controls(m,models):
    from detector589 import run_detector
    old = run_detector(m)[0]
    fields = ['j','L','U','last','end']
    baseline = old[old.model=='N10'][fields].reset_index(drop=True)
    pd.testing.assert_frame_equal(pd.DataFrame(models['V1']['maps'])[fields],baseline,check_dtype=False)
    if len(baseline)!=51:
        raise ValueError('V1')


def collect(m,models):
    paths,attempts,actual = [],[],[]
    for name,u in models.items():
        for q in u['maps']:
            paths.extend(path(m,q,h) for h in [1,3,5])
            if q['version']!=1:
                continue
            if name=='V2':
                attempts.extend(exits(m,q))
            i = q['last']
            end = q['end']+2
            if (q['reason']!='exit' or end>=m.n or m.fold[end]!=q['fold']):
                continue
            s = q['exit_side']
            goal = (q['U'] if s>0 else q['L'])+s*.5*q['W']
            late = first_hit(m,s,goal,q['exit_start'],i+1)>=0
            hit,_,_ = ordering(m,i+1,m.last[end]+1,s,q['C'],goal,q['first'])
            conditional = 'gap' if q['path_gap'] else 'late' if late else hit
            v = fields(m,i,MODELS[name].rule)
            v['delta'] *= s
            actual.append(dict(model=name,j=q['j'],fold=q['fold'],block=q['block'],outcome=conditional,
                               lag=i-q['exit_start']+1,**v))
    x = pd.DataFrame(paths)
    x['success'] = x.outcome.eq('far').astype(int)
    x['worst'] = x.outcome.eq('escape').astype(int)
    return x,pd.DataFrame(attempts),pd.DataFrame(actual)


def overview(m,models,out):
    rows = []
    for name,u in models.items():
        g = pd.DataFrame(u['maps'])
        for p,y in split(g):
            dates = np.isin(m.fold,OOS if p=='OOS' else [p])
            mask = dates[m.day]
            trend = mask&(u['er'][m.day]>=.60)
            rest = mask&(u['er'][m.day]<.60)
            live = u['active']&~u['wait']
            complete = y[(y.fold==m.fold[y.end])&(y.reason!='partial')]
            rows.append(dict(model=name,period=p,dates=dates.sum(),bars=mask.sum(),
                             maps=len(y),episodes=(y.version==1).sum(),revisions=(y.version>1).sum(),
                             active=live[mask].mean(),total=u['active'][mask].mean(),wait=u['wait'][mask].mean(),
                             trend_active=live[trend].mean() if trend.any() else None,
                             other_active=live[rest].mean() if rest.any() else None,
                             trend_bars=trend.sum(),width_atr=y.wa.median(),lag=y.delay.median(),
                             lag90=y.delay.quantile(.9),life_bars=complete.bars.median(),
                             life_dates=complete.duration.median(),inside_vol=y.profile_inside.mean(),
                             edge_vol=y.profile_edge.mean(),complete=len(complete),
                             **{k:(complete.reason==k).sum() for k in ['exit','timeout','age','regime']}))
    frame = pd.DataFrame(rows)
    save(frame,out/'coverage.csv')
    return frame


def coverage_delta(m,models,boot,out):
    # The estimand is observed calendar coverage. Each map contributes its
    # entire in-window bar count to the block of its original episode.
    rows = []
    for period in ['dev','valid','2025','26H1','26Q3','final','OOS']:
        folds = OOS if period=='OOS' else [period]
        days = np.isin(m.fold,folds)
        denominator = int(days[m.day].sum())
        exposure = {}
        for model,u in models.items():
            counts = {}
            for q in u['maps']:
                k = np.arange(q['first'],q['last']+1)
                amount = (days[m.day[k]]&~u['wait'][k]).sum()
                if amount:
                    b = q['block']
                    counts[b] = counts.get(b,0)+amount
            draws = sum((boot.w[b]*v for b,v in counts.items()),np.zeros(19999))
            exposure[model] = (sum(counts.values())/denominator,draws/denominator,len(counts))
        for left,right in STEPS:
            a,x,k = exposure[left]
            b,y,l = exposure[right]
            rows.append(dict(period=period,model=left,base=right,
                             **boot.bounds('change',a-b,x-y,min(k,l))))
    save(rows,out/'coverage_change.csv')


def summary(x,out,boot):
    pops,comparisons,trend = [],[],[]
    for p,g in split(x[x.scope=='inside']):
        for h in [1,3,5]:
            groups = {}
            for model in MODELS:
                y = g[(g.model==model)&(g.horizon==h)]
                a = y[y.version==1]
                b = a[a.outcome!='absent']
                groups[model] = b
                clean = b[b.clean]
                u = b.outcome.isin(['gap','both'])
                pops.append(dict(period=p,h=h,model=model,versions=len(y),
                                 all_approaches=(y.outcome!='absent').sum(),all_success=y.success.sum(),
                                 episodes=len(a),held=int(a.held.astype(bool).sum()),inside=a.inside.mean(),
                                 any_half=int(a.beyond_half.astype(bool).sum()),approaches=len(b),center=(b.mid>=0).sum(),
                                 touched_far=(b.far>=0).sum(),out_half=(b.half>=0).sum(),
                                 far=b.success.sum(),escape=b.worst.sum(),none=(b.outcome=='none').sum(),
                                 gap=(b.outcome=='gap').sum(),both=(b.outcome=='both').sum(),
                                 upper=(b.success+u).mean(),clean_n=len(clean),clean_success=clean.success.sum(),
                                 mid_bars=b.mid_bars.median(),far_bars=b.far_bars.median(),
                                 outer_bars=b.outer_bars.median(),half_bars=b.half_bars.median(),
                                 **boot.mean(b,'success','p'),**boot.mean(clean,'success','clean_p')))
                if h==3:
                    for value in (True,False):
                        v = b[b.trend==value]
                        trend.append(dict(period=p,model=model,trend=value,n=len(v),far=v.success.sum(),
                                          **boot.mean(v,'success','p')))
            for left,right in STEPS:
                a,b = groups[left],groups[right]
                comparisons.append(dict(period=p,h=h,model=left,base=right,
                                        **boot.diff(a,b,'success')))
    save(pops,out/'quality.csv')
    save(comparisons,out/'changes.csv')
    save(trend,out/'trend.csv')
    return pd.DataFrame(pops),pd.DataFrame(comparisons)


def paired_maps(r,x,boot,out):
    rows = []
    for p,g in split(r[(r.version==1)&(r.fold==r.end_fold)&(r.reason!='partial')]):
        a = g[g.model=='V1'].to_dict('records')
        b = g[g.model=='V2'].to_dict('records')
        common = []
        left = []
        for q in a:
            options = [z for z in b if z['fold']==q['fold'] and
                       max(z['j']-10,q['j']-10)<=min(z['end'],q['end']) and
                       similar(q,z,10)]
            if not options:
                left.append(q['j'])
                continue
            z = min(options,key=lambda v:(abs(v['j']-q['j']),v['j']))
            b.remove(z)
            common.append((q['j'],z['j']))
        counts = [('V1','common',[l for l,_ in common]),('V2','common',[z for _,z in common]),
                  ('V1','lost',left),('V2','added',[z['j'] for z in b])]
        for name,label,js in counts:
            a = x[(x.model==name)&(x.horizon==3)&x.j.isin(js)&(x.scope=='inside')&(x.outcome!='absent')]
            rows.append(dict(period=p,model=name,category=label,n=len(js),exact=sum(l==z for l,z in common),
                             approaches=len(a),success=a.success.sum(),**boot.mean(a,'success','p')))
    save(rows,out/'matches.csv')


def exit_summary(t,a,boot,out):
    rows,changes,real,features = [],[],[],[]
    for p,g in split(t):
        for rule in ['M5','H1','H4','D1']:
            y = g[g.rule==rule]
            ok = y[y.confirm>=0]
            rows.append(dict(period=p,rule=rule,n=len(y),confirmed=len(ok),late=y.late.sum(),
                             late_confirmed=ok.late.sum(),errors=y.error.sum(),unknown=y.unknown.sum(),
                             conditional=ok.error.mean(),lag=ok.lag.median(),depth=ok.depth.median(),
                             **boot.mean(y,'loss','loss')))
            if rule!='M5':
                base = g[g.rule=='M5']
                changes.append(dict(period=p,rule=rule,**boot.diff(base,y,'loss')))
    for p,g in split(a):
        for model in MODELS:
            y = g[g.model==model]
            real.append(dict(period=p,model=model,n=len(y),late=(y.outcome=='late').sum(),
                             back=(y.outcome=='far').sum(),continued=(y.outcome=='escape').sum(),
                             neither=(y.outcome=='none').sum(),unknown=y.outcome.isin(['gap','both']).sum(),
                             lag=y.lag.median()))
            if model!='V2':
                continue
            for k in ['volume','delta','oi']:
                v = y[y[k].notna()&~y.outcome.isin(['gap','both','late'])].copy()
                v['back'] = v.outcome.eq('far').astype(float)
                test = v[k]>(1 if k=='volume' else 0)
                features.append(dict(period=p,field=k,known=y[k].notna().sum(),**boot.diff(v[test],v[~test],'back')))
    save(rows,out/'confirmation.csv')
    save(changes,out/'exit_effect.csv')
    save(real,out/'actual_exits.csv')
    save(features,out/'fields.csv')
    return pd.DataFrame(changes)


def cases(m,models,out):
    x = models['V2']
    rows = []
    manual = np.zeros(m.n,bool)
    for l,u in CASES:
        manual |= (m.dates>='2026-'+l)&(m.dates<='2026-'+u)
    for a,z in CASES+[('outside','')]:
        days = ((m.dates>='2026-'+a)&(m.dates<='2026-'+z) if z else
                (m.dates>='2026')&~manual)
        bars = days[m.day]
        events = [e for e in x['events'] if bars[e['i']]]
        active = bars&x['active']
        state = np.asarray(x['states'])[days]
        dates = np.unique(m.day[active])
        rows.append(dict(case=a,days=days.sum(),starts=(state=='start').sum(),visible=len(dates),
                         lag=dates[0]-np.flatnonzero(days)[0] if len(dates) else None,
                         old=models['V1']['active'][bars].mean(),total=active.sum()/bars.sum(),
                         wait=x['wait'][bars].mean(),live=(active&~x['wait']).sum()/bars.sum(),
                         **{k:sum(e['kind']==k for e in events) for k in ('attempt','return','exit')},
                         **{k:(state==k).sum() for k in ('efficiency','overlap','drift','blocked',
                                                        'coverage','width','tests','unknown','warm','narrow')}))
    save(rows,out/'cases.csv')


def checks(cov,qual,changes,confirm,out):
    x = cov[cov.period=='OOS'].set_index('model')
    q = qual[(qual.period=='OOS')&(qual.h==3)].set_index('model')
    c = changes[(changes.period=='OOS')&(changes.model=='V2')&(changes.base=='V1')&(changes.h==3)].iloc[0]
    e = confirm[(confirm.period=='OOS')&(confirm.rule=='H1')].iloc[0]
    guard = (x.loc['V1','active']<x.loc['V2','active']<=.60 and x.loc['V2','lag']<=2 and
             x.loc['V2','width_atr']<=2.5 and x.loc['V2','trend_active']<x.loc['V2','other_active'] and
             q.loc['V2','escape']/q.loc['V2','approaches']<=q.loc['V1','escape']/q.loc['V1','approaches'])
    rows = []
    for label,row,gate in [('recognition',c,guard),('exit',e,True)]:
        decision = ('INSUFFICIENT_EVIDENCE' if min(row.n1,row.n0)<30 else
                    'IMPROVED' if gate and row.diff_adj_lo>0 else 'NOT_PROVEN')
        rows.append(dict(effect=label,guard=gate,decision=decision,
                         **{k:row[k] for k in ['n1','n0','diff','diff_lo','diff_hi','diff_adj_lo','diff_adj_hi']}))
    save(rows,out/'detector_decisions.csv')


def start(args):
    b,d,h,c,paths,frozen = load(*args)
    private,out = args[-2:]
    m = market(b,d,h,paths)
    models = replay(m)
    controls(m,models)
    r = pd.DataFrame([q for u in models.values() for q in u['maps']])
    r['end_fold'] = m.fold[r.end]
    x,t,a = collect(m,models)
    er = models['V2']['er'][x.j]
    x['trend'] = np.where(np.isfinite(er),(er>=.60).astype(float),np.nan)
    boot = Blocks(m)
    cov = overview(m,models,out)
    coverage_delta(m,models,boot,out)
    qual,change = summary(x,out,boot)
    paired_maps(r,x,boot,out)
    confirm = exit_summary(t,a,boot,out)
    checks(cov,qual,change,confirm,out)
    cases(m,models,out)
    from charts591 import draw
    draw(m,models,x,out)
    events = [q for u in models.values() for q in u['events']]
    logs = []
    for label,data in [('maps',r),('paths',x),('attempts',t),('actual',a),('states',events)]:
        fn = private/(label+'.csv')
        save(data,fn)
        logs.append(dict(name=label,sha256=digest(fn)))
    save(logs,out/'frozen.csv')
    return m,models,x


if __name__=='__main__':
    start(list(map(Path,sys.argv[1:])))
