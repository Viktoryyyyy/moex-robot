"""Prespecified panels. Empty groups are explicit, missing funding never earns zero."""
from pathlib import Path
import sys
import numpy as np
import pandas as pd
from centers587 import PERIODS, MAIN, OOS, load, build, write, sha, REF
from paths587 import HORIZONS, Market, collect, ema_reference

DRAWS = 19999
PANELS = (*PERIODS,'OOS','all')
GROUPS = ('all','stable','following','opposite')


def select(df,period):
    if period=='all':
        return df.loc[df.scope!='partial']
    return df.loc[df.scope.eq('inside') & df.fold.isin(OOS if period=='OOS' else [period])]


class Blocks:
    """Calendar blocks include dates without events. Resample separately within folds."""
    def __init__(self,m,period):
        rng = np.random.default_rng(587)
        weights,labels = [],[]
        for f in PERIODS if period=='all' else OOS if period=='OOS' else [period]:
            parts = pd.unique(m.block[m.fold==f])
            weights.append(rng.multinomial(len(parts),np.ones(len(parts))/len(parts),size=DRAWS))
            labels.extend(parts)
        self.index = pd.Index(labels)
        self.weights = np.column_stack(weights).astype(float)

    def ids(self,df):
        ids = self.index.get_indexer(df.block)
        if (ids<0).any():
            raise ValueError('wrong bootstrap calendar')
        return ids

    def means(self,df,values):
        ids = self.ids(df)
        if np.unique(ids).size<2:
            return np.full(DRAWS,np.nan)
        x = self.weights[:,ids]
        n = x.sum(axis=1)
        return np.divide((x*np.asarray(values)).sum(axis=1),n,out=np.full(DRAWS,np.nan),where=n>0)


def interval(draws,prefix):
    valid = draws[np.isfinite(draws)]
    q = np.quantile(valid,[.025,.975,.025/15,1-.025/15]) if len(valid)>=.8*DRAWS else [np.nan]*4
    return dict(zip([prefix+k for k in ('_lo','_hi','_lo15','_hi15','_valid')],[*q,len(valid)]))


def summary(a,bs):
    t = a.outcome
    p = t.eq('center')
    def median(v):
        return v.dropna().median() if v.notna().any() else np.nan
    marks = a.pre_return.dropna()
    return dict(n=len(a),wins=p.sum(),adverse=t.eq('adverse').sum(),none=t.eq('none').sum(),
                ambiguous=t.eq('ambiguous').sum(),p=p.mean(),upper=(p|t.eq('ambiguous')).mean(),
                no_return=a.no_return.mean(),returned=len(marks),pre_median=median(marks),pre_p90=marks.quantile(.9),
                first_dates=median(a.sessions),first_bars=median(a.bars),center_dates=median(a.loc[p,'sessions']),
                with_gaps=(a.slots>0).sum(),p_no_gaps=p[a.slots==0].mean(),mean_D=a.D.abs().mean(),
                above=a.side.eq('above').sum(),mean_rel_atr=a.volatility.mean(),
                **interval(bs.means(a,p),'p'))


def adjusted(a,b,bs):
    """Common-support weighted risk difference. Recompute weights on every draw."""
    def keys(t):
        return ((t.D>0).astype(int)*4+(t.D.abs()>=1.5).astype(int)*2+(t.volatility>=.015).astype(int))
    ma,mb = keys(a),keys(b)
    sum_w,sum_diff = np.zeros(DRAWS+1),np.zeros(DRAWS+1)
    for k in sorted(set(ma)&set(mb)):
        pairs = []
        for t in (a[ma==k],b[mb==k]):
            w = np.vstack([np.ones(len(t)),bs.weights[:,bs.ids(t)]])
            pairs.append((w.sum(axis=1),(w*t.outcome.eq('center').to_numpy()).sum(axis=1)))
        (na,sa),(nb,sb) = pairs
        weight = np.minimum(na,nb)
        sum_w += weight
        sum_diff += weight*(sa/np.maximum(na,1)-sb/np.maximum(nb,1))
    diff = np.divide(sum_diff,sum_w,out=np.full(len(sum_w),np.nan),where=sum_w>0)
    if min(a[ma.isin(mb)].block.nunique(),b[mb.isin(ma)].block.nunique())<2:
        diff[1:] = np.nan
    return dict(matched_weight=sum_w[0],adjusted=diff[0],**interval(diff[1:],'adjusted'))


def comparison(t,bs):
    a,b = (t.loc[t.group==g] for g in ('stable','following'))
    pa,pb = a.outcome.eq('center'),b.outcome.eq('center')
    return dict(n_stable=len(a),n_following=len(b),n_all=len(t),stable=pa.mean(),following=pb.mean(),
                all_p=t.outcome.eq('center').mean(),delta=pa.mean()-pb.mean(),
                **interval(bs.means(a,pa)-bs.means(b,pb),'delta'),**adjusted(a,b,bs))


def probability(ev,calendars,out):
    rows,comparisons = [],[]
    for (model,h),part in ev.groupby(['model','horizon']):
        for period in PANELS if model==MAIN else ['OOS','final','all']:
            t,bs = select(part,period),calendars[period]
            meta = dict(model=model,horizon=h,period=period)
            comparisons.append(dict(**meta,**comparison(t,bs)))
            for group in GROUPS:
                g = t if group=='all' else t[t.group==group]
                for side in ['both','above','below'] if model==MAIN and period in ('all','OOS','final') else ['both']:
                    a = g if side=='both' else g[g.side==side]
                    rows.append(dict(**meta,group=group,side=side,**summary(a,bs)))
    write(pd.DataFrame(rows),out/'outcomes.csv')
    write(pd.DataFrame(comparisons),out/'differences.csv')
    counts = ev.groupby(['model','horizon','fold','scope']).size().rename('events').reset_index()
    write(counts,out/'boundaries.csv')
    return pd.DataFrame(comparisons)


def net_metrics(t,bs):
    metrics = dict(filled=len(t),unknown=t.net.isna().sum(),low_volume=t.low_volume.sum(),
                   no_funding_all=t.no_funding.sum(),carried=t.carryover.sum() if 'carryover' in t else 0)
    a = t.dropna(subset=['net'])
    r = a.net.to_numpy()
    mean = np.mean(r) if len(r) else np.nan
    pos,neg = r[r>0],-r[r<0]
    curve = np.r_[0,r.cumsum()]
    metrics.update(n=len(a),net=r.sum() if len(r) or not len(t) else np.nan,mean=mean,
                   **interval(bs.means(a,r),'mean'),price=a.price_r.sum(min_count=1),
                   funding=a.funding_r.sum(min_count=1),costs=a.costs_r.sum(min_count=1),
                   stress=a.stress.sum(min_count=1),no_funding=a.no_funding.sum(min_count=1),
                   pf=pos.sum()/neg.sum() if len(neg) else np.nan,
                   win=len(pos)/len(r) if len(r) else np.nan,dd=(np.maximum.accumulate(curve)-curve).max(),
                   exposure_h=a.hours.sum(),median_h=a.hours.median() if len(a) else np.nan,
                   mae=a.mae.mean(),mfe=a.mfe.mean(),no_best=r.sum()-r.max() if len(r) else np.nan)
    for key in ['zone','fold']:
        if len(r):
            best = a.groupby(key).net.sum()
            metrics['top_'+key] = best.idxmax()
            metrics['top_'+key+'_net'] = best.max()
            metrics['no_top_'+key] = r.sum()-best.max()
    return metrics


def pair(t,bs):
    # All signals form the denominator, even when neither arm fills.
    keep = (t.status!='filled') | t.net.notna()
    a = t.loc[keep]
    baseline = a.net.where(a.status=='filled',0.)
    filtered = baseline.where(a.candidate,0.)
    diff = filtered-baseline
    return dict(events=len(t),known=len(a),unknown=(~keep).sum(),base_event=baseline.mean(),
                filter_event=filtered.mean(),gain=diff.mean(),gain_total=diff.sum(),
                **interval(bs.means(a,diff),'gain'))


def summarize_trades(book,ema,calendars,m,out):
    performance,paired,funnel,directions = [],[],[],[]
    periods = {k:int(len(m.fold) if k=='all' else np.isin(m.fold,OOS if k=='OOS' else [k]).sum()) for k in PANELS}
    for (model,mode),part in book.groupby(['model','mode']):
        if model!=MAIN and mode!='main':
            continue
        for period in PANELS if model==MAIN and mode=='main' else ['OOS','final','all']:
            bs = calendars[period]
            t = select(part,period)
            meta = dict(model=model,mode=mode,period=period)
            if mode=='main':
                paired.append(dict(**meta,**pair(t,bs)))
                for group in GROUPS:
                    g = t if group=='all' else t[t.group==group]
                    line = dict(**meta,group=group,events=len(g),confirmed=g.confirm.notna().sum())
                    for why in ['cancel_center','cancel_adverse','cancel_ambiguous','unconfirmed',
                                'gap_target','gap_stop','filled']:
                        line[why] = (g.status==why).sum()
                    funnel.append(line)
            filled = t[t.status=='filled']
            arms = dict(base=filled,stable=filled[filled.candidate],skipped=filled[~filled.candidate])
            if model==MAIN and mode=='main':
                arms['EMA'] = select(ema,period)
            for arm,sub in arms.items():
                performance.append(dict(**meta,arm=arm,dates=periods[period],
                                        per100=100*len(sub)/periods[period],**net_metrics(sub,bs)))
                if model==MAIN and mode=='main':
                    for sign,side in [(1,'long'),(-1,'short')]:
                        directions.append(dict(**meta,arm=arm,side=side,**net_metrics(sub[sub.position==sign],bs)))
    for name,rows in [('performance',performance),('paired',paired),('funnel',funnel),('directions',directions)]:
        write(pd.DataFrame(rows),out/(name+'.csv'))
    # Count eligible rows independently of P&L. Main includes cancelled
    # setups, the horizon panels and closed EMA trades start at execution.
    keys = ['model','mode','fold','scope','status']
    counts = pd.concat([book[keys],ema.assign(model=MAIN)[keys]],ignore_index=True)
    write(counts.groupby(keys).size().rename('rows').reset_index(),out/'eligibility.csv')
    return pd.DataFrame(performance),pd.DataFrame(paired)


def verdicts(deltas,perf,paired):
    out = []
    for name in deltas.model.unique():
        p = perf.loc[(perf.model==name)&(perf['mode']=='main')&(perf.period=='OOS')].set_index('arm')
        t,b = p.loc['stable'],p.loc['base']
        g = paired.loc[(paired.model==name)&(paired.period=='OOS')].iloc[0]
        a = deltas.loc[(deltas.model==name)&(deltas.horizon==5)&(deltas.period=='OOS')].iloc[0]
        if min(a.n_stable,a.n_following)<30:
            reg = 'INSUFFICIENT_EVIDENCE'
        elif a.delta_lo15>0:
            reg = 'POSITIVE'
        else:
            reg = 'NEGATIVE' if a.delta_hi15<0 else 'UNCERTAIN'
        wins = ((perf.model==name)&(perf['mode']=='main')&(perf.arm=='stable')&
                perf.period.isin(OOS)&(perf.net>0)).sum()
        if t.n<30:
            trade = 'INSUFFICIENT_EVIDENCE'
        elif t.mean_hi15<0 or g.gain_hi15<0:
            trade = 'NEGATIVE'
        elif not (t.mean_lo15>0 and g.gain_lo15>0):
            trade = 'UNCERTAIN'
        elif t.stress>0 and t.no_best>0 and wins>=2 and t.dd<=b.dd:
            trade = 'PASS_TO_RESEARCH_PAPER'
        else:
            trade = 'NOT_ROBUST'
        out.append(dict(model=name,role='primary' if name==MAIN else 'sensitivity',migration=reg,
                        stable=a.n_stable,following=a.n_following,delta=a.delta,delta_lo=a.delta_lo,
                        delta_hi=a.delta_hi,delta_lo15=a.delta_lo15,trade=trade,candidate_n=t.n,mean=t['mean'],
                        mean_lo=t.mean_lo,mean_lo15=t.mean_lo15,paired=g.gain,gain_lo=g.gain_lo,
                        gain_lo15=g.gain_lo15,stress=t.stress,no_best=t.no_best,wins=wins,dd_ok=t.dd<=b.dd))
    return pd.DataFrame(out)


def main(source,ref,private,out):
    b,d,h,_,frozen = load(source,ref)
    xs = build(b,d)
    m = Market(b,d,h)
    ev,book = collect(m,xs)
    ema = ema_reference(m,frozen)
    # Private data and event ledgers never enter the aggregate target.
    for name,t in [('paths',ev),('fills',book),('ema',ema)]:
        write(t,private/(name+'.csv'))
    calendars = {p:Blocks(m,p) for p in PANELS}
    diffs = probability(ev,calendars,out)
    perf,paired = summarize_trades(book,ema,calendars,m,out)
    if MAIN in xs:
        if not np.isclose(perf.query("mode=='main' and arm=='EMA' and period=='OOS'").net.iloc[0],36.7417,atol=.0001):
            raise ValueError('EMA OOS divergence')
        decisions = verdicts(diffs,perf,paired).query("role=='primary'")
        write(decisions,out/'decisions.csv')
        print(decisions.T)
    else:
        raise ValueError('volume unavailable, only median diagnostics produced')
    write(pd.DataFrame([dict(source=REF,protocol_sha=sha((Path(__file__).parent/'PROTOCOL.md').read_bytes().replace(
        b'\r\n',b'\n')),D1_sha=sha(d.to_csv(lineterminator='\n').encode()),
        **{name+'_sha':sha((private/(name+'.csv')).read_bytes()) for name in ('paths','fills','ema')})]),
        out/'audit.csv')


if __name__=='__main__':
    main(*map(Path,sys.argv[1:]))
