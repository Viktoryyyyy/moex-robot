"""Matched comparisons and stratified time-block uncertainty."""
import numpy as np
import pandas as pd
from sources589 import FOLDS, OOS, save

SCOPES = (*FOLDS,'OOS')
N = 19999


def divide(a,b):
    return np.divide(a,b,out=np.full(np.shape(a),np.nan),where=np.asarray(b)>0)


class Blocks:
    def __init__(self,m):
        self.w = {}
        rng = np.random.default_rng(589)
        for f in FOLDS:
            labels = np.unique(m.block[m.fold==f])
            weights = rng.multinomial(len(labels),np.ones(len(labels))/len(labels),N)
            self.w.update(zip(labels,weights.T))
        self.zero = np.zeros(N)

    def sums(self,g,x):
        y = np.asarray(x,float)
        ok = np.isfinite(y)
        count,total = self.zero.copy(),self.zero.copy()
        unique = np.unique(g.block.values[ok])
        for block in unique:
            mask = (g.block.values==block)&ok
            count += self.w[block]*mask.sum()
            total += self.w[block]*y[mask].sum()
        return total,count,len(unique)

    @staticmethod
    def interval(name,point,boot,blocks):
        valid = boot[np.isfinite(boot)]
        bounds = (np.quantile(valid,[.025,.975,.0025,.9975])
                  if blocks>=2 and len(valid)>=.8*N else [np.nan]*4)
        return dict(zip([name,name+'_blocks',name+'_valid',name+'_lo',name+'_hi',
                         name+'_adj_lo',name+'_adj_hi'],[point,blocks,len(valid),*bounds]))

    def mean(self,g,x,name):
        total,count,k = self.sums(g,x)
        point = np.nanmean(x) if np.isfinite(x).any() else np.nan
        return self.interval(name,point,divide(total,count),k)

    def contrast(self,a,b,name):
        x,n,k = self.sums(a,a.value)
        y,p,l = self.sums(b,b.value)
        return self.interval(name,a.value.mean()-b.value.mean(),divide(x,n)-divide(y,p),min(k,l))

    def adjusted(self,g):
        num = self.zero.copy()
        den = self.zero.copy()
        pooled = mass = 0
        ids = [set(),set()]
        blocks = [set(),set()]
        for _,cell in g.groupby([g.position,g.wa<=1.5,g.volat<=.015]):
            a,b = cell[cell.keep],cell[~cell.keep]
            if not len(a) or not len(b):
                continue
            for j,c in enumerate([a,b]):
                ids[j].update(c.j)
                blocks[j].update(c.block)
            x,n,_ = self.sums(a,a.value)
            y,p,_ = self.sums(b,b.value)
            weight = np.minimum(n,p)
            den += weight
            num += weight*np.nan_to_num(divide(x,n)-divide(y,p))
            mass += min(len(a),len(b))
            pooled += min(len(a),len(b))*(a.value.mean()-b.value.mean())
        return dict(weight=mass,matched_in=len(ids[0]),matched_out=len(ids[1]),
                    **self.interval('adjusted',pooled/mass if mass else np.nan,
                                    divide(num,den),min(map(len,blocks))))


def scopes(g):
    for p in SCOPES:
        yield p,g[g.fold.isin(OOS) if p=='OOS' else g.fold==p]


def base(g):
    return g.assign(value=g.net.where(g.status=='filled',0.))


def performance(m,boot,g,model,period):
    known = g[g.value.notna()]
    t = known[known.status=='filled']
    all_t = g[g.status=='filled']
    v = t.net.to_numpy()
    equity = np.r_[0,v.cumsum()]
    profit,loss = v[v>0].sum(),-v[v<0].sum()
    days = np.isin(m.fold,OOS if period=='OOS' else [period]).sum()
    remove = lambda vals: v.sum()-max(vals) if len(vals) else np.nan
    totals = t.groupby('fold').net.sum()
    row = dict(model=model,period=period,dates=days,events=len(g),ranges=g.j.nunique(),
               skips=(g.status!='filled').sum(),missing=len(all_t)-len(t),trades=len(t),
               trades_per100=len(t)*100/days,known_events=len(known),net=v.sum(),stress=t.stress.sum(),
               gross=t.price_r.sum(),costs=t.costs_r.sum(),funding=t.funding_r.sum(),
               no_funding=t.no_funding.sum(),no_funding_all=all_t.no_funding.sum(),
               pf=profit/loss if loss else (np.inf if profit else np.nan),
               drawdown=(np.maximum.accumulate(equity)-equity).max(),wins=(v>0).sum(),
               hours=t.hours.sum(),median_hours=t.hours.median(),mae=t.mae.mean(),mfe=t.mfe.mean(),
               without_best=remove(v),without_range=remove(t.groupby('j').net.sum()),
               without_period=remove(totals),profitable=(totals>0).sum(),
               **boot.mean(t,v,'trade'),**boot.mean(known,known.value,'event'))
    for side,sub in [('up',t[t.position==1]),('down',t[t.position==-1])]:
        row[side+'_n'] = len(sub)
        row[side+'_net'] = sub.net.sum()
        row.update(boot.mean(sub,sub.net,side))
    return row


def select(g,keep):
    k = g.copy()
    k.loc[~keep,'status'] = 'filter'
    return base(k)


def paired(boot,a,b,model,period):
    joined = a[['j','block','value']].merge(b[['j','block','value']],on=['j','block'],
                                            how='outer',indicator=True,validate='one_to_one')
    joined.loc[joined._merge=='right_only','value_x'] = 0.
    joined.loc[joined._merge=='left_only','value_y'] = 0.
    joined = joined.dropna(subset=['value_x','value_y'])
    return dict(model=model,period=period,pairs=len(joined),left=a.value.count(),right=b.value.count(),
                paired_candidate=joined.value_x.sum(),paired_control=joined.value_y.sum(),
                **boot.mean(joined,joined.value_x-joined.value_y,'delta'))


def filters(g,hyp):
    if hyp=='H2':
        yield 'squeeze',g,g['squeeze']
        for k in ['volume','delta','oi']:
            y = g[g[k].notna()]
            yield k,y,y[k]>(1 if k=='volume' else 0)
    x = g[g.group!='missing']
    want = 'against' if hyp=='H1' else 'with'
    yield 'new',x,x.group==want
    timely = x[x.timely]
    yield 'new_timely',timely,timely.group==want
    yield 'vwap',x,x['shift']*x.position>0
    yield 'simple',x,x.simple*x.position>0


def verdict(perf,pair,kept,dropped):
    ample = min(kept,dropped,perf['trades'])>=30
    positive = all(row[key+suffix]>0 for row,key in [(perf,'trade'),(pair,'delta')]
                   for suffix in ['_lo','_adj_lo'])
    robust = perf['stress']>0 and perf['without_range']>0 and perf['profitable']>=2
    if not ample:
        return 'INSUFFICIENT_EVIDENCE'
    if perf['trade_adj_hi']<0:
        return 'LOSS'
    if positive and robust:
        return 'CHECK_GAPS_AND_TIMING'
    return 'UNPROVEN'


def evaluate(m,ledger,ema,out):
    boot = Blocks(m)
    perf,pairs,adjusted,decisions = [],[],[],[]
    def add(g,key,p):
        row = performance(m,boot,g,key,p)
        perf.append(row)
        return row

    def compare(g,b,key,p,kept,dropped,primary):
        row = add(g,key,p)
        pair = paired(boot,g,b,key,p)
        pairs.append(pair)
        if p=='OOS' and primary:
            decisions.append(dict(model=key,n_candidate=kept,n_reference=dropped,trades=row['trades'],
                                  net=row['net'],stress=row['stress'],without_best_range=row['without_range'],
                                  positive_windows=row['profitable'],trade=row['trade'],lo=row['trade_lo'],
                                  hi=row['trade_hi'],adj_lo=row['trade_adj_lo'],adj_hi=row['trade_adj_hi'],
                                  **{k:v for k,v in pair.items() if k.startswith('delta')},
                                  verdict=verdict(row,pair,kept,dropped)))

    panel = base(ledger[ledger.scope=='inside'])
    main = panel[panel.horizon==3]
    ema = base(ema[ema.scope=='inside'])
    for p,g in scopes(ema):
        add(g,'EMA',p)
    for p,g in scopes(main):
        edge = g[(g.model=='N10')&(g.rule=='edge')]
        mid = g[(g.model=='N10')&(g.rule=='mid')]
        breakout = g[(g.model=='N10')&(g.rule=='break')]
        channel = g[g.model=='channel']
        add(mid,'H1.mid',p)
        add(channel,'channel',p)
        compare(edge,mid,'H1',p,edge.value.count(),mid.value.count(),True)
        compare(breakout,select(breakout,breakout.j<0),'H2',p,breakout.value.count(),breakout.value.count(),True)
        pairs.append(paired(boot,edge,channel,'H1-channel',p))
        for hyp,x in [('H1',edge),('H2',breakout)]:
            for k,sub,keep in filters(x,hyp):
                name = hyp+'.'+k
                chosen = select(sub,keep)
                compare(chosen,sub,name,p,sub.value[keep].count(),sub.value[~keep].count(),
                        k in ('new','squeeze'))
                y = sub.assign(keep=keep).dropna(subset=['value'])
                a,b = y[y.keep],y[~y.keep]
                adjusted.append(dict(model=name,period=p,kept=len(a),other=len(b),
                                     **boot.contrast(a,b,'raw'),**boot.adjusted(y)))
            add(x[x.gap==0],hyp+'.clean_path',p)
            add(x[(x.gap==0)&(x.formation==0)],hyp+'.clean_all',p)
            add(x[x.reason!='both'],hyp+'.no_double',p)
            for n in ('N5','N20'):
                add(g[(g.model==n)&(g.rule==('edge' if hyp=='H1' else 'break'))],hyp+'.'+n,p)
    for p,g in scopes(panel[(panel.model=='N10')&panel.common]):
        for rule in ('edge','mid','break'):
            for h in (1,3,5):
                add(g[(g.rule==rule)&(g.horizon==h)],rule+'.common'+str(h),p)
    annual = []
    for year in range(2022,2027):
        for key,rule in [('H1','edge'),('H1.mid','mid'),('H2','break')]:
            # Never mix 2026 folds. Refuse crossing Dec/Jan even inside development.
            if year==2026:
                continue
            sample = main[(main.model=='N10')&(main.rule==rule)&main.date.str.startswith(str(year))]
            same_year = [m.dates[m.day[int(i)]].startswith(str(year)) for i in sample.plan]
            panel_y = sample.loc[same_year]
            f = 'dev' if year<2024 else 'valid' if year==2024 else '2025'
            row = performance(m,boot,panel_y,key,f)
            row['year'] = year
            row['days_in_year'] = sum(day.startswith(str(year)) for day in m.dates)
            row['trades_per100'] = row['trades']*100/row['days_in_year']
            row['days_in_fold'] = row.pop('dates')
            annual.append(row)
    save(annual,out/'annual.csv')
    for file,rows in [('performance',perf),('paired',pairs),('adjusted',adjusted),('decisions',decisions)]:
        save(rows,out/(file+'.csv'))
    return boot,main


def paths_summary(m,boot,main,out):
    results,groups,sequence = [],[],[]
    for p,g in scopes(main[main.model=='N10']):
        for rule in ('edge','mid','break'):
            x = g[g.rule==rule]
            sets = [('all',x),('long',x[x.position==1]),('short',x[x.position==-1])]
            if rule=='edge':
                sets += [('false',x[x.fake]),('inside',x[~x.fake])]
            sets += [(k,x[x.group==k]) for k in ('old','with','against','flat','missing')]
            for label,u in sets:
                t = u[u.status=='filled']
                ok = t[t.order!='uncertain']
                a = ok[ok.order=='target']
                unknown = len(t)-len(ok)
                results.append(dict(rule=rule,period=p,group=label,ranges=len(u),fills=len(t),
                                    gap_stop=(u.status=='gap_stop').sum(),gap_target=(u.status=='gap_target').sum(),
                                    early=(u.status=='early_target').sum(),unknown=unknown,
                                    affected=(u.gap>0).sum(),double=(t.reason=='both').sum(),
                                    targets=len(a),stops=(ok.order=='stop').sum(),timeout=(ok.order=='time').sum(),
                                    remaining_signal_w=u.remain.median(),remaining_entry_w=t.remaining_w.median(),
                                    remaining_r=t.remaining_r.median(),bars=t.bars.median(),hours=t.hours.median(),
                                    target_hours=a.hours.median(),mae=t.mae.mean(),mfe=t.mfe.mean(),
                                    net=u.value.sum(),known=u.value.count(),timely=u.timely.sum(),
                                    optimistic=(len(a)+unknown)/len(t) if len(t) else np.nan,
                                    **boot.mean(t,t.order.eq('target').astype(float),'hit'),
                                    **boot.mean(ok,ok.order.eq('target').astype(float),'resolved'),
                                    **boot.mean(u,u.value,'event')))
                if rule=='edge':
                    known = t[(t.gap==0)&t.sequence.isin(['opposite','origin','mid_only'])]
                    mid = main[(main.rule=='mid')&(main.model=='N10')&main.j.isin(t.j)]
                    reached = mid[med_ok(mid)]
                    sequence.append(dict(period=p,group=label,ranges=len(t),mid_first=len(reached),
                                         no_mid=(t.sequence=='no_mid').sum(),ambiguous=(t.sequence=='ambiguous').sum(),
                                         gaps=(t.gap>0).sum(),known_after_mid=len(known),
                                         origin=(known.sequence=='origin').sum(),
                                         opposite=(known.sequence=='opposite').sum(),
                                         neither=(known.sequence=='mid_only').sum(),
                                         **boot.mean(known,known.sequence.eq('opposite').astype(float),'p')))
            if rule!='mid':
                for k,y in x.groupby('group'):
                    groups.append(dict(period=p,rule=rule,group=k,n=len(y),timely=y.timely.sum(),
                                       remove_atr=y.remove.median(),add_atr=y['add'].median(),
                                       shift_atr=y['shift'].median(),simple_atr=y.simple.median()))
    save(results,out/'outcomes.csv')
    save(sequence,out/'sequence.csv')
    save(groups,out/'decomposition.csv')


def med_ok(mid):
    return mid.order.eq('target') & mid.status.eq('filled')
