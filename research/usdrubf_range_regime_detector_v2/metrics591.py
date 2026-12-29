"""One statistical unit per full episode, including zero if not executed."""
import numpy as np
import pandas as pd
from bridge591 import OOS,save,split
from blocks591 import Blocks


def totals(episodes,orders):
    e = episodes.copy()
    filled = orders[orders.status=='filled']
    lost = set(filled.loc[filled.net.isna(),'episode'])
    e = e[~e.episode.isin(lost)].copy()
    known = filled[filled.episode.isin(e.episode)].sort_values('ei')
    e['value'] = e.episode.map(known.groupby('episode').net.sum()).fillna(0.)
    return e,known


def stats(m,boot,p,model,episodes,orders):
    e,t = totals(episodes,orders)
    v = t.net.to_numpy()
    equity = np.r_[0,v.cumsum()]
    profit,loss = v[v>0].sum(),-v[v<0].sum()
    n = np.isin(m.fold,OOS if p=='OOS' else [p]).sum()
    net = v.sum()
    def remove(key):
        sums = e.groupby(key).value.sum()
        return net-sums.max() if len(sums) else np.nan
    charged = orders[(orders.status=='filled')&orders.net.isna()]
    outcomes = t[t.adverse]
    row = dict(period=p,model=model,days=n,episodes=len(episodes),known=len(e),signals=len(orders),
               busy=(episodes['first']=='busy').sum(),missing=len(charged),
               unavailable=(orders.status!='filled').sum(),zero=(e.value==0).sum(),
               filled_episodes=t.episode.nunique(),trades=len(t),gross=t.price_r.sum(),
               costs=t.costs_r.sum(),funding=t.funding_r.sum(),net=net,stress=t.stress.sum(),
               tick=t.tick_net.sum(),no_funding=t.no_funding.sum(),no_funding_all=orders.no_funding.sum(),
               per100=net*100/n,entry_per100=len(t)*100/n,pf=profit/loss if loss else (np.inf if profit else np.nan),
               dd=(np.maximum.accumulate(equity)-equity).max(),hours=t.hours.sum(),median_hours=t.hours.median(),
               mae=t.mae.mean(),mfe=t.mfe.mean(),wins=(v>0).sum(),without_best=net-e.value.max(),
               without_best_trade=net-t.net.max(),without_year=remove('year'),without_period=remove('fold'),
               positive=(e.groupby('fold').value.sum()>0).sum(),best=e.value.max(),worst=e.value.min(),
               adverse=len(outcomes),adverse_net=outcomes.net.sum(),adverse_loss=outcomes.net.clip(upper=0).sum(),
               affected=episodes.dirty.sum(),ambiguous=t.uncertain.sum(),both=(t.reason=='both').sum(),
               reached=(t.reason=='target').sum(),stopped=t.reason.isin(['stop','both']).sum(),
               expired=(t.reason=='time').sum(),remaining=t.entry_remaining.median(),
               **boot.mean(e,'value','per_ep'),**boot.mean(t,'net','per_trade'))
    for label,side in [('long',1),('short',-1)]:
        part = t[t.position==side]
        row[label+'_n'] = len(part)
        row[label+'_r'] = part.net.sum()
    return row,e,t


def paired(boot,a,b):
    pair = a[['episode','block','value']].merge(b[['episode','value']],on='episode',
                                             validate='one_to_one',suffixes=('_a','_b'))
    pair['gain'] = pair.value_a-pair.value_b
    return dict(n=len(pair),candidate=pair.value_a.sum(),control=pair.value_b.sum(),
                **boot.mean(pair,'gain','delta'))


def verdict(r,delta,n):
    if min(n,delta['n'])<30:
        return 'INSUFFICIENT_EVIDENCE'
    if r['per_ep_adj_hi']<0:
        return 'LOSS'
    if (r['per_ep_adj_lo']>0 and delta['delta_adj_lo']>0 and r['positive']>=2
            and r['stress']>0 and r['without_best']>0):
        return 'PAPER_CANDIDATE'
    return 'NOT_PROVEN'


def stage(m,ep,t,ema,out):
    boot = Blocks(m)
    summaries,pairs,ordinal,decisions,progress = [],[],[],[],[]
    splits = ep.groupby(['model','book','panel','fold','scope'])[['episode']].size().rename('n')
    save(splits.reset_index(),out/'windows.csv')
    for p,g in split(ep[ep.scope=='inside']):
        cache = {}
        for (model,book,panel),e in g.groupby(['model','book','panel']):
            legs = t[(t.model==model)&(t.panel==panel)&(t.book==book)&t.episode.isin(e.episode)]
            for h in ([3] if panel=='main' else [1,3,5]):
                for rule in (['break'] if book=='break' else ['edge','mid']):
                    orders = legs[(legs.rule==rule)&(legs.horizon==h)]
                    code = model+'.'+(book+'.'+rule if book!='break' else 'break')
                    if panel=='common':
                        code += '.common'+str(h)
                    row,a,b = stats(m,boot,p,code,e,orders)
                    summaries.append(row)
                    cache[code] = (row,a,b)
                    if model!='V2' or panel!='main':
                        continue
                    clean = e[~e.dirty]
                    summaries.append(stats(m,boot,p,code+'.clean',clean,
                                           orders[orders.episode.isin(clean.episode)])[0])
                    if book=='repeat':
                        for n in [1,2,3]:
                            z = b[b.number==n] if n<3 else b[b.number>=n]
                            adverse = z[z.adverse]
                            ordinal.append(dict(period=p,rule=rule,ordinal=str(n) if n<3 else '3+',
                                                episodes=z.episode.nunique(),trades=len(z),net=z.net.sum(),
                                                stress=z.stress.sum(),tick=z.tick_net.sum(),
                                                stops=z.reason.isin(['stop','both']).sum(),
                                                targets=(z.reason=='target').sum(),
                                                time=(z.reason=='time').sum(),adverse=len(adverse),
                                                adverse_net=adverse.net.sum(),gross=z.price_r.sum(),
                                                costs=z.costs_r.sum(),funding=z.funding_r.sum(),
                                                **boot.mean(z,'net','trade')))
        for model in ['V1','V2','N5','N20','Pivot','M5','H4','D1']:
            code = model+'.break'
            if code not in cache:
                continue
            row,known,b = cache[code]
            sub = t[(t.model==model)&(t.panel=='main')&(t.book=='break')&t.episode.isin(known.episode)]
            progress.append(dict(period=p,model=model,episodes=len(known),signals=len(sub),trades=len(b),
                                 pre_hit=(sub.status=='early_target').sum(),gap=sub.status.str.startswith('gap').sum(),
                                 progressed=sub.progress.median(),remaining=sub.remaining.median(),
                                 entry_remaining=b.entry_remaining.median(),targets=(b.reason=='target').sum(),
                                 stops=b.reason.isin(['stop','both']).sum(),net=b.net.sum()))
        for model in ['V1','V2','N5','N20','Pivot']:
            for key,baseline in [('once.edge','once.mid'),('repeat.edge','once.edge'),
                                 ('repeat.edge','repeat.mid'),('repeat.mid','once.mid'),('break','zero')]:
                code = model+'.'+key
                if code not in cache:
                    continue
                r,left,b = cache[code]
                right = left.assign(value=0.) if baseline=='zero' else cache[model+'.'+baseline][1]
                d = paired(boot,left,right)
                pairs.append(dict(period=p,model=code,base=baseline,**d))
                if model=='V2' and p=='OOS' and baseline in ('once.mid','once.edge','zero') and key!='repeat.mid':
                    n = b[b.number>1].episode.nunique() if key=='repeat.edge' else b.episode.nunique()
                    decisions.append(dict(effect=key,base=baseline,executed_episodes=n,trades=r['trades'],
                                          stress=r['stress'],positive=r['positive'],without_best=r['without_best'],
                                          mean=r['per_ep'],lo=r['per_ep_lo'],hi=r['per_ep_hi'],
                                          adj_lo=r['per_ep_adj_lo'],adj_hi=r['per_ep_adj_hi'],
                                          **d,verdict=verdict(r,d,n)))
    for p,y in split(ema[ema.scope=='inside']):
        y = y.assign(episode=y.ei,dirty=False,adverse=False,uncertain=False,first='signal',
                     year=y.date.str[:4],entry_remaining=np.nan,tick_net=y.net-.02/y.risk,
                     reason='ema')
        summaries.append(stats(m,boot,p,'EMA',y,y)[0])
    save(summaries,out/'performance.csv')
    save(pairs,out/'paired.csv')
    save(decisions,out/'trade_decisions.csv')
    save(ordinal,out/'ordinal.csv')
    save(progress,out/'progress.csv')
