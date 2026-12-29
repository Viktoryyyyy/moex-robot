"""Plots use daily summaries and reconstructed decisions, never raw price files."""
import numpy as np
import pandas as pd

from bridge591 import CASES,save

COLORS = {'start':'#008674','live':'#008674','blocked':'#536381','drift':'#ae8acb',
          'tests':'#dda344','efficiency':'#347aaa','overlap':'#347aaa','width':'#347aaa',
          'coverage':'#bf6441'}


def draw(m,models,x,out):
    from maps589 import Chart,TEAL,SLATE,RED,INK,GRID,label
    live = models['V2']
    old = models['V1']
    misses = x[(x.model=='Channel')&(x.horizon==3)&(x.outcome=='far')]
    missed = [int(t.at) for t in misses.itertuples()
              if not live['active'][int(t.at)] or live['wait'][int(t.at)]]
    rows = []
    manual = np.zeros(m.n,bool)
    daily = m.b.groupby('date').close.quantile([.1,.5,.9]).unstack()
    for idx,(a,z) in enumerate(CASES,1):
        dates = np.flatnonzero((m.dates>='2026-'+a)&(m.dates<='2026-'+z))
        manual[dates] = True
        begin,end = dates[0],dates[-1]
        dx = 948/len(dates)
        def day(j):
            return 113+dx*(j-begin)
        def position(i):
            j = m.day[i]
            return day(j)+dx*(i-m.first[j]+1)/(m.last[j]-m.first[j]+1)
        title = label(m.dates[begin])+' — '+label(m.dates[end])+'   /   2026'
        chart = Chart(548,title)
        bars = slice(m.first[begin],m.last[end]+1)
        chart.text(32,38,title,23,INK,weight=700)
        chart.text(1060,37,f"С картой   {old['active'][bars].mean():.1%}  →  {live['active'][bars].mean():.1%}",
                   18,TEAL,'end',700)
        chart.text(32,68,'USDRUBF   /   медиана и 10–90% закрытий за день     •     границы v2 до решения об отключении',16,SLATE)
        sample = daily.iloc[begin:end+1]
        current = [q for q in live['maps'] if q['j']<=end and q['end']>=begin]
        lo = min([sample[.1].min()]+[q['L'] for q in current])-.12
        hi = max([sample[.9].max()]+[q['U'] for q in current])+.12
        def scale(v):
            return 259-159*(v-lo)/(hi-lo)
        for v in np.linspace(lo,hi,5):
            chart.line(113,scale(v),1061,scale(v))
            chart.text(94,scale(v)+5,f'{v:.2f}',14,SLATE,'end')
        if lo<=82.5<=hi:
            chart.line(113,scale(82.5),1061,scale(82.5),'#bc7b39',1.5)
            chart.text(1066,scale(82.5)+4,'★',14,'#bc7b39')
        for q in current:
            left = max(113,day(q['j']))
            right = min(1061,position(q['last']))
            chart.rect(left,scale(q['U']),right-left,scale(q['L'])-scale(q['U']),'#cdf2e9')
            for v in [q['L'],q['U']]:
                chart.line(left,scale(v),right,scale(v),TEAL,2)
            chart.dot(left,scale(q['C']),TEAL,5)
        prev = None
        for j in dates:
            xx = day(j)+dx/2
            low,mid,high = daily.iloc[j]
            if prev is not None:
                chart.line(*prev,xx,scale(mid),'#899fb2',1.4)
            prev = xx,scale(mid)
            chart.line(xx,scale(low),xx,scale(high),SLATE,2)
            chart.dot(*prev)
            if (j-begin)%int(np.ceil(len(dates)/12))==0:
                chart.text(xx,284,label(m.dates[j]),13,SLATE,'middle')
            chart.rect(day(j),300,dx-1,10,COLORS.get(live['states'][j],GRID))
            for key,offset in [('attempt',334),('return',358),('exit',382)]:
                chart.line(day(j),offset,day(j)+dx,offset)
        for caption,y in [('Состояние',310),('Прокол',339),('Возврат',363),('Пробой',387)]:
            chart.text(98,y,caption,14,SLATE,'end')
        for e in live['events']:
            if begin<=m.day[e['i']]<=end:
                y,color = {'attempt':(334,'#bf7935'),'return':(358,TEAL),'exit':(382,RED)}[e['kind']]
                chart.dot(position(e['i']),y,color,4)
        lost = [i for i in missed if begin<=m.day[i]<=end]
        for i in lost:
            chart.line(position(i),90,position(i),264,RED,2)
        for j,(state,caption) in enumerate([('live','карта'),('drift','дрейф'),('tests','касания'),
                                           ('blocked','перезапуск'),('efficiency','режим'),('coverage','часы')]):
            chart.rect(34+j*171,411,13,13,COLORS[state])
            chart.text(54+j*171,423,caption,15)
        chart.text(34,458,'Зелёная точка — старт. Пропущенных проходов канала (красная вертикаль) — '+str(len(lost))+'.',15,SLATE)
        chart.text(34,488,'     /     '.join(f"{label(q['date'])}   {q['L']:.2f}–{q['U']:.2f}" for q in current)
                   or 'За период не было активной карты',16,TEAL,weight=700)
        chart.text(34,520,'Внутри дня время показано в долях наблюдаемых баров. В строках событий близкие точки могут совпадать.',14,SLATE)
        chart.write(out/f'case{idx}.svg')
        rows.append(dict(case=a,missed=len(lost),bars=m.last[end]-m.first[begin]+1,
                         old=old['active'][bars].sum(),visible=live['active'][bars].sum(),
                         active=(live['active'][bars]&~live['wait'][bars]).sum()))
    save(rows,out/'manual.csv')
    levels = []
    for name in ['V1','V2']:
        cards = [q for q in models[name]['maps'] if q['L']<=82.50<=q['U']]
        nov = next(q for q in cards if q['date']=='2026-11-16')
        i = nov['last']
        # Descriptive only. Both rules use these identical frozen edges.
        levels.append(dict(model=name,maps=len(cards),episodes=len(set(v['episode'] for v in cards)),
                           dates=sum(v['duration'] for v in cards),nov_low=nov['L'],nov_high=nov['U'],
                           confirmed=nov['decided'],passed_w=(nov['L']-m.c[i])/nov['W'],
                           touched_half=m.l[nov['exit_start']:i+1].min()<=nov['L']-.5*nov['W']))
    save(levels,out/'level825.csv')
