"""Supporting diagnostics only. Never feed these statistics back into the rules."""
import numpy as np
import pandas as pd

from blocks591 import Blocks
from bridge591 import split,save,OOS
from metrics591 import totals


def supplement(m,ep,t,out):
    from maps589 import Chart,GRID,TEAL,RED,INK,SLATE
    rows = []
    boot = Blocks(m)
    focus = ep[(ep.panel=='main')&(ep.model=='V2')&(ep.scope=='inside')]
    for period,g in split(focus):
        for label,key,control in [('first','once','mid'),('repeat','repeat','edge'),('break','break','zero')]:
            left = g[g.book==key]
            other = g[g.book==('once' if label=='repeat' else key)]
            live = t[(t.model=='V2')&(t.panel=='main')]
            a = live[(live.book==key)&(live.rule==('break' if label=='break' else 'edge'))&
                     live.episode.isin(left.episode)]
            b = live[(live.book=='once')&(live.rule==control)&live.episode.isin(other.episode)]
            for name,col in [('base','net'),('clean','net'),('x2','stress'),('tick','tick_net'),('no_fund','no_funding')]:
                x = left[~left.dirty] if name=='clean' else left
                y = other[~other.dirty] if name=='clean' else other
                p,_ = totals(x,a.assign(net=a[col]))
                q,_ = totals(y,b.assign(net=b[col]))
                z = p.merge(q[['episode','value']],on='episode',suffixes=('_x','_y'))
                z['gain'] = z.value_x-z.value_y
                rows.append(dict(period=period,key=label,case=name,n=len(z),net=z.value_x.sum(),
                                 control=z.value_y.sum(),increment=z.gain.sum(),
                                 **boot.mean(z,'gain','delta')))
    save(rows,out/'paired_stress.csv')
    a = pd.read_csv(out/'trade_decisions.csv')
    chart = Chart(464,'Прирост на один эпизод в проверочных окнах')
    chart.text(34,40,'Прибавка к контролю на один эпизод, R',25,weight=700)
    chart.text(34,71,'2025   /   I полугодие и III квартал 2026     •     18 независимых эпизодов     •     пропуск даёт ноль',16,SLATE)
    scale = lambda x: 698+332*x
    for v in np.arange(-.8,.81,.2):
        xx = scale(v)
        chart.line(xx,108,xx,343,SLATE if abs(v)<.01 else GRID,2 if abs(v)<.01 else 1)
        chart.text(xx,368,'0' if abs(v)<.01 else f'{v:.1f}'.replace('.',','),14,SLATE,'middle')
    for i,(title,base) in enumerate([('Первый отбой','дальний край против середины'),
                                     ('Повторные отбои','все входы против первого'),
                                     ('Пробой H1','исполнение против пропуска')]):
        v = a.iloc[i]
        yy = 143+i*82
        chart.text(34,yy-2,title,19,weight=700)
        chart.text(34,yy+21,base,15,SLATE)
        color = TEAL if v.delta>0 else RED
        chart.line(scale(v.delta_adj_lo),yy,scale(v.delta_adj_hi),yy,SLATE,2)
        chart.line(scale(v.delta_lo),yy,scale(v.delta_hi),yy,color,8)
        chart.dot(scale(v.delta),yy,INK,6)
        chart.text(1060,yy+5,f'{v.delta:+.3f}'.replace('.',','),18,color,'end',700)
    chart.text(34,410,'Толстая линия — 95% интервал. Тонкая — интервал с поправкой Бонферрони на восемь оценок.',16,SLATE)
    chart.text(34,438,'Во всех трёх сравнениях скорректированный интервал включает ноль.',16,INK,weight=700)
    chart.write(out/'effects.svg')
