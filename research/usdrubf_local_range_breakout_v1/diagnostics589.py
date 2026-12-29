"""Post-disclosure descriptions. Never used by the detector or execution."""
import pandas as pd

from detector589 import EPS
from maps589 import Chart, INK, RED, SLATE, TEAL, GRID
from stats589 import scopes, filters
from sources589 import save


def diagnostics(m,r,e,main,boot,out):
    """First false excursion per range vs the confirmed exit of that same range."""
    data = []
    for q in r[r.model=='N10'].itertuples():
        br = q.h2
        if br<0 or m.fold[m.day[br]]!=q.fold or m.unsafe[br+1]>m.unsafe[m.first[q.j]]:
            continue
        log = e[(e.model=='N10')&(e.j==q.j)&(e.kind=='false')]
        item = dict(j=q.j,block=q.block,fold=q.fold,n=len(log),any_false=int(len(log)>0),
                    width=q.W,wa=q.wa,recognition_bars=br-m.first[q.j]+1)
        if len(log):
            first = log.iloc[0]
            for label,i,s in [('false',first.bar,first.side),('break',br,q.direction)]:
                price = m.h if s==1 else m.l
                level = q.U if s==1 else q.L
                # Begin at the first penetration since the preceding inside close.
                k = i
                while k>m.first[q.j] and not (q.L-EPS<=m.c[k-1]<=q.U+EPS):
                    k -= 1
                depth = (price[k:i+1]-level)*s/q.W
                item[label+'_w'] = depth.max()
                item[label+'_bars'] = i-k+1
            item['depth_change'] = item['break_w']-item['false_w']
            item['same_side'] = int(first.side==q.direction)
        data.append(item)
    rows = []
    for p,g in scopes(pd.DataFrame(data)):
        a = g[g.n>0]
        rows.append(dict(period=p,ranges=len(g),with_false=len(a),false_series=g.n.sum(),
                         median_bars_to_break=g.recognition_bars.median(),
                         median_width=g.width.median(),median_atr=g.wa.median(),
                         first_false_bars=a.false_bars.median(),break_bars=a.break_bars.median(),
                         false_w=a.false_w.median(),break_w=a.break_w.median(),
                         **boot.mean(g,g.any_false,'false_share'),**boot.mean(a,a.same_side,'same_side'),
                         **boot.mean(a,a.depth_change,'paired_depth_w')))
    save(rows,out/'excursions.csv')
    sides = []
    for p,g in scopes(main[(main.model=='N10')&(main.rule=='break')]):
        for k,sub,keep in filters(g,'H2'):
            if k not in ('squeeze','volume','delta','oi'):
                continue
            for label,part in [('yes',sub[keep]),('no',sub[~keep])]:
                t = part[part.status=='filled']
                sides.append(dict(period=p,filter=k,passed=label,ranges=len(part),trades=len(t),
                                  targets=t.order.eq('target').sum(),stops=t.order.eq('stop').sum(),
                                  unknown=t.order.eq('uncertain').sum(),net=part.value.sum(),
                                  **boot.mean(t,t.order.eq('target').astype(float),'p'),
                                  **boot.mean(part,part.value,'event')))
    save(sides,out/'breakdown.csv')


def effects(out):
    d = pd.read_csv(out/'decisions.csv').set_index('model')
    graph = Chart(505,'Проверочные окна • парный прирост')
    graph.text(35,42,'Что изменилось на одно событие',26,weight=700)
    graph.text(35,75,'2025  /  I полугодие и III квартал 2026     •     чистый результат в R     •     пропуски дают ноль',17,SLATE)
    graph.text(35,119,'Сравнение',15,SLATE)
    graph.text(368,119,'Событий',15,SLATE,'end')
    graph.text(1058,119,'Среднее',15,SLATE,'end')
    pos = lambda v: 655+v*100
    for v in range(-2,4):
        graph.line(pos(v),134,pos(v),406,SLATE if v==0 else GRID,2 if v==0 else 1)
        graph.text(pos(v),426,str(v),15,SLATE,'middle')
    for j,(key,label) in enumerate([('H1','Дальний край − середина'),('H2','Пробой − пропуск'),
                                    ('H2.squeeze','Сжатие − все пробои'),('H1.new','Новые объёмы − все отбои'),
                                    ('H2.new','Новые объёмы − все пробои')]):
        r = d.loc[key]
        y = 161+j*54
        color = TEAL if r.delta>0 else RED
        graph.text(35,y+5,label,17)
        graph.text(365,y+5,int(r.n_candidate+(r.n_reference if '.' in key else 0)),17,INK,'end')
        graph.line(pos(r.delta_adj_lo),y,pos(r.delta_adj_hi),y,SLATE,2)
        graph.line(pos(r.delta_lo),y,pos(r.delta_hi),y,color,7)
        graph.dot(pos(r.delta),y,INK,6)
        graph.text(1058,y+5,f'{r.delta:+.3f}'.replace('.',','),17,color,'end',700)
    graph.text(35,475,'Толстая линия — 95% интервал. Тонкая — с поправкой на 10 оценок. Все скорректированные интервалы включают ноль.',15,SLATE)
    graph.write(out/'effects.svg')
