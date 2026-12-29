"""Matched examples in outward coordinates. Derived, sparse points only."""
import numpy as np
from uncertainty593 import pair_distance
from control593 import save


def choose(data):
    g = data[(data.model=='V2')&(data.fold!='final')&data.useA&data.v15.notna()]
    pairs = [(sum(pair_distance(a,b)),a,b) for a in g[g.y==1].itertuples()
             for b in g[g.y==0].itertuples() if a.side==b.side]
    pairs.sort(key=lambda p:(p[0],p[1].j,p[2].j))
    first = pairs[0]
    others = [p for p in pairs if p[1].j!=first[1].j and p[2].j!=first[2].j]
    counter = next((p for p in others if p[1].v15>p[2].v15),None)
    if counter is None:
        counter = next((p for p in others if p[1].rejection<p[2].rejection),None)
    return [first]+([counter] if counter else [])


def num(x,d=2):
    return f'{x:.{d}f}'.replace('.',',')


def examples(m,z,out):
    from maps589 import Chart,TEAL,RED,SLATE,INK,GRID
    summary = []
    for n,(score,a,b) in enumerate(choose(z),1):
        clock = max(v.when-v.B for v in (a,b))
        cx = lambda k: 244+34*k if k<=4 else 380+655*(k-4)/(clock-4)
        title = ('Ближайшая пара   /   верхняя граница' if n==1 else
                 'Контрпример   /   нижняя граница')
        c = Chart(726,title)
        c.text(32,39,title,25,INK,weight=700)
        c.text(32,70,'Наружу — вверх. Закрытия показаны в долях ширины от внешней границы. Точка исхода — касание.',16,SLATE)
        for pos,(v,color,word) in enumerate([(a,TEAL,'Отбой'),(b,RED,'Уход наружу')]):
            top = 139+pos*268
            cy = lambda y: top+48-136*y
            status = 'C через '+str(5*(v.C-v.B))+' мин' if v.C>=0 else 'C отсутствует'
            label = f'{word}    /    {v.date[8:]}.{v.date[5:7]}.{v.date[:4]}    /    {status}'
            c.text(33,top-25,label,18,color,weight=700)
            c.text(1064,top-25,'W/ATR  '+num(v.wa)+'     ATR/цена  '+num(v.vol*100)+'%     v15  '+num(v.v15,3),16,SLATE,'end')
            band = v.b/v.w
            c.rect(98,cy(0),947,136*band,'#eaf1f9')
            c.rect(98,cy(-1+band),947,136*band,'#eaf1f9')
            for val,txt in [(.2,'+0,20'),(0,'Край'),(-.5,'Серед.'),(-1+band,'Цель')]:
                c.line(98,cy(val),1045,cy(val),SLATE if val==0 else GRID,1.2)
                c.text(86,cy(val)+5,txt,14,SLATE,'end')
            for k,letter in [(-1,'A'),(0,'B'),(v.C-v.B,'C')]:
                if k<-4:
                    continue
                c.line(cx(k),top+3,cx(k),top+188,'#c5d2df',1.3)
                c.text(cx(k),top-3,letter,15,INK,'middle',700)
            duration = v.when-v.B
            sample = sorted(set(list(range(-4,5))+list(range(6,duration,3))+[duration-1]))
            points = [(cx(i),cy(v.side*(m.c[v.B+i]-v.edge)/v.w)) for i in sample if i<duration]
            y = .2 if v.y==0 else -1+band
            points.append((cx(duration),cy(y)))
            for (x1,y1),(x2,y2) in zip(points,points[1:]):
                c.line(x1,y1,x2,y2,color,2.6)
            for k in [-1,0,v.C-v.B]:
                if k>=-4:
                    c.dot(cx(k),cy(v.side*(m.c[v.B+k]-v.edge)/v.w),INK,4)
            c.dot(cx(duration),cy(y),color,6)
            c.text(1040,top+1,'Исход через '+str(duration)+' бар.',14,color,'end',700)
            c.line(cx(4),top+2,cx(4),top+185,'#a7b8c9',1)
            for k in [-4,0,4,*range(12,clock+1,10)]:
                c.text(cx(k),top+210,str(k),13,SLATE,'middle')
        c.text(34,655,'A — до касания     B — контакт     C — подтверждение отбоя     •     ноль на оси времени — бар B',16,INK)
        c.text(34,685,'Первые ±4 бара крупнее. Далее каждое третье закрытие. Ось — наблюдаемые 5m бары, включая переходы дат.',15,SLATE)
        c.write(out/f'pair{n}.svg')
        summary.append(dict(pair=n,side=a.side,distance=score,far_speed=a.v15,escape_speed=b.v15,
                            far_return=a.rejection,escape_return=b.rejection,far_signal=a.C>=0,escape_signal=b.C>=0,
                            far_bars=a.when-a.B,escape_bars=b.when-b.B))
    save(summary,out/'examples.csv')


def annual_chart(out):
    import pandas as pd
    from maps589 import Chart,TEAL,RED,SLATE,INK,GRID
    v = pd.read_csv(out/'annual.csv')
    v = v[v.model=='V2'].set_index('period')
    c = Chart(565,'Изменение по годам')
    c.text(32,42,'Первый отбой   /   результат на 100 дат',26,weight=700)
    c.text(32,75,'Одинаковая шкала риска, без отбора по результату. Проверочный период заканчивается в сентябре 2026.',16,SLATE)
    c.text(33,126,'Период',16,SLATE)
    c.text(240,126,'Входы / подходы',16,SLATE,'middle')
    c.text(399,126,'Цели / стопы',16,SLATE,'middle')
    scale = lambda x: 700+x*112
    for k in [-1,0,1,2]:
        c.line(scale(k),138,scale(k),462,SLATE if k==0 else GRID,1.3)
        c.text(scale(k),126,str(k)+'R',15,SLATE,'middle')
    for j,(key,label) in enumerate([('2022','2022 с 26.04'),('2023','2023'),('2024','2024'),('2025','2025'),
                                     ('JanSep26','2026 I–IX'),('final','2026 X–28.XII')]):
        y = 163+54*j
        r = v.loc[key]
        if j in (3,5):
            c.line(32,y-26,1064,y-26,'#a8bbc9',1.5)
        color = TEAL if r.net100>0 else RED
        c.text(32,y+5,label,17,INK,weight=700)
        c.text(240,y+5,f'{int(r.trades)} / {int(r.approaches)}',17,INK,'middle')
        c.text(399,y+5,f'{int(r.target)} / {int(r.stop)}',17,INK,'middle')
        c.rect(min(scale(0),scale(r.net100)),y-7,abs(112*r.net100),14,color)
        c.dot(scale(r.off100),y,INK,5)
        c.text(1063,y+5,num(r.net100),17,color,'end',700)
    c.rect(32,493,26,10,TEAL)
    c.text(70,505,'С известным фандингом',16,INK)
    c.dot(401,498,INK,5)
    c.text(419,505,'Все исполнения без фандинга',16,INK)
    c.text(32,540,'В 2022 году у двух исполнений ставки неизвестны. Последние 85 дат показаны отдельно.',16,SLATE)
    c.write(out/'years.svg')
