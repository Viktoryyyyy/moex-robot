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
