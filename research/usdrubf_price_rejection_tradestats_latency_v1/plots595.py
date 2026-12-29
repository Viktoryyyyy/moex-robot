"""Two fixed pairs from #594 plus the sole matched pair of strong flows."""
import numpy as np
from candles595 import contact_flow,ready


def percent(value):
    return f'{100*value:.1f}%'.replace('.',',')


def clock(t):
    return str(t.astype('datetime64[m]'))[11:]


def render(m,z,data,out):
    from maps589 import Chart,TEAL,RED,SLATE,INK,GRID
    from panels593 import choose
    pairs = [(a,b) for _,a,b in choose(z)]
    strong = data[(data.model=='V2')&(data.fold!='final')&(data.cut=='P5')&data.eligible&(data.delta>=.2)]
    match = [(a.j,b.j) for a in strong.itertuples() for b in strong.itertuples()
             if a.j<b.j and a.side==b.side and abs(a.delta-b.delta)<=.10+1e-9
             and max(a.vol/b.vol,b.vol/a.vol)<=1.5 and abs(a.bodyB-b.bodyB)>1e-9]
    (i,j), = match
    cohort = z[(z.model=='V2')&z.j.isin([i,j])].sort_values('y',ascending=False)
    pairs.append(tuple(cohort.itertuples()))
    titles = ['Верхняя граница   /   Ближайшая пара из #594',
              'Нижняя граница   /   Сильный возврат перед уходом',
              'Нижняя граница   /   Почти одинаковая дельта']
    for number,(a,b) in enumerate(pairs,1):
        title = titles[number-1]
        chart = Chart(834,title)
        chart.text(34,41,title,26,INK,weight=700)
        chart.text(34,74,'USDRUBF   •   МСК   /   Наружу — вверх. Вертикаль в долях W. Справа от разрыва ось времени сжата.',17,SLATE)
        last = max(x.when-x.B for x in (a,b))
        cx = lambda k: 230+55*k if k<=4 else 455+580*(k-4)/(last-4)
        ticks = [8,16,24,32,40,48] if last<60 else [20,50,80,110,140,170]
        for n,(r,color,name) in enumerate([(a,TEAL,'Отбой'),(b,RED,'Уход')]):
            i,s = r.B,r.side
            duration = r.when-i
            y = 152+317*n
            cy = lambda v:y+49-130*v
            band = r.b/r.w
            delta = contact_flow(m,i,m.ts[i+1],s)['delta']
            stamp = (m.stamp[i]-m.ts[i])/np.timedelta64(1,'s')
            release = (f'SYSTIME B   +{stamp:.0f} с    •    Дельта к +5   '+percent(delta) if np.isfinite(delta)
                       else 'SYSTIME B позже исхода    •    Дельты к +5 нет')
            if not np.isfinite(delta) and m.stamp[i]<=m.ts[r.when]:
                raise ValueError('check availability legend')
            moment = 'нет C'
            if r.C>=0:
                moment = 'C в '+clock(m.ts[r.C])
                t = ready(m,i-1,r.C)
                moment += '    /    A…C по источнику '+(str(t.astype('datetime64[s]'))[11:]
                          if t<m.ts[r.when] else 'после исхода')
            chart.text(34,y-40,f'{name}   /   {r.date[8:]}.{r.date[5:7]}.{r.date[:4]}    •    B в {clock(m.ts[i])}',
                       19,color,weight=700)
            chart.text(1062,y-40,'Возврат M5   '+percent(r.rejection)+' W     /     '+release,16,SLATE,'end')
            chart.rect(100,cy(0),946,130*band,'#e9f0f9')
            chart.rect(100,cy(-1+band),946,130*band,'#e9f0f9')
            for level,txt in [(.2,'+0,20'),(0,'Край'),(-.5,'−0,50'),(-1+band,'Цель')]:
                chart.line(100,cy(level),1046,cy(level),SLATE if level==0 else GRID,1.2)
                chart.text(88,cy(level)+4,txt,14,SLATE,'end')
            chart.text(1042,y+2,'Исход на баре +'+str(duration)+'    /    '+str(m.ts[r.when])[8:10]+'.'+str(m.ts[r.when])[5:7]+'  '+clock(m.ts[r.when]),15,color,'end',700)
            for k,txt in [(-1,'A'),(0,'B'),(1,'+5 / C' if r.C==i+1 else '+5')]:
                chart.line(cx(k),y+3,cx(k),y+183,'#bdcad7',1.3)
                chart.text(cx(k),y-4,txt,14,INK,'middle',700)
            chart.line(450,y+1,450,y+184,'#a7b8c9',1.5)
            for k in [-2,0,2,4]+[k for k in ticks if k<=last]:
                chart.text(cx(k),y+203,k,14,SLATE,'middle')
            loc = lambda k: s*(m.c[i+k]-r.edge)/r.w
            sample = sorted(set(list(range(-2,5))+list(range(6,duration,3 if last<60 else 7))+[duration-1]))
            pts = [(cx(k),cy(loc(k))) for k in sample]+[(cx(duration),cy(.2 if not r.y else -1+band))]
            for (u,v),(p,q) in zip(pts,pts[1:]):
                chart.line(u,v,p,q,color,2.7)
            chart.dot(*pts[-1],color,6)
            high = s*((m.h[i] if s>0 else m.l[i])-r.edge)/r.w
            low = s*((m.l[i] if s>0 else m.h[i])-r.edge)/r.w
            chart.line(cx(0),cy(high),cx(0),cy(low),INK,2)
            op = cy(s*(m.o[i]-r.edge)/r.w)
            chart.line(cx(0)-8,op,cx(0),op,INK,2)
            chart.line(cx(0)-4,cy(high),cx(0)+4,cy(high),INK,2)
            for k in [-1,0,1]:
                chart.dot(cx(k),cy(loc(k)),INK,4)
            chart.text(101,y+235,moment,16,INK,weight=700)
            chart.text(1044,y+235,'W/ATR   '+f'{r.wa:.2f}'.replace('.',',')+'    •    ATR/цена   '+percent(r.vol),16,SLATE,'end')
        chart.text(34,766,'A — до касания   •   B — бар контакта, штрих слева — открытие   •   +5 — пять минут спустя   •   C — подтверждение',16,INK)
        chart.text(34,796,'Ось X — бары M5 от B. Выборочные закрытия и первый барьер. Доставка клиенту и момент касания внутри B неизвестны.',15,SLATE)
        chart.write(out/f'pair{number}.svg')
