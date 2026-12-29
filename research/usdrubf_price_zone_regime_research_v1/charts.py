"""Aggregate-only SVG diagnostics. No individual bars, trades or external assets."""
from html import escape
from pathlib import Path
import sys
import numpy as np
import pandas as pd
from zones import LABEL

INK = '#152e43'
MUTED = '#526879'
TEAL = '#087a74'
GOLD = '#bf5a25'
COLORS = ['#f3f5f7','#c8d0d9','#978abe','#00877c','#eda852','#bd4c58']
NAMES = ['Нет close','Мало данных','Смешанная','Баланс','Реакция','Транзит']


class SVG:
    def __init__(self,title,note,height=700):
        self.parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="1160" height="{height}" viewBox="0 0 1160 {height}">',
                      '<rect width="100%" height="100%" fill="white"/>',
                      '<g font-family="DejaVu Sans, Arial, sans-serif">']
        self.text(36,44,title,26,INK,700)
        self.text(36,73,note,15)

    def text(self,x,y,label,size=14,fill=MUTED,weight=400,anchor='start'):
        self.parts.append(f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" fill="{fill}" font-weight="{weight}" text-anchor="{anchor}">{escape(str(label))}</text>')

    def box(self,x,y,w,h,fill):
        self.parts.append(f'<rect x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" fill="{fill}"/>')

    def legend(self,y=111):
        for i,(name,color) in enumerate(zip(NAMES,COLORS)):
            self.box(38+i*178,y-13,18,14,color)
            self.text(63+i*178,y,name)

    def save(self,path):
        path.write_text('\n'.join(self.parts+['</g></svg>','']),encoding='utf8')


def main(root,out):
    def read(name):
        return pd.read_csv(out/(name+'.csv'))

    def grid(name):
        return read(name).loc[lambda x:x.width==.5].sort_values('center',ascending=False)

    a, s = grid('profile'),grid('spot_early')
    g = SVG('Где задерживалась цена', 'USDRUBF  ·  26.04.2022 — 28.12.2026  /  сетка 0,50 руб.  /  вся история, только диагностика',825)
    g.legend()
    for x,t in [(92,'Доля времени по close'),(470,'Доля объёма по VWAP бара'),(830,'Класс по годам')]:
        g.text(x,154,t,17,INK,700)
    for j in range(5):
        for x in (92,470):
            g.text(x+j*73,182,str(j)+'%',12)
            g.box(x+j*73,190,1,548,'#e6eaef')
        g.text(827+j*59,182,2022+j,13)
    years = grid('annual').set_index(['year','center']).zone.to_dict()
    for i,t in enumerate(a.itertuples()):
        y = 190+i*4.6
        color = COLORS[list(LABEL).index(t.zone)]
        if t.center % 5 == 0 or t.center == 82.5:
            g.text(73,y+6,f'{t.center:g}',13,INK,600,'end')
        if t.center == 82.5:
            g.box(77,y-1,1040,7,'#ffde9d')
        g.box(80,y,8,4.6,color)
        g.box(92,y,t.time_share*7300,3.7,TEAL)
        g.box(470,y,t.vol_share*7300,3.7,INK)
        for j in range(5):
            z = years.get((2022+j,t.center),'empty')
            g.box(827+j*59,y,53,4.7,COLORS[list(LABEL).index(z)])
    g.text(36,777,'82,50 выделено по предварительной гипотезе. Цветная метка слева показывает класс за весь период.',15,INK)
    g.text(36,801,'Объём отнесён к одной цене бара. Время измерено только по имеющимся пятиминуткам.',14)
    g.save(out/'profile.svg')

    g = SVG('Смещение зон по времени','USDRUBF  /  последние 60 завершённых дат на конец каждого месяца  /  линия — средняя цена закрытия D1 за месяц',724)
    g.legend()
    snap = np.load(root/'maps-0.50.npz')
    dates = pd.to_datetime(snap['dates'])
    d = pd.read_csv(root/'fo_D1.csv')
    months = d.groupby(dates.to_period('M')).agg(end=('close',lambda x:x.index.max()+1),avg=('close','mean'))
    def y(v):
        return 150+(112-v)*8
    dx = 1030/len(months)
    for tick in range(55,111,5):
        g.text(77,y(tick)+5,tick,14,anchor='end')
        g.box(89,y(tick),1030,1,'#ebeff2')
    line = []
    for i,(m,t) in enumerate(months.iterrows()):
        x = 89+dx*i
        if m.month == 1 or not i:
            g.text(x,673,m.year,14,INK,700)
        for k,z in zip(snap['ks'],snap['60'][int(t.end)]):
            if z:
                g.box(x,y(82.5+k/2+.25),dx+.1,4.1,COLORS[z])
        line.append(f'{x+dx/2:.1f},{y(t.avg):.1f}')
    g.box(89,y(82.5),1030,1.5,GOLD)
    g.text(77,y(82.5)+5,'82,5',13,GOLD,700,'end')
    g.parts.append('<polyline fill="none" stroke="#102c47" stroke-width="2.6" points="'+' '.join(line)+'"/>')
    g.text(36,707,'Первая карта доступна после 60 дат. Зоны показаны на дату расчёта и становятся доступны со следующей сессии.')
    g.save(out/'migration.svg')

    g = SVG('Исторический спот и переходы фьючерса','Слева — отдельный USD000UTSTOM до 26.04.2022. Справа — последовательность классов USDRUBF по соседним датам.',708)
    g.legend()
    g.text(87,162,'Спот  /  доля времени, 0,50 руб.',17,INK,700)
    g.text(522,162,'USDRUBF  /  следующий класс, % строки',17,INK,700)
    for i,t in enumerate(s.itertuples()):
        y0 = 202+i*3.4
        if t.center%5 == 0:
            g.text(75,y0+4,t.center,13,anchor='end')
        g.box(86,y0,9,3.45,COLORS[list(LABEL).index(t.zone)])
        g.box(99,y0,330*t.time_share/s.time_share.max(),2.9,INK)
    g.text(99,189,'0%',12)
    g.text(425,189,f'{100*s.time_share.max():.1f}%',12,anchor='end')
    z = read('transitions').query('window==60').set_index(['source','target'])
    for i,k in enumerate(LABEL):
        g.text(648,245+i*60,NAMES[i],14,INK,500,'end')
        g.text(696+i*76,196,['Пусто','Мало','Смеш.','Баланс','Реакция','Транзит'][i],12,INK,500,'middle')
        g.box(658+i*76,204,74,6,COLORS[i])
        for j,v in enumerate(LABEL):
            r = z.loc[(k,v),'rate']
            empty = z.loc[k]['count'].sum()==0
            g.box(658+j*76,213+i*60,74,58,TEAL if r>.5 else '#c1e4dc' if r>.15 else '#f0f4f6')
            g.text(696+j*76,248+i*60,'—' if empty else f'{100*r:.1f}',15,'white' if r>.5 else INK,500,'middle')
    g.text(38,659,'Последнее закрытие каждой даты отнесено к карте, известной до начала сессии. Окно 60 дат.',15)
    g.text(38,684,'Строка без переходов отмечена прочерком. Объём старого спота не используется.',15)
    g.save(out/'context.svg')


if __name__ == '__main__':
    main(*map(Path,sys.argv[1:]))
