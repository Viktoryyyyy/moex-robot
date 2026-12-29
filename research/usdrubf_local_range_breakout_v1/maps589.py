"""Public SVGs contain only derived summaries, never a bar dump."""
from html import escape
from pathlib import Path
import sys

import numpy as np
import pandas as pd

from sources589 import CASES, read, market
from detector589 import run_detector, summarize

INK = '#182f46'
TEAL = '#00756e'
RED = '#b64029'
SLATE = '#51677d'
GRID = '#d9e2ec'
STATES = dict(drift='#ae8acb',reset='#acbccc',tests='#e2a848',coverage='#e76a51',ok=TEAL,live=TEAL)


class Chart:
    def __init__(self,h,title):
        self.data = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1100 {h}" '
                     f'width="1100" height="{h}" font-family="Arial, sans-serif">'
                     f'<title>{escape(title)}</title><rect width="100%" height="100%" fill="white"/>']

    def text(self,x,y,label,size=15,color=INK,anchor='start',weight=400):
        self.data.append(f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" fill="{color}" '
                         f'text-anchor="{anchor}" font-weight="{weight}">{escape(str(label))}</text>')

    def line(self,x,y,x2,y2,color=GRID,w=1):
        self.data.append(f'<path d="M{x:.1f} {y:.1f}L{x2:.1f} {y2:.1f}" stroke="{color}" stroke-width="{w}"/>')

    def rect(self,x,y,w,h,color):
        self.data.append(f'<rect x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" fill="{color}"/>')

    def dot(self,x,y,color=INK,r=3):
        self.data.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{r}" fill="{color}"/>')

    def write(self,path):
        path.write_text('\n'.join(self.data+['</svg>','']),encoding='utf8',newline='\n')


def label(day):
    return day[-2:]+'.'+day[5:7]


def render(m,r,e,x,out):
    r = r[r.model=='N10'].set_index('j')
    e = e[e.model=='N10']
    for num,(a,z) in enumerate(CASES,1):
        title = label('2026-'+a)+' – '+label('2026-'+z)+'   /   2026'
        chart = Chart(422,title)
        chart.text(34,38,title,24,INK,weight=700)
        y = x[x.label==a]
        n = len(y)
        live = y[y.active>0]
        chart.text(1060,36,f'Активных дат {len(live)} из {n}   ·   покрытие баров {y.active.sum()/y.bars.sum():.1%}',
                   17,TEAL,'end',700)
        chart.text(34,66,'USDRUBF   /   МСК     •     медиана и 10–90% закрытий дня     /     зелёная полоса — доступные границы',16,SLATE)
        dist = m.b[m.b.date.isin(y.date)].groupby('date').close.quantile([.1,.5,.9]).unstack()
        lo = np.floor(np.nanmin([dist[.1].min(),y.L.min()])*2)/2
        hi = np.ceil(np.nanmax([dist[.9].max(),y.U.max()])*2)/2
        scale = lambda v: 280-(v-lo)*182/(hi-lo)
        dx = 972/n
        for v in np.linspace(lo,hi,5):
            chart.line(90,scale(v),1062,scale(v))
            chart.text(77,scale(v)+5,f'{v:.2f}',14,SLATE,'end')
        if lo<=82.5<=hi:
            chart.line(90,scale(82.5),1062,scale(82.5),'#bd8742',1.6)
            chart.text(1066,scale(82.5)+4,'★',14,'#a57321')
        prev = None
        for j,row in enumerate(y.itertuples()):
            left = 90+j*dx
            cx = left+dx/2
            if row.active:
                right = left+dx*row.active/row.bars
                chart.rect(left,scale(row.U),right-left,scale(row.L)-scale(row.U),'#ccf2e8')
                for v in (row.U,row.L):
                    chart.line(left,scale(v),right,scale(v),TEAL,3)
                q = r.loc[row.rid]
                if q.h2>=0 and q.end==row.j:
                    chart.dot(right,scale(row.U if q.direction==1 else row.L),RED,5)
            low,mid,high = dist.loc[row.date]
            if prev is not None:
                chart.line(*prev,cx,scale(mid),'#8fa5b5',1.4)
            prev = (cx,scale(mid))
            chart.line(cx,scale(low),cx,scale(high),SLATE,2)
            chart.dot(*prev)
            chart.rect(left,297,dx-1,9,STATES.get(row.state,GRID))
            if j%int(np.ceil(n/12))==0:
                chart.text(cx,326,label(row.date),13,SLATE,'middle')
        for j,(key,caption) in enumerate([('ok','активен'),('reset','новое окно'),('drift','дрейф'),
                                          ('tests','мало тестов'),('coverage','мало часов')]):
            chart.rect(36+j*160,352,13,13,STATES[key])
            chart.text(57+j*160,364,caption)
        chart.dot(859,359,RED,5)
        chart.text(873,364,'пробой  ·  ★ 82,50')
        tags = [f'{label(q.date)}   {q.L:.2f}–{q.U:.2f}' for q in r.loc[live.rid.unique()].itertuples()]
        chart.text(35,399,'Распознано    '+('     /     '.join(tags) if tags else 'ни одного диапазона'),16,TEAL,weight=700)
        chart.write(out/f'flat{num}.svg')


if __name__=='__main__':
    args = list(map(Path,sys.argv[1:]))
    b,d,h,_,paths,_ = read(*args,detector_only=True)
    m = market(b,d,h,paths)
    r,e,days = run_detector(m)
    render(m,r,e,summarize(m,r,e,days,*args[-2:]),args[-1])
