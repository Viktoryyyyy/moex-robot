"""Static charts from public aggregates only."""
from html import escape
from pathlib import Path
import sys
import numpy as np
import pandas as pd

INK,TEAL,GOLD,BLUE,GRAY = '#172f44','#007c74','#bf5729','#5176b2','#536778'


class Figure:
    def __init__(self,title,subtitle,height):
        self.xml = [f'<svg xmlns="http://www.w3.org/2000/svg" width="1100" height="{height}" viewBox="0 0 1100 {height}">',
                    '<rect width="100%" height="100%" fill="white"/>',
                    '<g font-family="Arial,DejaVu Sans,sans-serif">']
        self.text(40,46,title,26,INK,700)
        self.text(40,74,subtitle,16)

    def text(self,x,y,t,size=14,color=GRAY,weight=400,anchor='start'):
        self.xml.append(f'<text x="{x:.1f}" y="{y:.1f}" fill="{color}" font-size="{size}" font-weight="{weight}" text-anchor="{anchor}">{escape(str(t))}</text>')

    def rect(self,x,y,w,h,color):
        self.xml.append(f'<rect x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" fill="{color}"/>')

    def save(self,path):
        path.write_text('\n'.join(self.xml+['</g></svg>','']),encoding='utf8',newline='\n')


def centers(out):
    m = pd.read_csv(out/'monthly.csv')
    g = Figure('USDRUBF  /  Цена и центр стоимости','Средние значения по месяцам, руб. за доллар. Каждый дневной центр известен до открытия сессии.',740)
    def X(i):
        return 75+970*i/(len(m)-1)
    def Y(price):
        return 466-(price-50)*5.6
    for level in range(50,111,10):
        g.text(60,Y(level)+5,level,14,GRAY,400,'end')
        g.rect(74,Y(level),978,1,'#e0e5e9')
    for i,k in enumerate(m.date):
        if k.endswith('-01') or not i:
            g.text(X(i),495,k[:4],15,INK,600)
    for k,name,color,weight,pos in [('v120','VWAP 120',BLUE,2,655),('v20','VWAP 20',GOLD,2,280),
                                    ('price','Закрытие D1',INK,3,75),('v60','VWAP 60',TEAL,4,470)]:
        g.rect(pos,109,26,weight,color)
        g.text(pos+36,116,name,16,color,600)
        points = ' '.join(f'{X(i):.1f},{Y(v):.1f}' for i,v in enumerate(m[k]) if pd.notna(v))
        g.xml.append(f'<polyline fill="none" stroke="{color}" stroke-width="{weight}" stroke-linejoin="round" points="{points}"/>')
    a = pd.read_csv(out/'regimes.csv').query("model=='v60'").pivot(index='year',columns='state',values='dates')
    g.text(40,543,'Направление VWAP 60 за пять дат  /  число сессий',18,INK,600)
    for j,(k,n,c) in enumerate([('down','Вниз',BLUE),('stable','Стабильно',TEAL),('up','Вверх',GOLD)]):
        g.rect(672+j*128,531,12,12,c)
        g.text(690+j*128,543,n)
    for i,(year,row) in enumerate(a.iterrows()):
        y = 566+i*26
        g.text(40,y+14,year,14,INK,600)
        x = 90
        for k,color in [('down',BLUE),('stable',TEAL),('up',GOLD)]:
            width = 949*row[k]/row.sum()
            g.rect(x,y,width-2,19,color)
            g.text(x+width/2,y+14,int(row[k]),13,'white',600,'middle')
            x += width
    g.text(40,721,'В 2022 году первые 65 дат отведены на расчёт показателей. Декабрь 2026 года учтён по 28 декабря.')
    g.save(out/'centers.svg')


if __name__=='__main__':
    centers(Path(sys.argv[1]))
