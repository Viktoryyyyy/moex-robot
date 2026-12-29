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


def outcomes(out):
    t = pd.read_csv(out/'outcomes.csv')
    t = t[(t.model=='v60') & (t.side=='both') & (t.group=='all')]
    g = Figure('Какая граница достигнута первой','Число событий по горизонту от закрытия сигнала. Центр и расстояние до дальней границы заморожены.',692)
    for x,title,color in [(40,'Сначала центр',TEAL),(292,'Сначала ещё 1 ATR против',GOLD),(650,'Ни одной границы',GRAY)]:
        g.rect(x,106,15,15,color)
        g.text(x+24,119,title,16,INK)
    for y,period,label in [(167,'all','Вся история'),(391,'OOS','Проверочные окна  /  2025 — сентябрь 2026')]:
        g.text(40,y,label,18,INK,600)
        g.text(1045,y,'Доля возврата первой',14,GRAY,400,'end')
        for j,row in enumerate(t[t.period==period].sort_values('horizon').itertuples()):
            y0 = y+19+j*41
            g.text(40,y0+20,'t + '+str(row.horizon),15,INK,600)
            g.text(153,y0+20,'n = '+str(row.n),14,GRAY,400,'end')
            x = 180
            for n,c in [(row.wins,TEAL),(row.adverse,GOLD),(row.none,GRAY)]:
                if n:
                    w = 713*n/row.n
                    g.rect(x,y0,w-2,29,c)
                    g.text(x+w/2,y0+20,n,15,'white',600,'middle')
                    x += w
            g.text(1045,y0+20,f'{100*row.p:.1f}%'.replace('.',','),16,INK,600,'end')
    g.text(40,609,'За пять сессий в проверочных окнах первым был достигнут центр в 2 случаях из 10.',17,INK,600)
    g.text(40,642,'Вся история включает завершённые межоконные события. Для проверки горизонт должен целиком лежать в одном окне.')
    g.text(40,667,'В этих группах нет неоднозначных двойных касаний. Пропуски внутри дня ограничивают вывод об очередности.')
    g.save(out/'outcomes.svg')


def effects(out):
    a = pd.read_csv(out/'differences.csv').query("horizon==5 and period=='OOS'").set_index('model')
    b = pd.read_csv(out/'paired.csv').query("period=='OOS'").set_index('model')
    g = Figure('Эффект меняет знак при смене центра','Точки — оценки в проверочных окнах. Отрезки — 95% блочные интервалы до поправки. Справа от нуля лучше для фильтра.',550)
    g.text(40,134,'Центр',16,INK,600)
    for x,scale,key,t,table in [(455,1,'delta','Разница вероятностей, п. п.',a),(860,.55,'gain','Прирост на событие, R',b)]:
        g.text(x,134,t,16,INK,600,'middle')
        g.rect(x,155,1,246,GRAY)
        for j,k in enumerate(['v60','v20','v120','median','poc']):
            y = 180+j*50
            if key=='delta':
                g.text(40,y+4,['VWAP 60','VWAP 20','VWAP 120','Медиана 60','Макс. объём 60'][j],16,INK,600 if j==0 else 400)
            r = table.loc[k]
            v,lo,hi = [r[key+suffix] for suffix in ('','_lo','_hi')]
            color = TEAL if j==0 else BLUE
            f = 165/scale
            if np.isfinite(lo):
                g.rect(x+lo*f,y-2,(hi-lo)*f,4,color)
            g.xml.append(f'<circle cx="{x+v*f:.1f}" cy="{y}" r="6" fill="{color}"/>')
            txt = f'{v*100:+.1f}' if key=='delta' else f'{v:+.3f}'
            g.text(x-174,y+5,txt.replace('.',','),14,INK,600,'end')
        for sign in [-1,0,1]:
            tick = str(sign*100) if key=='delta' else f'{sign*scale:g}'.replace('.',',')
            g.text(x+sign*165,428,tick,14,GRAY,400,'middle')
    g.text(40,468,'Слева — вероятность достичь центра раньше дальней границы при стабильном центре минус та же доля при движении вслед.')
    g.text(40,495,'Справа — результат с фильтром минус база на исходное событие, включая нули при пропуске.')
    g.text(40,522,'По медиане одна дата в группе движения вслед. Интервал для разницы не оценивается. В каждой модели менее 30 сделок.')
    g.save(out/'effects.svg')


if __name__=='__main__':
    dest = Path(sys.argv[1])
    centers(dest)
    if (dest/'outcomes.csv').exists():
        outcomes(dest)
        effects(dest)
