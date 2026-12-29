"""Offline tests run without market arrays, credentials or the #586 checkout."""
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
from centers587 import build, bucket, label, signals, weighted, sha
from paths587 import (Market, cashflow, clear_clock, deadline, entry, exit_order,
                      hit, passage, payoff, scope, tick, trades)
from stats587 import Blocks, interval, pair, select, verdicts
del sys.path[0]


def fixture(days=16):
    dt = pd.date_range('2025-01-10',periods=days,freq='D').strftime('%Y-%m-%d')
    seq = np.repeat(dt,2)
    ts = pd.to_datetime(seq+' '+np.tile(['10:05','23:40'],days))
    t = pd.DataFrame(dict(date=seq,ts=ts,open=101.,close=101.,high=101.40,low=100.70,
                          volume=30,gap=0,valid=True,vwap=101.))
    d = pd.DataFrame(dict(bars=2,close=101.,volume=60,atr=1.),index=dt)
    m = Market(t,d,pd.DataFrame(dict(tradedate=dt,swaprate=.05)))
    for key in ('o','h','l','c','bt'):
        setattr(m,key,getattr(m,key).copy())
    return m


def sample():
    return dict(j=0,C=100.,A=1.,E=101.,B=102.,s=1,group='stable')


class TestCenter(unittest.TestCase):
    def test_boundaries(self):
        self.assertEqual(label(-.25,4),('stable','stable'))
        self.assertEqual(label(.25,-1),('stable','stable'))
        self.assertEqual(label(-.251,-1),('down','following'))
        self.assertEqual(label(.251,-1),('up','opposite'))
        self.assertEqual(label(.251,0),('up','zero'))
        self.assertEqual(bucket(np.array([82.25,82.75])).tolist(),[0,1])

    def test_new_and_dropped_dates(self):
        prices = pd.Series([90.]*5+[100.]*10+[110.]*5+[900.])
        volume = pd.Series([2.]*5+[1.]*10+[4.]*5+[800.])
        c,mid = weighted(prices*volume,volume,15)
        self.assertAlmostEqual(c.iloc[15],95.)
        self.assertAlmostEqual(c.iloc[20],3200/30)
        self.assertAlmostEqual(mid.iloc[20],100.)

    def test_cutoff_and_tie(self):
        m = fixture(160)
        b,d = m.b.copy(),m.d.copy()
        b['vwap'] = np.tile([82.,83.],160)
        b['close'] = b.vwap
        d['close'] = 83.
        x = build(b,d)
        self.assertEqual(x['poc'].C.iloc[60],82.)
        self.assertAlmostEqual(x['median'].C.iloc[60],82.5)
        self.assertTrue(x['v60'].M.iloc[:65].isna().all())
        b.loc[b.index>=280,['close','vwap','volume']] = [500.,500.,80]
        d.iloc[140:,d.columns.get_loc('close')] = 500.
        d.iloc[140:,d.columns.get_loc('volume')] = 160
        for key,a in build(b,d).items():
            pd.testing.assert_frame_equal(a.iloc[:140],x[key].iloc[:140])
            self.assertEqual(a.C.iloc[140],x[key].C.iloc[140])

    def test_ineligible_volume_keeps_median(self):
        m = fixture(80)
        m.b.loc[0,'valid'] = False
        self.assertEqual(set(build(m.b,m.d)),{'median'})

    def test_rearm_requires_new_center_after_lock(self):
        dev = [1.,.5,.7,-1.]+[.1]*10+[1.,1.2,.4,1.]
        self.assertEqual(np.flatnonzero(signals(dev)).tolist(),[3,17])
        self.assertFalse(signals([.1,np.nan,1.]).any())
        self.assertEqual(np.flatnonzero(signals([0,1]+[0]*11+[1])).tolist(),[1,13])


class TestPaths(unittest.TestCase):
    def test_unknown_order_vs_open(self):
        self.assertEqual(hit(1,100,102,101,103,99),'ambiguous')
        self.assertEqual(hit(1,100,102,102,103,99),'adverse')
        self.assertEqual(hit(-1,102,100,103,104,99),'center')
        self.assertEqual(hit(-1,102,100,101,102,100.1),'center')

    def test_adverse_first_later_return(self):
        m = fixture()
        m.h[2],m.l[4],m.h[4] = 103.,99.,200.
        a = passage(m,sample(),1)
        self.assertEqual((a['outcome'],a['no_return']),('adverse',1))
        z = passage(m,sample(),3)
        self.assertEqual((z['outcome'],z['no_return'],z['pre_return']),('adverse',0,2.))

    def test_partial_and_boundary(self):
        m = fixture(5)
        m.fold[3] = '26H1'
        self.assertEqual(scope(m,1,3),'boundary')
        self.assertEqual(passage(m,sample(),5)['outcome'],'censored')
        self.assertEqual(passage(m,sample(),1)['outcome'],'none')

    def test_confirmation_is_strict_and_causal(self):
        m = fixture()
        self.assertEqual(entry(m,sample())['status'],'unconfirmed')
        m.c[3],m.c[5] = 101.3,101.2
        self.assertEqual(entry(m,sample())['ei'],6)
        m.c[3] = 100.9
        self.assertEqual(entry(m,sample())['ei'],4)
        m.l[2] = 99.8
        self.assertEqual(entry(m,sample())['status'],'cancel_center')
        m.h[2] = 102.2
        self.assertEqual(entry(m,sample())['status'],'cancel_ambiguous')

    def test_entry_gaps_both_directions(self):
        m = fixture()
        for s in (1,-1):
            q = dict(sample(),s=s,C=101.-s,B=101.+s)
            m.c[3] = 101.-.1*s
            for direction,status in [(1,'gap_stop'),(-1,'gap_target')]:
                m.o[4] = 101.+s*direction*1.1
                self.assertEqual(entry(m,q)['status'],status)

    def test_actual_exit_and_stop_priority(self):
        m = fixture()
        m.c[3] = 100.9
        order = entry(m,sample())
        m.h[4],m.l[4] = 104.,98.
        first = exit_order(m,order,5)
        self.assertEqual((first['reason'],first['exit']),('stop_first',102.))
        m.o[4] = 101.
        m.h[4],m.l[4] = 101.1,100.9
        for price,reason in [(103.,'stop_gap'),(99.,'target_gap')]:
            m.o[5] = price
            fill = exit_order(m,order,5)
            self.assertEqual((fill['exit'],fill['reason']),(price,reason))
            r = payoff(m,dict(order,**fill))
            m.h[5],m.l[5] = 999.,1.
            self.assertEqual(r,payoff(m,dict(order,**fill)))

    def test_absolute_and_relative_deadlines(self):
        m = fixture()
        m.c[3] = 100.9
        row = {t['mode']:t for t in trades(m,sample())}
        self.assertEqual(row['main']['xi'],m.last[5])
        self.assertEqual(row['hold5']['xi'],m.last[6])
        self.assertEqual(row['hold1']['xi'],m.last[2])
        self.assertEqual(row['hold10']['xi'],m.last[11])
        self.assertEqual(len({t['ei'] for t in row.values()}),1)
        self.assertEqual(deadline('2026-03-20'),np.datetime64('2026-03-20T18:35'))
        self.assertEqual(deadline('2026-11-04'),np.datetime64('2026-11-04T18:35'))

    def test_no_unobservable_final_close(self):
        m = fixture()
        m.c[3] = 100.8
        m.bt[m.last[5]] -= np.timedelta64(15,'m')
        t = exit_order(m,entry(m,sample()),5)
        self.assertEqual((t['xi'],t['carryover']),(m.first[6],1))

    def test_clearing_and_unknown_rates(self):
        clock = clear_clock(['2026-03-20','2026-03-23'])
        values = np.array([.05,-.08])
        self.assertEqual(clock[0],np.datetime64('2026-03-20T18:50'))
        self.assertEqual(clock[1],np.datetime64('2026-03-23T23:50'))
        self.assertEqual(cashflow(clock,values,clock[0],clock[1],1),(-.05,0,1))
        self.assertEqual(cashflow(clock,values,clock[0]+1,clock[1],-1),(0,0,0))
        self.assertEqual(cashflow(clock,values,clock[0]+1,clock[1]+1,-1),(-.08,0,1))
        values[1] = np.nan
        self.assertTrue(np.isnan(cashflow(clock,values,clock[1],clock[1]+1,1)[0]))

    def test_tick_and_initial_risk(self):
        self.assertEqual(tick(82.502,1),82.5)
        self.assertEqual(tick(82.502,-1),82.51)
        m = fixture()
        m.c[3] = 100.8
        m.o[4] = 101.25
        t = trades(m,sample())[0]
        self.assertAlmostEqual(t['risk'],.80)
        self.assertAlmostEqual(t['net'],t['price_r']+t['funding_r']+t['costs_r'])
        self.assertAlmostEqual(t['stress'],t['net']+t['costs_r'])


class TestStatistics(unittest.TestCase):
    def test_pair_and_missing(self):
        df = pd.DataFrame(dict(status=['filled','filled','filled','cancel_center'],
                               net=[1.,-2.,np.nan,np.nan],candidate=[True,False,True,False],
                               block=['2025-0','2025-1','2025-1','2025-2']))
        bs = Blocks(SimpleNamespace(block=df.block.to_numpy(),fold=np.repeat('2025',4)),'2025')
        t = pair(df,bs)
        self.assertEqual(t['known'],3)
        self.assertAlmostEqual(t['gain'],2/3)
        self.assertTrue(np.isnan(interval(bs.means(df.iloc[:1],[1]),'x')['x_lo']))

    def test_aggregates_reproduce_decisions(self):
        read = lambda name: pd.read_csv(HERE/'results'/(name+'.csv'))
        out = verdicts(read('differences'),read('performance'),read('paired'))
        pd.testing.assert_frame_equal(out[out.role=='primary'].reset_index(drop=True),read('decisions'),check_dtype=False)
        self.assertEqual(sha((HERE/'PROTOCOL.md').read_bytes().replace(b'\r\n',b'\n')),read('audit').protocol_sha.iloc[0])
        self.assertTrue(read('prefix').identical.all())
        a = read('outcomes')
        self.assertTrue((a.n==a.wins+a.adverse+a.none+a.ambiguous).all())
        perf = read('performance')
        k = perf[(perf.period=='OOS')&(perf.model=='v60')&(perf['mode']!='main')]
        self.assertTrue((k.groupby('arm').filled.nunique()==1).all())

    def test_panel_accounting(self):
        read = lambda name: pd.read_csv(HERE/'results'/(name+'.csv'))
        counts = read('eligibility')
        oos = counts.loc[counts.fold.isin(['2025','26H1','26Q3']) & counts.scope.eq('inside')]
        keys = ['model','mode']
        totals = oos[oos.status=='filled'].groupby(keys).rows.sum()
        perf = read('performance')
        base = perf[(perf.period=='OOS') & perf.arm.isin(['base','EMA'])].copy()
        base.loc[base.arm=='EMA','mode'] = 'EMA'
        for row in base.itertuples():
            self.assertEqual(totals.get((row.model,row.mode),0),row.filled)
        funnel = read('funnel')
        reasons = ['cancel_center','cancel_adverse','cancel_ambiguous','unconfirmed']
        self.assertTrue((funnel.events==funnel[reasons].sum(axis=1)+funnel.confirmed).all())
        self.assertTrue((funnel.confirmed==funnel.gap_target+funnel.gap_stop+funnel.filled).all())
        priced = perf[perf.n>0]
        np.testing.assert_allclose(priced.price+priced.funding+priced.costs,priced.net,atol=1e-8)


if __name__=='__main__':
    unittest.main()
