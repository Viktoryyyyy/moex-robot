"""Offline regression tests, no secrets, Git checkout of dependencies or feeds."""
from types import SimpleNamespace
from pathlib import Path
import xml.etree.ElementTree as ET
import unittest
import numpy as np
import pandas as pd

from detector589 import bounds, hours_by_day, visits, observe, tick
from execution589 import hit, post_mid, deadline, factors, scenario
from sources589 import classify, valid_minutes, FOLDS
from stats589 import Blocks, paired, select, verdict


def synthetic(prices):
    c = np.asarray(prices,float)
    ts = pd.date_range('2026-04-01 10:00',periods=len(c),freq='5min').to_numpy(dtype='datetime64[m]')
    return SimpleNamespace(c=c,h=c.copy(),l=c.copy(),o=c.copy(),ts=ts,bt=ts-np.timedelta64(5,'m'),
                           day=np.zeros(len(c),int),first=[1],n=1,weekend=[False],dates=['2026-04-01'],
                           b=pd.DataFrame({'unsafe':np.zeros(len(c),int)}))


def watch(prices,change=None):
    q = dict(L=80.,U=90.,C=85.,band=1.,W=10.,j=0)
    m = synthetic(prices)
    if change:
        change(m)
    log = observe(m,q,len(m.c)-1)
    return q,log


class TestRange(unittest.TestCase):
    def test_needs_midpoint(self):
        self.assertEqual(visits([10,10,7,9,5,9,7,9],9,5,1),[0,5])
        self.assertEqual(visits([1,2,4,1,5,1],1,5,-1),[0,5])

    def test_short_hour(self):
        ts = pd.date_range('2026-01-01 09:05',periods=20,freq='5min')
        b = pd.DataFrame(dict(ts=ts,time=ts.time,date='2026-01-01',close=np.arange(20)))
        self.assertEqual(hours_by_day(b,pd.DataFrame(index=['2026-01-01']))[0][0].tolist(),[11])

    def test_channel_only_removes_repeat_requirement(self):
        hours = [np.array([1.,1.,1.,1.,1.,1.,1.,1.]) for _ in range(10)]
        self.assertEqual(bounds(hours,10,1)[0],'narrow')
        hours[0] = np.array([0.]*5+[1.]*3)
        hours[-1] = np.array([1.]*3+[2.]*5)
        self.assertEqual(bounds(hours,10,1)[0],'narrow')
        for j in [0,1,8,9]:
            hours[j] = np.array([0. if j<2 else 2.]*8)
        self.assertEqual(bounds(hours,10,1)[0],'drift')
        self.assertEqual(bounds(hours,10,1,True)[0],'drift')
        self.assertEqual(bounds([np.arange(5)]*10,10,1)[0],'coverage')

    def test_round(self):
        self.assertAlmostEqual(tick(80.001,1),80.01)
        self.assertAlmostEqual(tick(80.009,-1),80.)
        self.assertAlmostEqual(tick(81.000000000001,1),81.)

    def test_one_attempt(self):
        q,log = watch([85,90.5,88,85,89,88,90.2,91,92])
        self.assertEqual((q['approach'],q['h1'],q['h2'],q['last']),(1,2,7,7))
        self.assertTrue(q['fake'])
        self.assertEqual(len([x for x in log if x[1]=='touch']),2)

    def test_gap_breaks_confirmation(self):
        def shift(m):
            m.ts[2:] += np.timedelta64(5,'m')
            m.bt[2:] += np.timedelta64(5,'m')
        q,_ = watch([85,91,91,91],shift)
        self.assertEqual((q['h1'],q['failed'],q['h2']),(-1,'disjoint',3))

    def test_conflict_and_cancel(self):
        q,_ = watch([85,90.2,91,88])
        self.assertEqual((q['failed'],q['h2']),('breakout',2))
        self.assertEqual(watch([85,89,85,89,87])[0]['failed'],'mid_before')
        self.assertEqual(watch([85,89,92,87])[0]['failed'],'stop_before')
        self.assertEqual(watch([85]+[89]*13+[87])[0]['failed'],'timeout')

    def test_future_does_not_move_breakout(self):
        q,log = watch([85,80,82,79,78])
        self.assertEqual(watch([85,80,82,79,78,96,50]),(q,log))

    def test_both_approaches(self):
        def span(m):
            m.h[1],m.l[1] = 90,80
        self.assertEqual(watch([85,85,88],span)[0]['failed'],'both')


class TestExecution(unittest.TestCase):
    def test_double_hit(self):
        self.assertEqual(hit(85,95,70,1,80,90),('both',80,False))
        self.assertEqual(hit(85,95,70,-1,90,80),('both',90,False))

    def test_open_precedes_extremes(self):
        self.assertEqual(hit(79,95,70,1,80,90),('stop',79,True))
        self.assertEqual(hit(91,95,70,1,80,90),('target',91,True))

    def test_skip_gap_and_partial(self):
        m = synthetic([85,90,88,84,85])
        m.unsafe = np.zeros(6)
        m.remove = m.add = m.simple = m.shift = m.atr = np.ones(1)
        m.fold = ['dev']
        m.bt[-1] = np.datetime64('2026-04-01T23:35')
        q = dict(j=0,age=0,L=80,U=90,W=10,C=85,band=1,wa=1,edge=1,h1=2,
                 model='N10',fold='dev',block='dev-0',date='2026-04-01',fake=False)
        self.assertEqual(scenario(m,None,q,'H1','edge',1)['status'],'gap_target')
        m.o[3] = 93
        self.assertEqual(scenario(m,None,q,'H1','edge',1)['status'],'gap_stop')
        self.assertEqual(scenario(m,None,q,'H1','edge',3)['scope'],'partial')

    def test_sequence_after_mid(self):
        m = synthetic([81.5,85,82,81,89])
        r = dict(position=1,target=89,ei=0,xi=3,exit_open=False)
        q = dict(L=80,U=90,C=85,band=1)
        self.assertEqual(post_mid(m,q,r),'origin')
        m.b.loc[2,'unsafe'] = 1
        self.assertEqual(post_mid(m,q,r),'gap_after')
        m.b.loc[2,'unsafe'] = 0
        m.l[1],m.h[1],m.o[1] = 80,89,82
        self.assertEqual(post_mid(m,q,r),'ambiguous')

    def test_slot_classes(self):
        self.assertEqual(classify('2025-01-13',845,False,False),'pause')
        self.assertEqual(classify('2026-03-23',845,True,False),'no_trade')
        self.assertEqual(classify('2026-03-23',845,True,True),'source')
        self.assertEqual(classify('2026-03-23',845,False,True),'unknown')

    def test_invalid_minute(self):
        row = ['2025-01-03 10:00:00','2025-01-03 10:00:59',82,83,81,82,4]
        data = dict(columns='begin end open high low close volume'.split(),data=[row])
        self.assertEqual(valid_minutes('2025-01-03',600,620,data)[605][-1],4)
        data['data'].append(row)
        with self.assertRaises(ValueError):
            valid_minutes('2025-01-03',600,620,data)

    def test_timing(self):
        m = synthetic([84,85,86])
        m.remove = m.add = m.simple = m.shift = m.atr = np.ones(1)
        m.stamp = m.ts+np.timedelta64(6,'m')
        self.assertTrue(np.isnan(factors(m,dict(wa=1,C=85),'H2',2,1)['delta']))
        self.assertEqual(deadline(m,0),len(m.o))

    def test_funding_boundaries(self):
        from replay589 import funding_check
        rows = pd.DataFrame(dict(tradedate=['2026-03-20','2026-03-23','2026-03-24'],
                                 swaprate=[.1,-.03,np.nan]))
        def check(a,z,s):
            return funding_check(rows,np.datetime64(a),np.datetime64(z),s)
        self.assertEqual(check('2026-03-20T18:50','2026-03-23T23:50',1),(-.1,0,1))
        self.assertEqual(check('2026-03-20T19:00','2026-03-23T23:51',-1),(-.03,0,1))
        self.assertEqual(check('2026-03-21','2026-03-22',1),(0,0,0))
        self.assertTrue(np.isnan(check('2026-03-24','2026-03-25',1)[0]))

    def test_pairs_and_zero(self):
        m = SimpleNamespace(fold=np.array(FOLDS),block=np.array(FOLDS))
        x = pd.DataFrame(dict(j=[0,1],block=['dev','valid'],net=[2.,-1.],status='filled'))
        a = select(x,x.j==0)
        b = select(x,x.j>=0)
        self.assertEqual(paired(Blocks(m),a,b,'test','all')['delta'],.5)
        self.assertEqual(a.value.tolist(),[2,0])

    def test_power_floor(self):
        row = dict(trades=29,trade_lo=1,trade_adj_lo=1,stress=1,without_range=1,profitable=3)
        self.assertEqual(verdict(row,dict(delta_lo=1,delta_adj_lo=1),50,50),'INSUFFICIENT_EVIDENCE')


class PublishedChecks(unittest.TestCase):
    folder = Path(__file__).parent/'results'

    def test_gaps_and_power(self):
        gaps = pd.read_csv(self.folder/'gaps.csv')
        self.assertEqual(gaps.slots.sum(),9310)
        decision = pd.read_csv(self.folder/'decisions.csv')
        self.assertEqual(len(decision),5)
        self.assertTrue((decision.trades<30).all())
        self.assertEqual(set(decision.verdict),{'INSUFFICIENT_EVIDENCE'})

    def test_exact_paired_effect(self):
        data = pd.read_csv(self.folder/'paired.csv')
        rows = data[data.pairs>0]
        np.testing.assert_allclose(rows.delta,(rows.paired_candidate-rows.paired_control)/rows.pairs,
                                   rtol=1e-6,atol=1e-8)

    def test_accounting(self):
        data = pd.read_csv(self.folder/'performance.csv')
        np.testing.assert_allclose(data.net,data.gross+data.funding+data.costs,atol=1e-7)
        np.testing.assert_allclose(data.stress,data.net+data.costs,atol=1e-7)
        self.assertTrue((data.trades+data.missing+data.skips==data.events).all())

    def test_same_entries(self):
        data = pd.read_csv(self.folder/'performance.csv')
        common = data[data.model.str.contains('common')]
        self.assertEqual(common.groupby(['period',common.model.str.split('.').str[0]]).events.nunique().max(),1)

    def test_svg_and_truncations(self):
        for key in ['flat1','flat2','flat3','flat4','effects']:
            self.assertTrue(ET.parse(self.folder/(key+'.svg')).getroot().tag.endswith('svg'))
        data = pd.read_csv(self.folder/'prefix.csv')
        self.assertEqual(len(data),6)
        self.assertTrue(data.identical.all())


if __name__=='__main__':
    unittest.main()
