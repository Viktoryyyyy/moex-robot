"""No market downloads or external checkouts are required for CI."""
from pathlib import Path
from types import SimpleNamespace
import unittest
import xml.etree.ElementTree as ET

import numpy as np
import pandas as pd

from audit593 import sliced
from control593 import digest
from event593 import pre,contact,reaction,flow,timely,classify,FEATURES
from periods593 import funding
from uncertainty593 import effort,one_to_one,brier_scores,Boot


def fixture():
    n = 30
    ts = np.datetime64('2025-05-06T10:05')+np.arange(n)*np.timedelta64(5,'m')
    c = 100.+np.arange(n)*.1
    b = pd.DataFrame(dict(time=ts,oi_ok=True,delta_ok=True,delta=5,doi=-2))
    return SimpleNamespace(o=c-.04,c=c,h=c+.03,l=c-.08,day=np.zeros(n,int),
        ts=ts,bt=ts-np.timedelta64(5,'m'),stamp=ts.astype('datetime64[s]')+np.timedelta64(1,'s'),
        vol=np.full(n,10.),clock=np.arange(n)*5+605,unsafe=np.zeros(n+1,int),
        weekend=np.array([False]),b=b,slots_by_time={})


def mirrored(m):
    a = fixture()
    a.o,a.c,a.h,a.l = -m.o,-m.c,-m.l,-m.h
    a.b['delta'] = -m.b.delta
    return a


class Measurements(unittest.TestCase):
    def test_symmetry(self):
        m = fixture()
        def scores(a,s):
            return dict(**pre(a,15,s,2),**contact(a,15,s,2,s*101.6,.2),
                        **reaction(a,15,17,s,2,s*99.8,s*102.))
        x,y = scores(m,1),scores(mirrored(m),-1)
        self.assertEqual(x.pop('shape'),y.pop('shape'))
        np.testing.assert_allclose(list(x.values()),list(y.values()),equal_nan=True)

    def test_no_future(self):
        m = fixture()
        a = contact(m,15,1,2,101.6,.2)
        b = contact(sliced(m,15),15,1,2,101.6,.2)
        np.testing.assert_allclose(list(a.values()),list(b.values()))
        before = pre(m,15,1,2)
        m.c[15:] = -200.
        after = pre(m,15,1,2)
        for name in FEATURES['A']:
            np.testing.assert_allclose(before[name],after[name])

    def test_v15_clock(self):
        m = fixture()
        self.assertAlmostEqual(pre(m,15,1,2)['v15'],.15)
        self.assertAlmostEqual(pre(m,15,1,2)['v60'],.60)
        m.ts[:13] -= np.timedelta64(5,'m')
        self.assertTrue(np.isnan(pre(m,15,1,2)['v15']))

    def test_systime(self):
        m = fixture()
        self.assertFalse(timely(m,15,15))
        m.stamp[14] = m.ts[15]
        self.assertAlmostEqual(flow(m,15,-1,2,'B')['B_delta'],-.5)
        m.stamp[14] += np.timedelta64(1,'s')
        self.assertTrue(np.isnan(flow(m,15,-1,2,'B')['B_delta']))
        m.stamp[14] = m.ts[13]
        self.assertFalse(timely(m,14,15))

    def test_quality_independent(self):
        m = fixture()
        m.b.loc[14,'oi_ok'] = False
        r = flow(m,15,1,2,'B')
        self.assertTrue(np.isnan(r['B_oi']) and np.isnan(r['B_volume']))
        self.assertEqual(r['B_delta'],.5)
        m.day[15:] = 1
        self.assertTrue(np.isnan(flow(m,15,1,2,'B')['B_delta']))

    def test_slot_history(self):
        m = fixture()
        m.day[14:] = 11
        m.weekend = np.zeros(12,bool)
        m.slots_by_time = {(j,m.b.time.iat[14]):j for j in range(11)}
        m.vol[14] = 20.
        self.assertEqual(flow(m,15,1,2,'B')['B_volume'],2.)
        m.weekend[1:3] = True
        self.assertTrue(np.isnan(flow(m,15,1,2,'B')['B_volume']))

    def test_flat_candle(self):
        m = fixture()
        m.h[15] = m.l[15] = m.o[15] = m.c[15]
        self.assertTrue(np.isnan(contact(m,15,1,2,102.,.5)['wick']))

    def test_cut_c(self):
        m = fixture()
        with self.assertRaises(ValueError):
            reaction(m,15,14,1,2,99.,102.)
        r = reaction(m,15,16,1,2,99.,102.)
        self.assertAlmostEqual(r['remaining'],(m.c[16]-99.)/(102.-m.c[16]+.05))
        m.o[17] = 50.
        self.assertEqual(reaction(m,15,16,1,2,99.,102.)['remaining'],r['remaining'])


class PathOrder(unittest.TestCase):
    def test_tie(self):
        m = fixture()
        m.h[1],m.l[1] = 103.,97.
        self.assertEqual(classify(m,1,5,1,98.,102.,1),('both',-1))
        m.o[1] = 97.
        self.assertEqual(classify(m,1,5,1,98.,102.,1),('far',1))
        m.o[1] = 103.
        self.assertEqual(classify(m,1,5,1,98.,102.,1),('escape',1))

    def test_missing_precedes_open(self):
        m = fixture()
        m.unsafe[2:] = 1
        m.o[1] = 103.
        self.assertEqual(classify(m,1,5,1,98.,102.,1),('gap',-1))

    def test_later_gap(self):
        m = fixture()
        m.h[2] = 104.
        m.unsafe[4:] = 1
        self.assertEqual(classify(m,1,5,1,98.,102.,1),('escape',2))
        self.assertEqual(classify(m,1,2,1,98.,102.,1),('none',-1))
        self.assertEqual(classify(mirrored(m),1,5,-1,-98.,-102.,1),('escape',2))

    def test_no_reuse(self):
        self.assertEqual(list(one_to_one([(1.,2,3),(.1,1,2),(.8,3,4)])),[(1,2),(3,4)])

    def test_effort(self):
        g = pd.DataFrame(dict(j=[1,2,3],B_progress=[.2,.1,.5],B_delta=[.4,.41,.2],
            side=[1,1,-1],weekend=False,y=[0,1,0],block=['a','b','c']))
        n,z = effort(g)
        self.assertEqual((n,len(z),z.gain.iloc[0]),(3,1,1))
        g.loc[1,'weekend'] = True
        self.assertTrue(effort(g)[1].empty)

    def test_missing_cashflows(self):
        x = pd.DataFrame(dict(net=[np.nan,1.],no_funding=[2.,1.5],funding_r=[np.nan,-.5],filled=True))
        self.assertEqual(funding(x,'known').counted.sum(),1)
        self.assertEqual(funding(x,'off').net.sum(),3.5)
        self.assertEqual(funding(x,'missing_off').net.sum(),3.)

    def test_single_class_not_scored(self):
        x = pd.DataFrame(dict(y=[1.,1.,0.],block=['a','b','c'],price=[1.,2.,3.]))
        loss = brier_scores(x,['price'])
        self.assertTrue(np.isnan(loss[2]) and np.isfinite(loss[:2]).all())

    def test_common_weights(self):
        g = pd.DataFrame(dict(fold='a',block=['a1','a1','a2'],j=[0,1,2],value=[5.,1.,3.]))
        b = Boot(g,g)
        r = b.contrast(g,g,'value')
        self.assertEqual((r['left'],r['hi'],r['lo']),(3.,0.,0.))


class Snapshots(unittest.TestCase):
    path = Path(__file__).parent/'results'

    def table(self,name):
        return pd.read_csv(self.path/(name+'.csv'))

    def test_control(self):
        g = self.table('control')
        self.assertTrue(g.matched.all())
        v = g[(g.model=='V2')&(g.period=='OOS')].iloc[0]
        self.assertEqual((v.episodes,v.executions),(18,15))
        self.assertAlmostEqual(v.net,8.693810622,places=7)

    def test_conservation(self):
        x = self.table('annual')
        np.testing.assert_allclose(x.approaches,x.far+x.escape+x['none']+x.gap+x.both+x.censored)
        np.testing.assert_allclose(x.net,x.gross+x.costs+x.funding,atol=1e-7)
        np.testing.assert_allclose(x.no_fund,x.price_all+x.costs_all,atol=1e-7)
        self.assertTrue((x.starts==x.approaches+x.no_approach).all())

    def test_decomposition(self):
        for _,g in self.table('attribution').groupby(['model','funding_mode']):
            a = g.set_index('factor')
            self.assertAlmostEqual(a.drop(index='total').effect.sum(),a.loc['total','effect'],places=7)

    def test_separate_groups(self):
        t = self.table('timing')
        self.assertTrue((t.used+t.resolved<=t.available).all())
        self.assertTrue((t.available<=t.n).all())
        self.assertTrue((t.volume<=t.lagged).all())
        self.assertTrue((t.oi<=t.lagged).all())

    def test_prefix_and_svg(self):
        for key,size in [('prefix',8),('intraday',3)]:
            t = self.table(key)
            self.assertEqual(len(t),size)
            self.assertTrue(t.identical.all())
        for file in ['pair1.svg','pair2.svg','years.svg']:
            self.assertTrue(ET.parse(self.path/file).getroot().tag.endswith('svg'))

    def test_manifest(self):
        import json
        d = json.loads((self.path/'inputs.json').read_text())
        self.assertEqual(digest(self.path.parent/'PROTOCOL.md'),d['protocol'])
        self.assertEqual((d['upstream']['bars'],d['upstream']['dates']),(203322,1227))


if __name__=='__main__':
    unittest.main()
