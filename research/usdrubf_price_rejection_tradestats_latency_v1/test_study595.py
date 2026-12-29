"""Synthetic paths and published aggregates only. No SSH, network or unmerged imports."""
import json
from types import SimpleNamespace as Box
import unittest
import xml.etree.ElementTree as ET

import numpy as np
import pandas as pd
from source595 import ROOT,sha
from candles595 import (aligned,interval,contact_flow,shape,snapshot,ready,
                        next_open,assemble,usable)
from score595 import forward
from latency595 import FIELDS,older,revisions
from sample595 import summary
from waiting595 import missed,timing

OUT = ROOT/'results'


def fixture():
    t = np.datetime64('2025-08-01T10:05')+np.arange(30)*np.timedelta64(5,'m')
    p = np.full(len(t),100.)
    return Box(ts=t,bt=t-np.timedelta64(5,'m'),stamp=t.astype('datetime64[s]')+np.timedelta64(1,'s'),
               day=np.zeros(30,int),clock=np.arange(30)*5+605,weekend=np.zeros(30,bool),
               o=p.copy(),h=p+1,c=p+.5,l=p-1,vol=p.copy(),unknown=np.zeros(30,int),
               b=pd.DataFrame(dict(time=t,delta_ok=True,oi_ok=True,delta=25,doi=-8)),slots_by_time={})


def event():
    return Box(B=4,C=5,w=10.,side=1,edge=101.,wa=1.5,b=1.,target=92.)


def touch(o,h,l,side,stop,target):
    if o<=stop or o>=target:
        return ('stop' if o<=stop else 'target',o,True)
    if l<=stop:
        return ('both' if h>=target else 'stop',stop,False)
    return ('target' if h>=target else 'none',target,False)


def examples():
    return pd.DataFrame(dict(B=[1,4,7,10,13],horizon=[3,6,10,12,15],
                             j=[0,1,2,3,4],y=[1.,0.,1.,1.,0.],a=np.arange(5.),b=[0.,1.,2.,3.,4.]))


class ClockTests(unittest.TestCase):
    def test_release_is_in_seconds(self):
        m = fixture()
        self.assertFalse(usable(m,4,m.ts[4]))
        self.assertTrue(usable(m,4,m.stamp[4]))
        self.assertEqual(next_open(m,m.ts[4]),5)
        self.assertEqual(next_open(m,m.stamp[4]),6)

    def test_bad_stamp(self):
        m = fixture()
        for t in [np.datetime64('NaT'),m.bt[4]]:
            m.stamp[4] = t
            self.assertTrue(np.isnat(ready(m,0,6)))
            self.assertFalse(usable(m,4,m.ts[-1]))

    def test_old_never_uses_current_or_other_date(self):
        m = fixture()
        m.stamp[1] = m.ts[6]
        m.day[4:] = 1
        np.testing.assert_array_equal(older(m.ts,m.stamp,m.day,0)[:6],[-1,0,0,2,-1,4])
        self.assertEqual(older(m.ts,m.stamp,m.day,60)[1],0)

    def test_previous_delta_is_not_contact_delta(self):
        m = fixture()
        m.b.loc[3,'delta'] = -10
        self.assertTrue(np.isnan(contact_flow(m,4,m.ts[4],1)['delta']))
        self.assertEqual(contact_flow(m,4,m.ts[5],-1)['delta'],-.25)
        m.b.loc[4,'oi_ok'] = False
        self.assertTrue(np.isnan(contact_flow(m,4,m.ts[5],-1)['oi']))
        m.vol[4] = 0
        self.assertTrue(all(np.isnan(x) for x in contact_flow(m,4,m.ts[5],1).values()))

    def test_slot_history_must_have_ten_available(self):
        m = fixture()
        m.day[12] = 12
        m.slots_by_time = {(i,m.b.time.iat[12]):i for i in range(12)}
        m.weekend[:2] = True
        m.vol[12] = 300
        self.assertEqual(contact_flow(m,12,m.ts[13],1)['volume'],3.)
        m.stamp[10] = m.ts[17]
        self.assertTrue(np.isnan(contact_flow(m,12,m.ts[13],1)['volume']))

    def test_revision_and_timestamp_change_separately(self):
        x = pd.DataFrame(2.,index=range(4),columns=FIELDS)
        x['systime'] = '2025-01-01'
        y = x.copy()
        y.loc[[0,1],'oi_open'] = 5.
        y.loc[[1,2],'systime'] = '2025-01-02'
        z = revisions(x,y)
        self.assertEqual([z[k] for k in ['fields','timestamp','both']],[2,2,1])

    def test_observer_first_appearance_and_revision(self):
        start = '2026-12-29T10:05:00+03:00'
        rows = [dict(scheduled=start)]
        for i in range(3):
            t = start.replace(':00+',f':0{i+1}+')
            rows.append(dict(target=start,status=200,present=i>0,version=i,sent=t,
                             received=t,processed=t,complete=True,source=start))
        z = summary(rows)
        self.assertEqual((z['last_absent_lag'],z['receipt_lag'],z['versions']),(1,2,2))


class Timeframes(unittest.TestCase):
    def test_exact_boundary(self):
        m = fixture()
        self.assertEqual(aligned(m,2,3),(0,2))
        self.assertEqual(aligned(m,3,3),(3,5))
        self.assertEqual(aligned(m,11,12),(0,11))
        self.assertIsNone(aligned(m,29,12))

    def test_day_break_and_missing_bar(self):
        m = fixture()
        m.day[5:] = 1
        self.assertIsNone(aligned(m,4,3))
        self.assertIsNone(interval(m,event(),'P5'))
        m.day[:] = 0
        m.ts[5:] += np.timedelta64(5,'m')
        self.assertIsNone(interval(m,event(),'P15'))
        self.assertIsNone(aligned(m,4,12))

    def test_mirror(self):
        m = fixture()
        x = shape(m,3,5,1,101.,10.,1.5)
        m.h,m.l,m.o,m.c = -m.l,-m.h,-m.o,-m.c
        self.assertEqual(shape(m,3,5,-1,-101.,10.,1.5),x)

    def test_zero_range(self):
        m = fixture()
        m.o[4] = m.h[4] = m.l[4] = m.c[4]
        x = snapshot(m,event(),'M5')
        self.assertTrue(np.isnan(x['location']) and np.isnan(x['wick']))

    def test_late_component(self):
        m = fixture()
        m.stamp[3] = m.ts[11]
        self.assertEqual(snapshot(m,event(),'M15')['source_open'],12)
        self.assertEqual(timing(m,event(),'T5','source'),m.ts[11])

    def test_prefix(self):
        m = fixture()
        before = snapshot(m,event(),'P5')
        for col in [m.o,m.h,m.l,m.c,m.vol]:
            col[6:] = np.nan
        m.stamp[6:] = np.datetime64('NaT')
        after = snapshot(m,event(),'P5')
        np.testing.assert_allclose(list(before.values()),list(after.values()),equal_nan=True)

    def test_outcome_by_cut_and_entry_ceiling(self):
        m,r = fixture(),event()
        x = dict(**vars(r),approach=True,model='V2',fold='dev',block='a',j=7,vol=.01,
                 outcome='far',when=7,hold=0,horizon=20,y=1.,v15=.1,v60=.1,scope='inside',rejection=.05)
        a = assemble(m,pd.DataFrame([x])).set_index('cut')
        self.assertTrue(a.at['P5','eligible'] and a.at['P5','by_entry'])
        self.assertFalse(a.at['P5','source_by_entry'])
        self.assertFalse(a.at['P15','eligible'] or a.at['P15','by_entry'])
        self.assertTrue(a.at['P15','resolved_target'])
        m.o[7] = r.target
        self.assertFalse(assemble(m,pd.DataFrame([x])).set_index('cut').at['P5','ready_before'])


class HistoryTests(unittest.TestCase):
    def test_overlap_purged(self):
        x = forward(examples(),['a'],['a','b'])
        self.assertEqual(x.train.tolist(),[0,1,2,2,4])
        self.assertTrue(x.gain.iloc[:2].isna().all())

    def test_holdout_target_and_future_do_not_affect_prediction(self):
        x = examples()
        first = forward(x,['a'],['a','b'])
        x.loc[3:,'y'] = 0.
        x.loc[4,'b'] = 500.
        other = forward(x.iloc[:4],['a'],['a','b'])
        self.assertEqual(first.plus_p.iat[3],other.plus_p.iat[3])

    def test_shared_history(self):
        x = examples()
        x.loc[0,'b'] = np.nan
        r = forward(x,['a'],['a','b'])
        self.assertEqual(len(r),4)
        self.assertTrue(r.gain.iloc[:3].isna().all())

    def test_reject_duplicates(self):
        x = examples()
        x.loc[1,'j'] = 0
        with self.assertRaises(ValueError):
            forward(x,['a'],['b'])


class WaitingTests(unittest.TestCase):
    def setUp(self):
        self.m = fixture()
        self.order = dict(ei=6,plan=15,position=1,stop=98.,target=102.)

    def reason(self,q):
        return missed(self.m,self.order,q,touch)

    def test_wait_for_c(self):
        r = event()
        r.C = 9
        self.assertEqual(timing(self.m,r,'T5','flow'),self.m.ts[9])
        with self.assertRaises(ValueError):
            self.reason(5)

    def test_delay_and_target(self):
        self.m.h[7] = 103
        self.assertEqual(self.reason(7),'')
        self.assertEqual(self.reason(8),'target')

    def test_gap_open_stop_and_tie(self):
        self.m.h[6],self.m.l[6] = 103,97
        self.assertEqual(self.reason(7),'both')
        self.m.o[6] = 97
        self.assertEqual(self.reason(6),'stop')

    def test_original_deadline(self):
        self.m.h[15] = 103
        self.assertEqual(self.reason(14),'')
        self.assertEqual(self.reason(15),'expired')
        self.assertEqual(self.reason(18),'expired')

    def test_unknown_gap(self):
        self.m.unknown[7] = 1
        self.assertEqual(self.reason(8),'gap')


class Evidence(unittest.TestCase):
    def test_pins(self):
        x = json.loads((OUT/'inputs.json').read_text())
        self.assertEqual(sha(ROOT/'PROTOCOL.md'),x['protocol595'])
        self.assertEqual(sha(ROOT/'pins595.json'),x['pins594'])

    def test_budget_and_verdict(self):
        x = pd.read_csv(OUT/'brier.csv')
        y = x[x.primary]
        self.assertEqual(y.scored.tolist(),[25,6])
        self.assertTrue((y.far+y.escape==y.scored).all())
        self.assertTrue((x.by_C<=x.scored).all())
        self.assertTrue(pd.read_csv(OUT/'decisions.csv').verdict.eq('INSUFFICIENT_EVIDENCE').all())

    def test_unfunded_pairs_and_support(self):
        t = pd.read_csv(OUT/'waiting.csv')
        x = t[(t.model=='V2')&(t.window=='pool')]
        a = x[x['mode']=='original'].iloc[0]
        self.assertEqual((a.reference,a.kept,a.pair_n,a.n),(30,28,40,42))
        v = x[x['mode']=='flow']
        np.testing.assert_allclose(v.matched_price,v.net)
        self.assertTrue((x.filled+x[['target','stop','both','expired','gap','no_delta','incomplete']].sum(axis=1)
                         ==x.reference).all())

    def test_no_zero_for_unknown_rate(self):
        x = pd.read_csv(OUT/'paired.csv')
        v = x[(x.model=='V2')&(x.window=='pool')&(x.cut=='base')].set_index('measure')
        self.assertEqual(v.at['off','n'],42)
        self.assertEqual(v.at['net','n'],40)
        np.testing.assert_allclose(x.result-x.reference,x.kept_change+x.missed+x.unavailable,atol=1e-6)

    def test_graphs(self):
        for i in [1,2,3]:
            root = ET.parse(OUT/f'pair{i}.svg').getroot()
            self.assertIn('SYSTIME',''.join(root.itertext()))
            self.assertFalse(any(e.tag.endswith(('script','image')) for e in root.iter()))
