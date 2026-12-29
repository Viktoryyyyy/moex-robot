"""Small causal tests. No previous worktrees or market data required."""
from types import SimpleNamespace
import unittest
import numpy as np
import pandas as pd

from detector591 import (Variant,confirmed,full,scan,balance,regime,cluster,similar,rearmed)
from paths591 import ordering,approach


def fixture(count=48):
    ts = np.arange(np.datetime64('2026-01-12T08:05'),np.datetime64('2026-01-12T08:05')+
                   np.timedelta64(count*5,'m'),np.timedelta64(5,'m'))
    price = np.full(count,85.)
    return SimpleNamespace(clock=485+np.arange(count)*5,c=price,h=price.copy(),l=price.copy(),
                           o=price.copy(),day=np.zeros(count,int),ts=ts,bt=ts-np.timedelta64(5,'m'),
                           last=np.array([count-1]),first=np.array([0]),n=1,
                           dates64=np.array(['2026-01-12'],dtype='datetime64[m]'),
                           unsafe=np.zeros(count+1,int))


def card():
    return dict(j=0,L=80.,U=90.,C=85.,W=10.,band=1.)


class TestDetection(unittest.TestCase):
    def test_er_as_of(self):
        d = pd.DataFrame(dict(close=np.arange(20.),low=np.arange(20.),high=np.arange(20.)+2))
        er,ov = regime(d,5)
        self.assertTrue(np.isnan(er[5]))
        self.assertEqual((er[6],ov[6]),(1.,.5))
        d.loc[6,'close'] = -3
        self.assertEqual(regime(d,5)[0][6],1.)
        d['close'] = 2.
        self.assertTrue(np.isnan(regime(d,5)[0]).all())

    def test_hysteresis(self):
        self.assertEqual(balance(.5,.4,2,False),'efficiency')
        self.assertEqual(balance(.5,.4,2,True),'hold')
        self.assertEqual(balance(.65,.4,2,True),'off')
        self.assertEqual(balance(.1,.8,3.6,True),'off')
        self.assertEqual(balance(np.nan,.8,1,True),'unknown')

    def test_pivot_waits_for_right_neighbor(self):
        x = [1,4,1,3.9]
        self.assertIsNone(cluster(x,1,4,1))
        self.assertEqual(cluster(x+[1],1,4,1),(-2,abs(3.95-4),3.95,4))

    def test_confirmation_delay(self):
        m,q = fixture(),card()
        m.c[:] = 91
        for rule,first in [('M5',1),('H1',23),('H4',47),('D1',47)]:
            self.assertFalse(any(confirmed(m,q,k,rule,0,1) for k in range(first)))
            self.assertTrue(confirmed(m,q,first,rule,0,1))
        self.assertFalse(confirmed(m,q,23,'H1',12,1))

    def test_missing_whole_hour(self):
        m,q = fixture(),card()
        m.c[:] = 91.
        m.clock[12:] += 60
        for values in [m.bt,m.ts]:
            values[12:] += np.timedelta64(1,'h')
        self.assertTrue(full(m,11,12) and full(m,23,12))
        self.assertFalse(confirmed(m,q,23,'H1',0,1))
        self.assertTrue(confirmed(m,q,35,'H1',0,1))

    def test_gap_and_night(self):
        m,q = fixture(),card()
        m.c[:] = 91
        m.bt[0] -= np.timedelta64(5,'m')
        self.assertFalse(full(m,11,12))
        self.assertFalse(confirmed(m,q,23,'H1',0,1))
        self.assertFalse(confirmed(m,q,47,'H4',0,1))
        m.day[1:] = 1
        self.assertFalse(confirmed(m,q,1,'M5',0,1))

    def test_return_before_exit(self):
        m,q = fixture(),card()
        m.h[:4],m.c[:4] = 92,91
        m.h[12:],m.c[12:] = 92,91
        wait = np.zeros(48,bool)
        log = scan(m,q,Variant(n=1,regime=False),None,wait)
        self.assertEqual([x[1] for x in log],['attempt','return','attempt','exit'])
        self.assertTrue(wait[4] and not wait[5])
        self.assertEqual((q['last'],q['U']),(35,90.))

    def test_never_sticks(self):
        m,q = fixture(),card()
        scan(m,q,Variant(n=1,regime=False),None,np.zeros(48,bool))
        self.assertEqual((q['reason'],q['last']),('age',47))

    def test_two_date_expiry(self):
        m,q = fixture(),card()
        m.day[24:] = 1
        m.n,m.last,m.first = 2,[23,47],[0,24]
        m.dates64 = np.array(['2026-01-12','2026-01-13'],dtype='datetime64[m]')
        m.h[:],m.c[:] = 92,91
        scan(m,q,Variant(n=2,rule='H4',regime=False),None,np.zeros(48,bool))
        self.assertEqual(q['reason'],'timeout')

    def test_episode_lock(self):
        q = dict(card(),end=3,reason='exit')
        self.assertTrue(similar(q,dict(card(),j=5,L=84.,U=94.),10))
        self.assertFalse(similar(q,dict(card(),j=14),10))
        self.assertFalse(similar(q,dict(card(),j=5,L=84.1,U=94.1),10))
        closes = np.array([85,85,85,85,85,85])
        self.assertFalse(rearmed(q,closes,4))
        self.assertTrue(rearmed(q,closes,5))

    def test_unordered(self):
        m,q = fixture(),card()
        m.h[1],m.l[1] = 93,80
        self.assertEqual(approach(m,q,1),2)
        self.assertEqual(ordering(m,1,3,1,81,92,0)[0],'both')
        m.o[1] = 93
        self.assertEqual(ordering(m,1,3,1,81,92,0)[0],'escape')
        m.unsafe[2:] = 1
        self.assertEqual(ordering(m,1,3,1,81,92,0)[0],'gap')


if __name__=='__main__':
    unittest.main()
