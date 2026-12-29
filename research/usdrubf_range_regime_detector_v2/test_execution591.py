"""Synthetic runs exercise orders without loading any unmerged PR at collection."""
from types import SimpleNamespace
from pathlib import Path
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET

import numpy as np
import pandas as pd

import execution591 as ex
from metrics591 import totals
from test_detection591 import fixture,card


class ExecutionTests(unittest.TestCase):
    def test_open_skip(self):
        self.assertEqual(ex.entry_status(90,80,90,1,False),'gap_target')
        self.assertEqual(ex.entry_status(81,80,90,1,True),'early_target')
        self.assertEqual(ex.entry_status(91,90,80,-1,False),'gap_stop')
        self.assertEqual(ex.entry_status(89,90,80,-1,False),'filled')

    def test_attempt_wait_and_return(self):
        m,q = fixture(),dict(card(),last=47,reason='age')
        m.c[1:4] = [91,91,88]
        m.h[1:4],m.l[1:4] = [91,91,91],[88,88,88]
        self.assertEqual(ex.bounce(m,q,1,1),(3,'signal'))
        q.update(reason='exit',last=2)
        self.assertEqual(ex.bounce(m,q,1,1),(-1,'break'))
        m.l[1] = 84
        self.assertEqual(ex.bounce(m,q,1,1),(-1,'early_mid'))

    def test_12_bar_limit(self):
        m,q = fixture(),dict(card(),last=47,reason='age')
        m.h[:],m.l[:],m.c[:] = 90,87,89
        m.c[14] = 88.
        self.assertEqual(ex.bounce(m,q,1,1),(-1,'expired'))
        m.c[13] = 88.
        self.assertEqual(ex.bounce(m,q,1,1),(13,'signal'))
        m.bt[2] += np.timedelta64(1,'m')
        self.assertEqual(ex.bounce(m,q,1,1),(-1,'disjoint'))

    def test_repeat_requires_exit_then_center(self):
        m,q = fixture(),dict(card(),first=1,last=47,reason='age')
        m.c[:] = 88
        m.l[:],m.h[:] = 87,88
        m.h[[1,3,6,12,18,23]] = 89.5
        m.c[4] = 84  # During the first position.
        m.c[15] = 84
        def sample(m,p,q,i,s,rule,h):
            return dict(status='filled',xi=i+(1 if rule=='mid' else 6),position=s,si=i)
        with patch.object(ex,'fill',side_effect=sample):
            rows,end,_,_ = ex.attempts(m,[q],None,[3],True,-1)
            self.assertEqual([v['touch'] for v in rows],[1,1,18,18])
            self.assertEqual(end,25)
            rows,_,_,_ = ex.attempts(m,[q],None,[3],False,-1)
            self.assertEqual(len(rows),2)
            self.assertFalse(ex.attempts(m,[q],None,[3],True,10)[0])

    def test_intrabar_stop_and_time_open(self):
        m = fixture()
        q = dict(card(),model='V2',episode=1,version=1,last=47,reason='age',
                 exit_side=0,first=0)
        m.o[2],m.h[2],m.l[2] = 82,91,77
        m.unknown = np.zeros(48)
        def cross(o,h,l,s,stop,goal):
            return ('both',stop,False)
        helpers = SimpleNamespace(hit=cross,deadline=lambda m,d:3)
        p = SimpleNamespace(payoff=lambda m,r:dict(net=-1,risk=4.05))
        with patch.dict('sys.modules',execution589=helpers):
            r = ex.fill(m,p,q,1,1,'edge',1)
            self.assertEqual((r['reason'],r['exit'],r['uncertain']),('both',78,True))
            helpers.deadline = lambda m,d:2
            r = ex.fill(m,p,q,1,1,'edge',1)
            self.assertEqual((r['reason'],r['exit']),('time',82))

    def test_missing_rate_excludes_episode(self):
        e = pd.DataFrame(dict(episode=[1,2,3]))
        t = pd.DataFrame(dict(episode=[1,1,2],net=[2,np.nan,-1],status='filled',ei=[3,6,7]))
        a,b = totals(e,t)
        self.assertEqual(a.value.tolist(),[-1.,0.])
        self.assertEqual(len(b),1)


class Aggregates(unittest.TestCase):
    folder = Path(__file__).parent/'results'

    def test_old_control(self):
        self.assertEqual(len(pd.read_csv(self.folder/'control.csv')),23)
        q = pd.read_csv(self.folder/'coverage.csv')
        x = q[(q.model=='V1')&(q.period=='OOS')].iloc[0]
        self.assertEqual((x.dates,x.maps,x.episodes),(459,20,20))

    def test_quality_accounting(self):
        q = pd.read_csv(self.folder/'quality.csv')
        self.assertTrue((q.approaches==q.far+q.escape+q.none+q.both+q.gap).all())
        self.assertTrue((q.held<=q.episodes).all())
        self.assertTrue((q.episodes<=q.versions).all())
        self.assertTrue((q.approaches<=q.episodes).all())

    def test_ordinal(self):
        p = pd.read_csv(self.folder/'performance.csv')
        order = pd.read_csv(self.folder/'ordinal.csv')
        for period,g in order.groupby('period'):
            for rule,z in g.groupby('rule'):
                r = p[(p.period==period)&(p.model=='V2.repeat.'+rule)].iloc[0]
                self.assertEqual(z.trades.sum(),r.trades)
                self.assertAlmostEqual(z.net.sum(),r.net,places=6)

    def test_costs(self):
        p = pd.read_csv(self.folder/'performance.csv')
        np.testing.assert_allclose(p.net,p.gross+p.funding+p.costs,atol=1e-7)
        np.testing.assert_allclose(p.net+p.costs,p.stress,atol=1e-7)
        np.testing.assert_allclose(p.net+.4*p.costs,p.tick,atol=1e-7)
        self.assertTrue((p.known<=p.episodes).all())

    def test_same_panel(self):
        p = pd.read_csv(self.folder/'performance.csv')
        g = p[p.model.str.contains('common')&p.period.eq('OOS')]
        self.assertTrue(g.groupby(g.model.str.split('.').str[1]).trades.nunique().eq(1).all())

    def test_svgs(self):
        for path in self.folder.glob('*.svg'):
            self.assertTrue(ET.parse(path).getroot().tag.endswith('svg'))


if __name__=='__main__':
    unittest.main()
