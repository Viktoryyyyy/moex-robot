"""Offline causal fixtures and public report reconciliation. No API calls."""
from pathlib import Path
from types import SimpleNamespace
import sys
import unittest
import json
import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE),str(HERE.parents[1]/'src')]
from inputs import admit, sha
from zones import Profile, cell, episodes, normalized, classify, BALANCE, REACTION, TRANSIT, THIN
from execution import clearing, execute, excursions, funding, signal_candidates
from study585 import evaluate
del sys.path[:2]


def bars(prices):
    ts = pd.date_range('2024-01-05 10:05',periods=len(prices),freq='5min')
    v = np.array(prices,float)
    return pd.DataFrame(dict(tradedate=ts.strftime('%Y-%m-%d'),tradetime=ts.strftime('%H:%M:%S'),
                             secid='USDRUBF',pr_low=v-.01,pr_open=v,pr_close=v,pr_high=v+.01,
                             vol=20,vol_b=12,vol_s=8,trades=2,pr_vwap=v,val=v*20000))


def market(prices,grid=None):
    c = np.array(prices)
    t = SimpleNamespace(c=c,o=c.copy(),l=c-.01,h=c+.01,first=[0,0],last=[0,len(c)-1],
                        start=np.ones(len(c),bool),join=np.ones(len(c),bool),late=np.zeros(len(c),bool),
                        dates=['2026-01-05','2026-01-06'],ts=np.arange(len(c)),grid=lambda j,w:grid or {0:BALANCE})
    return t


class ZoneTests(unittest.TestCase):
    def test_edges(self):
        self.assertEqual(cell(np.array([82.249,82.25,82.7499,82.75]),.5).tolist(),[-1,0,0,1])
        self.assertEqual(normalized(np.array([.1,.75,1.,10.])).tolist(),[.25,.5,.5,2.])

    def test_source_units(self):
        raw = bars([75.,77.])
        raw.loc[0,'pr_vwap'] *= 1000
        b = admit(raw,'USDRUBF')
        self.assertTrue(b.valid.all())
        self.assertEqual(b.vwap.tolist(),[75.,77.])
        raw.loc[0,'vol_b'] = 2
        self.assertFalse(admit(raw,'USDRUBF').valid.all())

    def test_no_duplicate_wrong_identity_or_zero(self):
        b = bars([82.,83.])
        for bad in [pd.concat([b,b]),b.assign(secid='Si'),b.assign(vol=0),b.assign(pr_low=90)]:
            with self.assertRaises(ValueError):
                admit(bad,'USDRUBF')

    def test_break_censor_and_direction(self):
        c = np.array([-1,-1,-1,0,0,1,1,1,0,-1,-1,-1])
        day = np.zeros(len(c),int)
        cont = np.ones(len(c),bool)
        e = episodes(c,day,cont)
        self.assertEqual(e[e.k==0].result.tolist(),[1,1])
        self.assertEqual(e[e.k==0].side.tolist(),[1,-1])
        self.assertEqual(e[e.k==0].accept.tolist(),[1,1])
        cont[6] = False
        self.assertEqual(episodes(c,day,cont).iloc[0].result,0)

    def test_speed_uses_third_close_and_only_confirmed_passages(self):
        for tail,accepted in [([82.95],1),([82.60],0),([],0)]:
            x = admit(bars([82.1]*3+[82.45,82.85,82.90]+tail),'USDRUBF')
            p = Profile(x,.50)
            row = p.stats(p.events.loc[p.events.k==0],1)
            self.assertEqual(row['exit2_n'],1)
            self.assertAlmostEqual(row['exit2_rub_min'],.50/10)
            self.assertEqual(row['pass_n'],accepted)
            self.assertEqual(row['confirmed_30'],accepted)
            if accepted:
                self.assertAlmostEqual(row['pass_rub_min'],.50/15)
            else:
                self.assertTrue(np.isnan(row['pass_rub_min']))

    def test_no_one_bar_reentry_or_false_passage(self):
        c = np.array([-1,-1,-1,0,1,0,-1,-1,0])
        e = episodes(c,np.zeros(len(c),int),np.ones(len(c),bool))
        e = e.loc[e.k==0]
        self.assertEqual(e.result.tolist(),[-1])
        self.assertEqual(e.dwell.tolist(),[2])

    def test_sparse_is_not_transit(self):
        args = [np.array([x]) for x in (3,90,2,2,0,2,2)]
        self.assertEqual(classify(*args)[0],THIN)
        self.assertEqual(classify(*[np.array([x]) for x in (20,200,6,8,1,6,4)])[0],TRANSIT)

    def test_rolling_prefix_and_no_future_volume_veto(self):
        frames = []
        for j in range(7):
            day = str((pd.Timestamp('2023-02-01')+pd.Timedelta(days=j)).date())
            frames.append(bars([82.1]*3+[82.4]*5+[82.1]*3).assign(tradedate=day))
        b = admit(pd.concat(frames,ignore_index=True),'USDRUBF')
        p = Profile(b.iloc[:-11],.5)
        b.loc[len(b)-1,'valid'] = False
        b.loc[len(b)-1,'volume'] = 100000
        q = Profile(b,.5)
        np.testing.assert_array_equal(p.rolling(5),q.rolling(5)[:7])
        np.testing.assert_array_equal(p.window(1,6)['vol'],q.window(1,6)['vol'])
        self.assertEqual(q.window(2,7)['vol'].sum(),0)

    def test_breakout_and_retest_have_different_clocks(self):
        m = market([82.60,82.81,82.91,82.76,82.92],{0:BALANCE,1:TRANSIT,2:REACTION})
        q = signal_candidates(m,1,.5)
        self.assertEqual(q['H2']['si'],2)
        self.assertEqual(q['H2R']['si'],3)
        self.assertEqual(q['H2']['target'],83.25)
        self.assertEqual(execute(m,dict(q['H2'],target=82.92))['ei'],3)
        m.grid = lambda j,w:{0:BALANCE,1:THIN,2:REACTION}
        self.assertNotIn('H2',signal_candidates(m,1,.5))

    def test_failed_breakout_long_short_and_midpoint(self):
        for prices,side in [([82.30,82.10,82.36],1),([82.70,82.90,82.66],-1)]:
            m = market(prices)
            self.assertEqual(signal_candidates(m,1,.5)['H1']['side'],side)
            m.c[2] = 82.5
            self.assertNotIn('H1',signal_candidates(m,1,.5))

    def test_first_eligible_open_and_stop_priority(self):
        m = market([82.30,82.10,82.36,82.35,82.38])
        order = signal_candidates(m,1,.5)['H1']
        m.l[3],m.h[3] = 81.,83.
        t = execute(m,order)
        self.assertEqual((t['ei'],t['xi'],t['reason']),(3,3,'stop'))
        self.assertEqual(excursions(m,t)[1],0)
        m.join[3] = False
        self.assertIsNone(execute(m,order))

    def test_adverse_gap_and_no_post_exit_extremes(self):
        m = market([82.30,82.10,82.36,82.35,81.90])
        t = execute(m,signal_candidates(m,1,.5)['H1'])
        self.assertEqual((t['reason'],t['exit']),('gap_stop',81.90))
        before = excursions(m,t)
        m.h[4],m.l[4] = 1000.,1.
        self.assertEqual(excursions(m,t),before)

    def test_clearing_switch_and_no_weekend_accrual(self):
        dates = ['2026-03-20','2026-03-23']
        clock = clearing(dates)
        def cost(a,b):
            return funding(clock,np.array([.1,.2]),np.datetime64(a),np.datetime64(b),-1)
        self.assertEqual(cost('2026-03-20T18:45','2026-03-20T19:10'),(-.1,0,1))
        self.assertEqual(cost('2026-03-20T19:05','2026-03-23T23:50'),(0,0,0))
        self.assertEqual(cost('2026-03-23T19:05','2026-03-24T07:00'),(-.2,0,1))
        self.assertEqual(funding(clock,np.array([.1,np.nan]),clock[0],clock[1]+1,1),(.1,1,2))

    def test_report_matches_protocol_and_gates(self):
        r = HERE/'results'
        info = json.loads((r/'replay.json').read_text())
        self.assertEqual(info['protocol_sha256'],sha((HERE/'PROTOCOL.md').read_bytes().replace(b'\r\n',b'\n')))
        table = pd.read_csv(r/'performance.csv').set_index(['setting','name','period'])
        pd.testing.assert_frame_equal(evaluate(table),pd.read_csv(r/'decisions.csv'))
        self.assertTrue(pd.read_csv(r/'prefix.csv')[['map_identical','ema_identical']].all().all())
        for period in ['OOS','final','all']:
            def row(k):
                return table.loc[('0.5',k,period)]
            self.assertEqual(row('EMA').n,row('H3').n+row('skip').n)
            self.assertAlmostEqual(row('EMA').net,row('H3').net+row('skip').net,places=4)

    def test_profile_conservation(self):
        t = pd.read_csv(HERE/'results/profile.csv')
        for w,a in t.groupby('width'):
            self.assertAlmostEqual(a.time_share.sum(),1,places=5)
            self.assertAlmostEqual(a.vol_share.sum(),1,places=5)
            self.assertTrue((a.visits==a.resolved+a.censored).all())
            np.testing.assert_allclose(a.lower.to_numpy()[1:],a.upper.to_numpy()[:-1])


if __name__=='__main__':
    unittest.main()
