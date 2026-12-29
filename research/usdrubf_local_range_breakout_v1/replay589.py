"""Offline #589 replay. Use -B, with private evidence outside the checkout."""
from pathlib import Path
import sys
import numpy as np
import pandas as pd

from sources589 import read, market, save, sha
from detector589 import run_detector, summarize
from maps589 import render
from execution589 import collect
from stats589 import evaluate, paths_summary
from diagnostics589 import diagnostics, effects

CUTS = ['2024-01-01','2025-01-01','2026-01-01','2026-07-01','2026-10-01','2026-12-28']


def same(x,y,cols):
    pd.testing.assert_frame_equal(x[cols].reset_index(drop=True),y[cols].reset_index(drop=True),
                                  check_dtype=False,atol=1e-10,rtol=1e-10)


def prefixes(m,h,inputs,paths,frozen,r,e,days,ledger,ema):
    checks = []
    for cut in CUTS:
        b = m.b[m.b.date<cut].copy()
        d,_ = inputs.aggregate(b)
        pm = market(b,d,h[h.tradedate<cut].copy(),paths)
        nr,ne,nd = run_detector(pm)
        same(nd,days[days.j<pm.n],list(nd))
        same(ne,e[e.bar<len(b)],list(ne))
        same(nr,r[r.j<pm.n],['model','asof','L','U','C','wa','age','drift','low_tests','high_tests'])
        for event in ['h1','h2','approach']:
            full = r[(r[event]>=0)&(r[event]<len(b))]
            same(nr[nr[event]>=0],full,['model','j',event])
        part = collect(pm,nr,paths)
        settled = part[part.scope!='partial']
        full = ledger[ledger.plan<len(b)]
        cols = [k for k in full if k!='common']
        same(settled,full,cols)
        closed = frozen.replay(b,d)[0]
        keys = ['ei','xi','entry','exit','side','stop']
        same(pd.DataFrame(closed),ema[ema.xi<len(b)],keys)
        checks.append(dict(cut_exclusive=cut,bars=len(b),dates=len(d),ranges=len(nr),
                           h1=(nr.h1>=0).sum(),h2=(nr.h2>=0).sum(),scenarios=len(settled),
                           closed_ema=len(closed),identical=True))
    return checks


def funding_check(h,start,end,side):
    clock = np.array([day+('T18:50' if day<'2026-03-23' else 'T23:50')
                      for day in h.tradedate],dtype='datetime64[m]')
    rates = h.swaprate.to_numpy()[(clock>=start)&(clock<end)]
    return -side*rates.sum(),np.isnan(rates).sum(),len(rates)


def run(source,ref,prev,private,out,verify):
    b,d,h,centers,paths,frozen = read(source,ref,prev,private,out)
    m = market(b,d,h,paths)
    r,e,days = run_detector(m)
    x = summarize(m,r,e,days,private,out)
    render(m,r,e,x,out)
    ledger = collect(m,r,paths)
    ema = paths.ema_reference(m,frozen)
    ema["j"] = m.day[ema.ei.to_numpy()]
    save(ledger,private/'scenarios.csv')
    save(ema,private/'ema.csv')
    for frame in [ledger,ema]:
        f = frame[(frame.status=='filled')&frame.net.notna()]
        for trade in frame[frame.status=='filled'].itertuples():
            fund,missing,count = funding_check(h,np.datetime64(trade.entry_at),
                                               np.datetime64(trade.exit_at),trade.position)
            if (trade.missing,trade.charges)!=(missing,count):
                raise ValueError('clearing reconciliation')
            np.testing.assert_allclose(trade.funding_r,fund/trade.risk,atol=1e-10)
        np.testing.assert_allclose(f.price_r+f.costs_r+f.funding_r,f.net,atol=1e-10)
    boot,main = evaluate(m,ledger,ema,out)
    paths_summary(m,boot,main,out)
    diagnostics(m,r,e,main,boot,out)
    effects(out)
    scopes = ledger[ledger.horizon==3].groupby(['model','rule','fold','scope','status']).size()
    save(scopes.rename('n').reset_index(),out/'boundaries.csv')
    save([dict(file=f,sha256=sha((private/f).read_bytes()))
          for f in ['ranges.csv','days.csv','visits.csv','scenarios.csv','ema.csv']],out/'audit.csv')
    if verify:
        inputs,_ = centers.pin(ref)
        save(prefixes(m,h,inputs,paths,frozen,r,e,days,ledger,ema),out/'prefix.csv')


if __name__=='__main__':
    run(*map(Path,sys.argv[1:6]),verify='--verify' in sys.argv[6:])
