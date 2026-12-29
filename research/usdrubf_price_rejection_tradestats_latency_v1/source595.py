"""Restore pinned checkouts off-line. Never write to any of the reference trees."""
from pathlib import Path
import sys
import hashlib
import json
import pandas as pd
import numpy as np

REF = '2a4a3a2231e813649108cfc7ca78716035f24df3'
ROOT = Path(__file__).parent
OOS = ['2025','26H1','26Q3']
MODELS = ['V2','N5','N20']


def sha(p):
    return hashlib.sha256(p.read_bytes().replace(b'\r\n',b'\n')).hexdigest()


def save(data,p):
    pd.DataFrame(data).to_csv(p,index=False,lineterminator='\n',float_format='%.9g')


def load(args,verify=False):
    src,ref,prev,v1,v2,v3,private,out = args
    if private.resolve().is_relative_to(out.resolve()) or out.resolve().is_relative_to(private.resolve()):
        raise ValueError('separate public and private outputs required')
    pins = json.loads((ROOT/'pins595.json').read_text())
    for name,digest in pins.items():
        if sha(v3/name)!=digest:
            raise ValueError('wrong #594 input '+name)
    sys.path.insert(0,str(v3.resolve()))
    from control593 import market,cards,control
    from event593 import assemble
    base = private.parent/(private.name+'-control')
    dependencies = [src,ref,prev,v1,v2,private,base]
    if verify:
        from run593 import run
        m,models,z = run(dependencies,True)
        for name,digest in pins.items():
            if name.startswith('results/') and sha(base/Path(name).name)!=digest:
                raise ValueError('control mismatch '+name)
    m,h,centers,paths = market(dependencies)
    models = cards(m,private)
    control(m,models,paths,v2,base)
    z = assemble(m,models,paths)
    from control593 import save as original
    original(z,private/'events.csv')
    source = json.loads((v3/'results/inputs.json').read_text())
    if sha(private/'events.csv')!=source['events'] or sha(private/'replayed.csv')!=source['maps']:
        raise ValueError('episode or map drift')
    out.mkdir(exist_ok=True,parents=True)
    info = dict(project='MOEX_Bot',ref594=REF,pins594=sha(ROOT/'pins595.json'),
                protocol595=sha(ROOT/'PROTOCOL.md'),source=source)
    (out/'inputs.json').write_text(json.dumps(info,indent=2)+'\n',encoding='utf-8',newline='\n')
    x = z[(z.model=='V2')&z.approach&(z.fold!='final')]
    benchmark = pd.read_csv(v3/'results/timing.csv')
    rows = []
    for cut in ['A','B','C']:
        for k in ['far','escape','none','gap']:
            g = x[x.outcome==k]
            y = g[g[cut]>=0]
            r = benchmark[(benchmark.window=='pool')&(benchmark['cut']==cut)&(benchmark.outcome==k)].iloc[0]
            d = dict(n=len(g),available=len(y),used=y['use'+cut].sum(),current=y[cut+'_live'].sum(),
                     lagged=y[cut+'_lagged'].sum(),**{v:y[cut+'_'+v].count() for v in ['volume','delta','oi']})
            if any(r[a]!=b for a,b in d.items()):
                raise ValueError('clock mismatch')
            rows.append(dict(cut=cut,outcome=k,**d,rejection_B=g.rejection.median()))
    save(rows,out/'control.csv')
    if not np.array_equal([len(x),*(x.outcome.eq(k).sum() for k in ['far','escape','none','gap'])],
                          [42,8,22,11,1]):
        raise ValueError('labels')
    return m,h,centers,paths,models,z


def windows(z):
    pool = z[z.fold!='final']
    return [('pool',pool),('early',pool[~pool.fold.isin(OOS)]),('late',pool[pool.fold.isin(OOS)]),
            ('final',z[z.fold=='final']),('upper',pool[pool.side==1]),('lower',pool[pool.side==-1])]
