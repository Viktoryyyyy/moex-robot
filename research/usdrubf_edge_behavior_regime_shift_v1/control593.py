"""Isolated replay of #592. Only the single-entry book is evaluated."""
from pathlib import Path
from itertools import groupby
import hashlib
import json
import sys

import numpy as np
import pandas as pd

REF = '56d91a7682c90673f079bc638b38d0ce886a19c8'
PINS = {
    "README.md": "7b06eb478b42d1c97ee39f221ae433f7d1ad97bc98e1960143bba1a642cfd775",
    "PROTOCOL.md": "1194d3a8e21c04445926ed55c58b5b4e94eeef9e9e1dd2d57557c1a9e9b5890b",
    "bridge591.py": "18de93eefdc3abcc9aded43ab6e6708993ef2a4641abdc0484898272a279da9a",
    "paths591.py": "2719592ac9d1e0dbeffc8cc5fb17d3b96197befb1d84bd29dd287ce57943d18b",
    "detector591.py": "a6e656b7be2fabbd48d583e9a975b85723fbf343304fb6df02b5e5b213424fd4",
    "execution591.py": "b69ad31de36925ba7344e00133e5f06425f81c688bf0be58d5b166405c709ef9",
    "results/inputs.json": "dc7cca83901226124f08e2b44ab6f28e7a9c2113cf66b48d5be5a730be2ced5c",
    "results/frozen.csv": "38df1999d36c43f626abf179ac4f9d87c6df9a24d9d9ab2c7e45a030287229c2",
    "results/performance.csv": "8e0ded6e8772486e68066b23ea06f7df9b5d92b5b975db6ad7dfe8fe3ede3818",
    "results/coverage.csv": "a8117112a96674cf796f169055ebff4549f92295a2604fe30a7e01652e0b799b"
}
OOS = ('2025','26H1','26Q3')
OPTIONS = ('V2','N5','N20')


def digest(path):
    return hashlib.sha256(path.read_bytes().replace(b'\r\n',b'\n')).hexdigest()


def save(data,file):
    pd.DataFrame(data).to_csv(file,index=False,lineterminator='\n',float_format='%.10g')


def market(args):
    source,ref,prior,v1,v2,private,out = args
    for name,sha in PINS.items():
        if digest(v2/name)!=sha:
            raise ValueError('wrong #592 file '+name)
    if private.resolve().is_relative_to(out.resolve()) or out.resolve().is_relative_to(private.resolve()):
        raise ValueError('separate output directories required')
    sys.path.insert(0,str(v2.resolve()))
    import bridge591 as bridge
    cache = private.parent/(private.name+'-check')
    b,d,h,c,paths,_ = bridge.load(source,ref,prior,v1,private,cache)
    if digest(cache/'inputs.json')!=PINS['results/inputs.json'] or (len(b),len(d))!=(203322,1227):
        raise ValueError('snapshot mismatch')
    m = bridge.market(b,d,h,paths)
    out.mkdir(exist_ok=True,parents=True)
    return m,h,c,paths


def cards(m,private=None):
    from detector591 import replay
    models = replay(m)
    if private is not None:
        r = pd.DataFrame([v for x in models.values() for v in x['maps']])
        r['end_fold'] = m.fold[r.end]
        save(r,private/'replayed.csv')
        if digest(private/'replayed.csv')!='46b9c6fc3695a5dd32fbafd084ecd823c9b6ac75c06cc0ca5ac87d523a98283c':
            raise ValueError('maps differ')
    return {k:models[k] for k in OPTIONS}


def single(m,model,paths):
    from execution591 import attempts
    busy = -1
    for j,seq in groupby(model['maps'],key=lambda q:q['episode']):
        group = list(seq)
        orders,busy,_,reason = attempts(m,group,paths,[3],False,busy)
        r = next((o for o in orders if o['rule']=='edge'),{})
        end = max(group[-1]['last'],r.get('plan',-1))
        scope = ('partial' if end>=len(m.c) or group[-1]['reason']=='partial' else
                 'inside' if m.fold[m.day[end]]==m.fold[j] else 'boundary')
        yield j,group,r,reason,scope


def control(m,models,paths,v2,out):
    benchmark = pd.read_csv(v2/'results/performance.csv')
    rows = []
    for name,model in models.items():
        z = [(m.fold[j],r) for j,_,r,_,scope in single(m,model,paths) if scope=='inside']
        for old in benchmark[benchmark.model.eq(name+'.once.edge')].itertuples():
            folds = OOS if old.period=='OOS' else [old.period]
            events = [r for f,r in z if f in folds]
            filled = [r for r in events if r.get('status')=='filled']
            known = [r for r in filled if np.isfinite(r['net'])]
            new = dict(days=np.isin(m.fold,folds).sum(),episodes=len(events),signals=sum(map(bool,events)),
                       trades=len(known),missing=len(filled)-len(known),
                       net=sum(r['net'] for r in known),no_funding_all=sum(r['no_funding'] for r in filled))
            for k,v in new.items():
                np.testing.assert_allclose(v,getattr(old,k),rtol=0,atol=1e-7,err_msg=name+old.period+k)
            rows.append(dict(model=name,period=old.period,**new,executions=len(filled),matched=True))
    save(rows,out/'control.csv')
    return pd.DataFrame(rows)


if __name__=='__main__':
    args = list(map(Path,sys.argv[1:]))
    m,_,_,paths = market(args)
    x = control(m,cards(m,args[-2]),paths,args[-3],args[-1])
    print(x[x.model=='V2'].to_string(index=False))
