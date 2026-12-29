"""Keep #590 outside this checkout. Verify pinned files before importing them."""
import hashlib
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

SHA = 'ac528275901774e1e87883df6fab5fbe79cdd1b1'
PINS = {
    'detector589.py':'c355ea096022a6e0c576f22aa04ca9fe362794d9657c1bcb58fdaa5ede77baa1',
    'diagnostics589.py':'ed8b7ae0bf09125ebb3e69b4f11d44771148abc86b596855fc489bf83fe1774c',
    'execution589.py':'e1b7084f46e1f6e66ada06ac6b2f2e1cf830a2385a3db42671834c1bf518dfb9',
    'maps589.py':'bd4c485b1e0a74e6ad4c657d018b8d169eb2e898dd45c73a7debba256c1987b6',
    'minutes589.py':'ab971bd24007d8f04a7c80b81de0543031bf7f799e6215e3022a222aea80f405',
    'replay589.py':'02f3bf1d069a867b6b7c7187fb467319cb0643bc000116f2639affca001317f7',
    'sources589.py':'d03a5230377f9eff6cc521de1fb0c11085c823b49918b3b8688115ad8f850eaf',
    'stats589.py':'2154edfb8b460c8d41b102cd335847f47b1e0fdd4ba7b6734f8e6098bffcb8b8',
    'PROTOCOL.md':'04c898681296ed8a06919071619f5218791d83e8b8f7ada19f3ecccee517b013',
    'README.md':'55ffbbc5173cc1cdf564c181d01d488382b000f87f06636094da67ed6b92715d',
    'results/inputs.json':'7aceccd2ae6853be17852095f3bc9d04970b611d615bf9365455e114eb720529',
}
FOLDS = ['dev','valid','2025','26H1','26Q3','final']
OOS = FOLDS[2:5]
CASES = [('01-22','03-03'),('03-24','04-02'),('04-14','05-06'),('11-09','12-28')]


def digest(path):
    return hashlib.sha256(path.read_bytes().replace(b'\r\n',b'\n')).hexdigest()


def save(rows,path):
    pd.DataFrame(rows).to_csv(path,index=False,lineterminator='\n',float_format='%.10g')


def pin(v1):
    for name,expected in PINS.items():
        if digest(v1/name)!=expected:
            raise ValueError('wrong #590 dependency '+name)
    sys.path.insert(0,str(v1.resolve()))


def control(source,ref,prev,v1,private,out):
    pin(v1)
    import replay589
    target = private.parent/(private.name+'-reference')
    # Reuse the same private minute evidence, never write to the pinned checkout.
    replay589.run(source,ref,prev,private,target,True)
    out.mkdir(parents=True,exist_ok=True)
    files = sorted((v1/'results').glob('*.*'))
    if len(files)!=23:
        raise ValueError('incomplete reference')
    rows = []
    for p in files:
        actual = digest(target/p.name)
        if actual!=digest(p):
            raise ValueError('control mismatch '+p.name)
        rows.append(dict(file=p.name,sha256=actual,equal=True))
    save(rows,out/'control.csv')


def load(source,ref,prev,v1,private,out):
    pin(v1)
    import sources589 as s
    tmp = private.parent/(private.name+'-admission')
    b,d,h,centers,paths,frozen = s.read(source,ref,prev,private,tmp)
    for name in ['coverage.csv','inputs.json','gaps.csv']:
        if digest(tmp/name)!=digest(v1/'results'/name):
            raise ValueError('admission mismatch '+name)
    out.mkdir(parents=True,exist_ok=True)
    report = json.loads((tmp/'inputs.json').read_text())
    report.update(ref590=SHA,pins590=PINS,protocol591=digest(Path(__file__).with_name('PROTOCOL.md')),
                  gaps590=digest(tmp/'gaps.csv'),coverage590=digest(tmp/'coverage.csv'),
                  dates=len(d),bars=len(b),start=d.index[0],end=d.index[-1])
    (out/'inputs.json').write_text(json.dumps(report,indent=2)+'\n',encoding='utf8',newline='\n')
    return b,d,h,centers,paths,frozen


def market(b,d,h,paths):
    import sources589 as s
    m = s.market(b,d,h,paths)
    m.clock = (b.ts.dt.hour*60+b.ts.dt.minute).to_numpy()
    m.unknown = b.unsafe.to_numpy()
    m.dates64 = np.array(m.dates,dtype='datetime64[m]')
    return m


def split(frame):
    for name in FOLDS+['OOS']:
        yield name,frame[frame.fold.isin(OOS if name=='OOS' else [name])]


if __name__=='__main__':
    control(*map(Path,sys.argv[1:]))
