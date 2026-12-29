"""Pinned source snapshots in private storage. Only aggregate output goes to Git."""
from pathlib import Path
import sys
import json
import numpy as np
import pandas as pd
from control593 import market,cards,control,save,digest,REF,PINS
from event593 import assemble
from compare593 import compare
from panels593 import examples,annual_chart


def run(args,verify=False):
    v2,private,out = args[-3:]
    m,h,c,paths = market(args)
    models = cards(m,private)
    control(m,models,paths,v2,out)
    z = assemble(m,models,paths)
    save(z,private/'events.csv')
    source = json.loads((v2/'results/inputs.json').read_text(encoding='utf8'))
    manifest = dict(project='MOEX_Bot',ref592=REF,pins592=PINS,upstream=source,
                    protocol=digest(Path(__file__).with_name('PROTOCOL.md')),
                    maps=digest(private/'replayed.csv'),events=digest(private/'events.csv'),
                    versions=[sys.version.split()[0],np.__version__,pd.__version__])
    (out/'inputs.json').write_text(json.dumps(manifest,indent=2)+'\n',encoding='utf8',newline='\n')
    compare(m,z,out)
    examples(m,z,out)
    from periods593 import analyze
    from audit593 import supplement,prefixes
    analyze(m,z,models,out)
    supplement(m,z,out)
    annual_chart(out)
    if verify:
        inputs,_ = c.pin(args[1])
        prefixes(m,h,inputs,paths,z,models,out)
    return m,models,z


if __name__=='__main__':
    run(list(map(Path,sys.argv[1:8])),verify='--verify' in sys.argv[8:])
