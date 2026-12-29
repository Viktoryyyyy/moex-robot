"""Offline runner. Never start live polling here."""
import json
import shutil
import sys
from pathlib import Path
from source595 import load,save,ROOT,sha
from sample595 import summary
from candles595 import assemble
from score595 import scored
from waiting595 import simulate,summarize
from plots595 import render
from audit595 import audit as check
from latency595 import audit as clocks


def run(args,verify):
    private,out = args[-2:]
    m,_,_,paths,models,z = load(args,verify)
    clocks(m,z,args)
    capture = private/'observe.jsonl'
    published = ROOT/'results'/'observation.csv'
    target = out/'observation.csv'
    if capture.exists():
        records = [json.loads(line) for line in capture.read_text(encoding='utf-8-sig').splitlines()
                   if line.strip()]
        save([summary(records)],target)
    elif published.resolve()!=target.resolve():
        print('No private observation. Carrying forward the published summary only.')
        shutil.copyfile(published,target)
    data = assemble(m,z)
    log = scored(m,data,z,out)
    fills = simulate(m,models,z,paths)
    summarize(m,z,fills,out)
    check(m,z,data,log,fills,out)
    render(m,z,data,out)
    if verify and out.resolve()!=(ROOT/'results').resolve():
        expected = {p.name:sha(p) for p in (ROOT/'results').iterdir() if p.is_file()}
        built = {p.name:sha(p) for p in out.iterdir() if p.is_file()}
        if expected!=built:
            raise ValueError(sorted(k for k in expected.keys()|built.keys() if expected.get(k)!=built.get(k)))
        print(len(built),'matching outputs')


if __name__=='__main__':
    run(list(map(Path,sys.argv[1:9])),verify='--verify' in sys.argv[9:])
