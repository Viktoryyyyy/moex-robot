"""Reduce a bounded private observation to one timing summary, without market data."""
from datetime import datetime
from pathlib import Path
import json
import sys
import numpy as np
from source595 import save


def summary(records):
    scheduled = records[0]['scheduled']
    x = [r for r in records[1:] if r.get('status')==200]
    if not x:
        return dict(target=scheduled,requests=0,result='unavailable')
    if any(r['target']!=scheduled for r in x):
        raise ValueError('mixed observation')
    seen = [i for i,r in enumerate(x) if r['present']]
    head = seen[0] if seen else len(x)
    missing = [r for r in x[:head] if not r['present']]
    target = datetime.fromisoformat(scheduled)
    seconds = lambda t:(datetime.fromisoformat(t)-target).total_seconds()
    step = np.diff([seconds(r['sent']) for r in x])
    result = dict(target=scheduled,requests=len(x),seen=len(seen),start=x[0]['sent'],end=x[-1]['processed'],
                  cadence_s=np.median(step) if len(step) else None,
                  last_absent=missing[-1]['received'] if missing else None,
                  last_absent_lag=seconds(missing[-1]['received']) if missing else None,
                  error=next((r.get('error',r.get('status')) for r in records[1:] if r.get('status')!=200),None))
    if seen:
        a = x[head]
        source = datetime.fromisoformat(a['source']).replace(tzinfo=target.tzinfo)
        result.update(result='observed',first_sent=a['sent'],first_received=a['received'],
                      processed=a['processed'],source=a['source'],source_lag=(source-target).total_seconds(),
                      receipt_lag=seconds(a['received']),processed_lag=seconds(a['processed']),
                      complete=a['complete'],versions=max(x[i]['version'] for i in seen),
                      subsequently_absent=len(x)-head-len(seen))
    else:
        result.update(result='not_observed')
    return result


if __name__=='__main__':
    path,out = map(Path,sys.argv[1:])
    rows = [json.loads(s) for s in path.read_text(encoding='utf-8-sig').splitlines() if s.strip()]
    save([summary(rows)],out/'observation.csv')
