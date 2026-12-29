"""Version clocks, lag coverage and archived overlap. No remote requests."""
import gzip
import json
import hashlib
import numpy as np
import pandas as pd
from source595 import save

TIMES = [0,1,5,10,15,30,60]
KEY = ['secid','tradedate','tradetime']
FIELDS = ['pr_open','pr_high','pr_low','pr_close','vol','vol_b','vol_s',
          'oi_open','oi_high','oi_low','oi_close']


def older(ts,stamp,day,minutes):
    """Latest earlier key of the same date known by the deadline, even out of order."""
    n = len(ts)
    j = np.arange(n)
    starts = np.searchsorted(ts,stamp-np.timedelta64(minutes,'m'))
    starts = np.maximum(starts,j+1)
    valid = (stamp>=ts)&(starts<n)
    latest = np.full(n,-1)
    np.maximum.at(latest,starts[valid],j[valid])
    latest = np.maximum.accumulate(latest)
    return np.where((latest>=0)&(day[latest]==day),latest,-1)


def selected(m,z):
    yield 'all',np.arange(len(m.c))
    v = z[z.model.eq('V2')&z.approach]
    for name,g in [('events',v),('pool',v[v.fold!='final']),('binary',v[v.useB&(v.fold!='final')]),
                   ('final',v[v.fold=='final'])]:
        yield name,g.B.to_numpy()


def quant(x):
    v = np.quantile(x,[.5,.9,.95,1]) if len(x) else [np.nan]*4
    return dict(zip(['p50','p90','p95','maximum'],v))


def coverage(m,z,out):
    lag = (m.stamp-m.ts)/np.timedelta64(1,'s')
    ok = np.isfinite(lag)&(lag>=0)
    valid = dict(ohlc=np.isfinite([m.o,m.c,m.h,m.l]).all(axis=0),
                 volume=(m.vol>0)&np.isfinite(m.vol),delta=m.b.delta_ok.to_numpy()&(m.vol>0),
                 oi=m.b.oi_ok.to_numpy()&(m.vol>0))
    times,rows,previous = [],[],[]
    years = m.b.date.str[:4].to_numpy()
    segment = np.select([m.weekend[m.day],m.clock<600,m.clock<1140],
                        ['weekend','morning','day'],'evening')
    groups = []
    for sample,ids in selected(m,z):
        groups.append((sample,'all','all',ids))
        if sample not in ['all','events','binary']:
            continue
        for yr in sorted(set(years[ids])):
            sub = ids[years[ids]==yr]
            groups.append((sample,yr,'all',sub))
            for p in sorted(set(segment[sub])):
                groups.append((sample,yr,p,sub[segment[sub]==p]))
        for p in sorted(set(segment[ids])):
            groups.append((sample,'all',p,ids[segment[ids]==p]))
    for sample,year,part,idx in groups:
        v = lag[idx]
        good = ok[idx]
        times.append(dict(sample=sample,year=year,part=part,n=len(idx),valid=good.sum(),
                          invalid=(~good).sum(),same_day=(good&(m.stamp[idx].astype('datetime64[D]')==
                          m.ts[idx].astype('datetime64[D]'))).sum(),over_day=(v>86400).sum(),**quant(v[good])))
    for minutes in TIMES:
        latest = older(m.ts,m.stamp,m.day,minutes)
        for sample,year,part,idx in groups:
            good = ok[idx]&(lag[idx]<=minutes*60)
            header = dict(sample=sample,year=year,part=part,minutes=minutes,n=len(idx))
            row = dict(header)
            for key,mask in valid.items():
                count = (good&mask[idx]).sum()
                row[key] = count
                row[key+'_share'] = count/len(idx)
            rows.append(row)
            if part!='all':
                continue
            old = latest[idx]
            has = old>=0
            age = (m.ts[idx[has]]-m.ts[old[has]])/np.timedelta64(1,'m')+minutes
            prev = idx-1
            adjacent = good_prev = ((prev>=0)&(m.day[idx]==m.day[prev])&(m.ts[prev]==m.bt[idx])&
                                     ok[prev]&(m.stamp[prev]<=m.ts[idx]+np.timedelta64(minutes,'m')))
            previous.append(dict(header,known=has.sum(),missing=1-has.mean(),adjacent=adjacent.sum(),
                                 adjacent_delta=(good_prev&valid['delta'][prev]).sum(),
                                 adjacent_oi=(good_prev&valid['oi'][prev]).sum(),
                                 **{k:(has&v[old]).sum() for k,v in valid.items()},**quant(age)))
    save(times,out/'latency.csv')
    save(rows,out/'availability.csv')
    save(previous,out/'previous.csv')


def align_minutes(m,private,out):
    from sources589 import valid_minutes
    slots = {}
    with gzip.open(private/'minutes.jsonl.gz','rt') as f:
        for line in f:
            day,a,b,data = json.loads(line)
            window = valid_minutes(day,a,b,data)
            for k,v in window.items():
                key = (day,k)
                if key in slots and slots[key]!=v:
                    raise ValueError('conflicting minute aggregation')
                slots[key] = v
    compare = {}
    for i,key in enumerate(zip(m.b.date,m.clock)):
        if key not in slots:
            continue
        row = (m.o[i],m.h[i],m.l[i],m.c[i],m.vol[i])
        compare[key] = (int(np.allclose(row,slots[key],rtol=0,atol=1e-7)),
                        int(np.allclose(row,slots.get((key[0],key[1]+5),[np.nan]*5),rtol=0,atol=1e-7)),
                        int((key[0],key[1]+5) in slots))
    save([dict(windows=768,keys=len(slots),common=len(compare),end_match=sum(x[0] for x in compare.values()),
               alternative_common=sum(x[2] for x in compare.values()),start_match=sum(x[1] for x in compare.values()))],
         out/'alignment.csv')


def revisions(old,new):
    common = old.index.intersection(new.index)
    x,y = old.loc[common],new.loc[common]
    changed = ~(x[FIELDS].eq(y[FIELDS])|(x[FIELDS].isna()&y[FIELDS].isna()))
    stamp = pd.to_datetime(x.systime)!=pd.to_datetime(y.systime)
    return dict(earlier=len(old),later=len(new),common=len(common),only_earlier=len(old)-len(common),
                only_later=len(new)-len(common),timestamp=stamp.sum(),fields=changed.any(axis=1).sum(),
                both=(stamp&changed.any(axis=1)).sum(),**changed.sum().to_dict())


def crosscheck(src,private,out):
    baseline = json.loads((out/'inputs.json').read_text())['source']['upstream']['base582']
    frames = []
    for name,expected in baseline.items():
        path = private/name
        if hashlib.sha256(path.read_bytes()).hexdigest()!=expected:
            raise ValueError('wrong earlier archive')
        x = pd.read_csv(path,low_memory=False)
        x.columns = x.columns.str.lower()
        frames.append(x)
    old = pd.concat(frames).set_index(KEY,verify_integrity=True).sort_index()
    new = pd.concat([pd.read_csv(src/f'fo{y}.csv.gz',low_memory=False)
                     for y in range(2022,2027)]).set_index(KEY,verify_integrity=True).sort_index()
    records = []
    for yr in ['all',*map(str,range(2022,2027))]:
        a,b = [v if yr=='all' else v[v.index.get_level_values('tradedate').str.startswith(yr)]
               for v in [old,new]]
        records.append(dict(year=yr,**revisions(a,b)))
    save(records,out/'versions.csv')


def audit(m,z,args):
    private,out = args[-2:]
    coverage(m,z,out)
    align_minutes(m,private,out)
    crosscheck(args[0],private,out)
