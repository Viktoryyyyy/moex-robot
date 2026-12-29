"""Pinned external loaders, independent ISS evidence and as-of fields."""
import gzip
import hashlib
import importlib.util
import json
from pathlib import Path
import sys

import numpy as np
import pandas as pd
from minutes589 import pause, windows, ROUTE

PIN = 'f853c29a2c2ff5fd5b22d5c647f71382cb1616be'
DIGESTS = {
    'centers587.py':'ecd526f642a083ea787a88fb5ea639509e6a48d98104a394c93ceecfcecea501',
    'paths587.py':'03c487a2a07a4916cd19b12521ed4d23a4fb9305496253430b246c73390657db',
    'results/coverage.csv':'607b97c6c961893f055c9f4c61e96723e67b3aa112a15499be9c890fb8b4216a',
    'results/audit.csv':'32949f4b484ffd24c68d505650d338882e393aee123a37ba7d1fb4101d03f00f',
}
OOS = ('2025','26H1','26Q3')
FOLDS = ('dev','valid',*OOS,'final')
CASES = [('01-22','03-03'),('03-24','04-02'),('04-14','05-06'),('11-09','12-28')]


def sha(b):
    return hashlib.sha256(b).hexdigest()


def save(rows, file):
    pd.DataFrame(rows).to_csv(file,index=False,lineterminator='\n',float_format='%.9g')


def reference(prev):
    for name, expected in DIGESTS.items():
        if sha((prev/name).read_bytes().replace(b'\r\n',b'\n')) != expected:
            raise ValueError('wrong #588 reference '+name)
    for name in ('centers587','paths587'):
        spec = importlib.util.spec_from_file_location(name, prev/(name+'.py'))
        mod = importlib.util.module_from_spec(spec)
        sys.modules[name] = mod
        spec.loader.exec_module(mod)
    return sys.modules['centers587'],sys.modules['paths587']


def valid_minutes(day,a,z,data):
    """A page is shorter than the 500-row cap. Fail closed on any malformed row."""
    fields = data['columns']
    base = pd.Timestamp(day)
    slots = {}
    seen = set()
    if len(set(fields)) != len(fields) or len(data['data']) >= 500:
        raise ValueError('minute page')
    for values in data['data']:
        row = dict(zip(fields,values,strict=True))
        start = pd.Timestamp(row['begin'])
        minute = int((start-base).total_seconds()//60)
        if (start in seen or start != base+pd.Timedelta(minutes=minute) or not a<=minute<z
                or pd.Timestamp(row['end'])-start != pd.Timedelta(seconds=59)):
            raise ValueError('minute key')
        seen.add(start)
        o,h,l,c,v = [float(row[k]) for k in ('open','high','low','close','volume')]
        if not (np.isfinite([o,h,l,c,v]).all() and 0<l<=min(o,c)<=max(o,c)<=h and v>0):
            raise ValueError('minute OHLCV')
        slots.setdefault((minute//5+1)*5,[]).append((minute,o,h,l,c,v))
    result = {}
    for k,rows in slots.items():
        r = sorted(rows)
        result[k] = (r[0][1],max(x[2] for x in r),min(x[3] for x in r),r[-1][4],sum(x[5] for x in r))
    return result


def classify(day,t,matched,exists):
    if pause(day,t):
        return 'pause' if not exists else 'unknown'
    if not matched:
        return 'unknown'
    return 'source' if exists else 'no_trade'


def reconcile(b,source,private,public):
    jobs = windows(source)
    evidence = {}
    bad = 0
    digest = hashlib.sha256()
    with gzip.open(private/'minutes.jsonl.gz','rb') as f:
        for job,line in zip(jobs,f,strict=True):
            day,a,z,data = json.loads(line)
            if (day,a,z) != job:
                raise ValueError('minute coverage or order')
            digest.update(line)
            try:
                slots = valid_minutes(day,a,z,data)
            except (ValueError,KeyError,TypeError):
                bad += 1
                continue
            evidence.setdefault(day,[]).append((a,z,slots))
    rows = []
    counts = np.zeros(len(b),int)
    t = (b.ts.dt.hour*60+b.ts.dt.minute).to_numpy()
    p = list(map(tuple,b[['open','high','low','close','volume']].to_numpy()))
    for i in np.flatnonzero(b.gap):
        day = b.date.iat[i]
        l,r = t[i-1],t[i]
        candles = next((x for a,z,x in evidence.get(day,[]) if a<=l-5 and r<=z),{})
        ok = candles.get(l)==p[i-1] and candles.get(r)==p[i]
        for end in range(l+5,r,5):
            category = classify(day,end,ok,end in candles)
            counts[i] += category in ('unknown','source')
            rows.append(dict(year=day[:4],category=category,run=i))
    gaps = pd.DataFrame(rows)
    if len(gaps)!=9310 or gaps.run.nunique()!=5622:
        raise ValueError('wrong 5m gaps')
    summary = gaps.groupby(['year','category']).agg(slots=('run','size'),runs=('run','nunique'))
    grid = pd.MultiIndex.from_product([sorted(gaps.year.unique()),['pause','no_trade','source','unknown']],
                                      names=['year','category'])
    save(summary.reindex(grid,fill_value=0).reset_index(),public/'gaps.csv')
    b['unsafe'] = counts
    return dict(route=ROUTE,windows=len(jobs),invalid_windows=bad,sha256_jsonl=digest.hexdigest())


def read(source,ref,prev,private,public,detector_only=False):
    if public.resolve().is_relative_to(private.resolve()) or private.resolve().is_relative_to(public.resolve()):
        raise ValueError('separate public and private folders required')
    public.mkdir(parents=True,exist_ok=True)
    private.mkdir(parents=True,exist_ok=True)
    centers,paths = reference(prev)
    b,d,h,audit,frozen = centers.load(source,ref)
    pd.testing.assert_frame_equal(audit,pd.read_csv(prev/'results/coverage.csv'),check_dtype=False)
    if not b.valid.all():
        raise ValueError('volume checks')
    manifest = json.loads((ref/'results/inputs.json').read_text(encoding='utf8'))
    raw = pd.concat([pd.read_csv(source/f'fo{y}.csv.gz',low_memory=False)
                     for y in range(2022,2027)],ignore_index=True)
    raw = raw.sort_values(['tradedate','tradetime']).reset_index(drop=True)
    if not (raw.tradedate.eq(b.date)&raw.tradetime.eq(b.time)).all():
        raise ValueError('key mismatch')
    b['stamp'] = pd.to_datetime(raw.systime)
    b['delta'] = raw.vol_b-raw.vol_s
    b['doi'] = raw.oi_close-raw.oi_open
    low,high = raw[['oi_close','oi_open']].min(axis=1),raw[['oi_close','oi_open']].max(axis=1)
    b['oi_ok'] = (raw.oi_low.gt(0)&raw.oi_low.le(low)&raw.oi_high.ge(high)&
                  b.doi.abs().le(2*b.volume)&raw[['oi_low','oi_high','oi_open','oi_close']].notna().all(axis=1))
    b['delta_ok'] = b.delta.abs().le(b.volume)&raw.vol_b.ge(0)&raw.vol_s.ge(0)
    lag = (b.stamp-b.ts).dt.total_seconds()
    for col,flag in [('delta_invalid',~b.delta_ok),('oi_invalid',~b.oi_ok),
                     ('within_5min',lag.between(0,300)),('invalid_stamp',~lag.ge(0))]:
        audit[col] = flag.groupby(b.ts.dt.year).sum().to_numpy()
    save(audit,public/'coverage.csv')
    b['unsafe'] = b.gap
    if not detector_only:
        minutes = reconcile(b,source,private,public)
        report = dict(project='MOEX_Bot',ref586=centers.REF,ref588=PIN,
                      protocol_sha256=sha(Path(__file__).with_name('PROTOCOL.md').read_bytes().replace(b'\r\n',b'\n')),
                      minutes=minutes,pins588=DIGESTS,pins586=centers.PINS,d1=manifest['fo_D1'],
                      base582=manifest['base'],sources={k:manifest['paths'][k] for k in ['fo','rfud']},
                      spot_context_only=manifest['fx_D1'])
        (public/'inputs.json').write_text(json.dumps(report,indent=2)+'\n',encoding='utf8',newline='\n')
    return b,d,h,centers,paths,frozen


def market(b,d,h,paths):
    m = paths.Market(b,d,h)
    m.unsafe = np.r_[0,b.unsafe.cumsum().to_numpy()]
    m.atr = d.atr.shift().to_numpy()
    m.stamp = b.stamp.to_numpy(dtype='datetime64[s]')
    m.weekend = pd.DatetimeIndex(d.index).dayofweek>=5
    m.slots_by_time = {(j,t):i for i,(j,t) in enumerate(zip(m.day,b.time))}
    value = (b.volume*b.vwap).groupby(b.date).sum()
    def center(n):
        return value.rolling(n).sum().shift()/d.volume.rolling(n).sum().shift()
    old,shared,current = center(60).shift(5),center(55).shift(5),center(60)
    m.remove = (shared-old).to_numpy()/m.atr
    m.add = (current-shared).to_numpy()/m.atr
    m.shift = (current-old).to_numpy()/m.atr
    m.simple = d.close.rolling(60).mean().shift().diff(5).to_numpy()/m.atr
    if not np.allclose(m.remove+m.add,m.shift,equal_nan=True):
        raise ValueError('decomposition')
    return m
