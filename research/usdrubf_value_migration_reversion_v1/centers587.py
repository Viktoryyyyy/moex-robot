"""Stage 1. Offline, pinned #586 inputs. No forward bars or trade outcomes here."""
from pathlib import Path
import gzip
import hashlib
import importlib.util
import json
import sys
import numpy as np
import pandas as pd

REF = '431e0e61ef2baf9b85a6c7f4929d50e48da52ed1'
PINS = {
    'results/inputs.json': '7a3381077ef324a194929a28299fec40f3f917de0b39263ff24fc653df12fd70',
    'inputs.py': 'e8394c7bbfdb6349cb8e339291c5b9a363393f929cb7b92cfe15bfd8a070bf1f',
    'acquire.py': '3d610041e02668e14bd8443cc250dfa6c26ddcaf161bd16129448b9cd7cf5270',
    'frozen.py': '9626545ec2d7c7134c52091ec062ef93123d9c1cd0dbb52d848da8f5bf755be8',
}
VARIANTS = {'v60':60,'v20':20,'v120':120,'median':60,'poc':60}
MAIN = 'v60'
OOS = ('2025','26H1','26Q3')
PERIODS = ('dev','valid',*OOS,'final')
FLATS = [('01-22','03-03'),('03-24','04-02'),('04-14','05-06'),('11-09','12-28')]


def write(frame,path):
    frame.to_csv(path,index=False,lineterminator='\n',float_format='%.10g')


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def pin(ref):
    for file,digest in PINS.items():
        if sha((ref/file).read_bytes().replace(b'\r\n',b'\n')) != digest:
            raise ValueError('wrong #586 reference '+file)
    # Load only the three pinned modules, without modifying the source directory.
    old = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        for name in ('acquire','inputs','frozen'):
            spec = importlib.util.spec_from_file_location(name,ref/(name+'.py'))
            mod = importlib.util.module_from_spec(spec)
            sys.modules[name] = mod
            spec.loader.exec_module(mod)
    finally:
        sys.dont_write_bytecode = old
    return sys.modules['inputs'],sys.modules['frozen']


def load(source,ref):
    inputs,frozen = pin(ref)
    manifest = json.loads((ref/'results/inputs.json').read_text(encoding='utf8'))
    audit,parts,history = [],[],[]
    for year in range(2022,2027):
        hashes = {}
        for market in ('fo','rfud'):
            key = market+str(year)
            file = source/(key+'.csv.gz')
            digest = sha(gzip.decompress(file.read_bytes()))
            if digest != manifest['files'][key]['sha256_csv']:
                raise ValueError('input hash '+key)
            hashes[market+'_sha256'] = digest
        raw = pd.read_csv(source/f'fo{year}.csv.gz',low_memory=False)
        b = inputs.admit(raw.sort_values(inputs.BARS[:2]).reset_index(drop=True),'USDRUBF')
        h = pd.read_csv(source/f'rfud{year}.csv.gz')
        if not h.secid.eq('USDRUBF').all() or not h.boardid.eq('RFUD').all():
            raise ValueError('wrong history identity')
        audit.append(dict(year=year,start=b.date.min(),end=b.date.max(),bars=len(b),days=b.date.nunique(),
                          breaks=(b.gap>0).sum(),missing_slots=b.gap.sum(),invalid_volume=(~b.valid).sum(),
                          scaled=b.scaled.sum(),rfud=len(h),missing_rate=h.swaprate.isna().sum(),**hashes))
        parts.append(b)
        history.append(h[['tradedate','swaprate']])
    b = pd.concat(parts,ignore_index=True)
    h = pd.concat(history,ignore_index=True)
    d,_ = inputs.aggregate(b)
    if (len(b),len(d),d.index[0],d.index[-1])!=(203322,1227,'2022-04-26','2026-12-28'):
        raise ValueError('unexpected coverage')
    if h.tradedate.duplicated().any() or not h.tradedate.is_monotonic_increasing or not h.tradedate.isin(d.index).all():
        raise ValueError('invalid RFUD dates')
    if sha(d.to_csv(lineterminator='\n').encode()) != manifest['fo_D1']['sha256']:
        raise ValueError('unexpected D1')
    return b,d,h,pd.DataFrame(audit),frozen


def periods(dates):
    return np.select([dates<k for k in ('2024','2025','2026','2026-07','2026-10')],
                     list(PERIODS[:-1]),default='final')


def bucket(p):
    return np.floor((p-82.5)*2+.5+1e-10).astype(int)


def weighted(amount,volume,n):
    """Return pre-open center plus the common part after removing the oldest five."""
    full = amount.rolling(n).sum()/volume.rolling(n).sum()
    shared = amount.rolling(n-5).sum()/volume.rolling(n-5).sum()
    return full.shift(),shared.shift(6)


def robust_centers(b,d):
    closes = b.close.to_numpy()
    ends = np.r_[0,d.bars.cumsum().to_numpy()]
    median = np.full(len(d),np.nan)
    poc = median.copy()
    good = bool(b.valid.all())
    if good:
        k = bucket(b.vwap.to_numpy())
        offset = k.min()
        counts = np.zeros((len(d),k.max()-offset+1))
        np.add.at(counts,(d.index.get_indexer(b.date),k-offset),b.volume)
        prefix = np.vstack([np.zeros(counts.shape[1]),counts.cumsum(axis=0)])
    for i in range(60,len(d)):
        median[i] = np.median(closes[ends[i-60]:ends[i]])
        if good:
            poc[i] = 82.5 + (np.argmax(prefix[i]-prefix[i-60])+offset)*.5
    return median,poc


def label(m,dev):
    if not np.isfinite(m) or not np.isfinite(dev):
        return 'unknown','unknown'
    if abs(m)<=.25:
        return 'stable','stable'
    return ('up' if m>0 else 'down'),('following' if m*dev>0 else 'opposite' if dev else 'zero')


def signals(dev):
    armed = False
    next_arm = 0
    result = np.zeros(len(dev),bool)
    for i,x in enumerate(dev):
        if not np.isfinite(x):
            armed = False
        elif i>=next_arm:
            if abs(x)<=.5:
                armed = True
            elif armed and abs(x)>=1:
                result[i] = True
                armed = False
                next_arm = i+11
    return result


def build(b,d):
    volume = d.volume
    amount = (b.volume*b.vwap).groupby(b.date).sum().reindex(d.index)
    median,poc = robust_centers(b,d)
    good = bool(b.valid.all())
    outputs = {}
    for key,n in VARIANTS.items():
        if not good and key!='median':
            continue
        x = pd.DataFrame(index=d.index)
        x['close'] = d.close
        x['A'] = d.atr.shift().where(d.atr.shift()>0)
        if key.startswith('v'):
            c,common = weighted(amount,volume,n)
            x['lost'] = (common-c.shift(5))/x.A
            x['new'] = (c-common)/x.A
        else:
            c = pd.Series(median if key=='median' else poc,index=d.index)
        x['C'] = c
        x['M'] = c.diff(5)/x.A
        x['D'] = ((d.close-c)/x.A).where(x.M.notna())
        x['state'],x['group'] = zip(*(label(m,z) for m,z in zip(x.M,x.D)))
        x['side'] = np.select([x.D>0,x.D<0],['above','below'],default='zero')
        x['event'] = signals(x.D)
        x['fold'] = periods(d.index.to_numpy())
        x['volatility'] = x.A/d.close
        x['as_of'] = pd.Series(d.index,index=d.index).shift()
        outputs[key] = x
    return outputs


def first(x,mask):
    a = x.index[mask]
    return a[0] if len(a) else ''


def cases(x):
    band = x.close.ge(82.25)&x.close.lt(82.75)
    result = []
    slices = [(a+'..'+z,(x.index>='2026-'+a)&(x.index<='2026-'+z)) for a,z in FLATS]
    slices += [('82.50 '+str(y),band & x.index.str.startswith(str(y))) for y in range(2022,2027)]
    for name,mask in slices:
        a = x.loc[mask]
        r = dict(sample=name,dates=len(a),first=a.index.min() if len(a) else '',last=a.index.max() if len(a) else '',
                 stable=(a.state=='stable').sum(),up=(a.state=='up').sum(),down=(a.state=='down').sum(),
                 above=(a.D>0).sum(),below=(a.D<0).sum(),beyond=(a.D.abs()>=1).sum(),events=a.event.sum(),
                 first_stable=first(a,a.state=='stable'),first_event=first(a,a.event))
        for group in ('stable','following','opposite'):
            r[group+'_events'] = (a.event & a.group.eq(group)).sum()
        if len(a):
            r.update(C_start=a.C.iloc[0],C_last=a.C.iloc[-1],median_abs_D=a.D.abs().median(),
                     first_event_group=a.loc[a.event,'group'].iloc[0] if a.event.any() else '')
        result.append(r)
    return pd.DataFrame(result)


def publish(b,d,xs,out):
    rows,transitions,moves = [],[],[]
    for model,x in xs.items():
        y = x.loc[x.state!='unknown'].copy()
        y['previous'] = x.state.shift()
        y['year'] = y.index.str[:4]
        for (year,state),part in y.groupby(['year','state']):
            rows.append(dict(model=model,year=year,state=state,dates=len(part),events=part.event.sum(),
                             above=(part.D>0).sum(),below=(part.D<0).sum(),mean_shift=part.M.mean(),
                             median_abs_D=part.D.abs().median(),inside=(part.D.abs()<=.5).sum()))
            for prev in ('stable','up','down'):
                transitions.append(dict(model=model,year=year,source=prev,destination=state,
                                        count=part.previous.eq(prev).sum()))
            if 'new' in part:
                moves.append(dict(model=model,year=year,state=state,dates=len(part),M=part.M.mean(),
                                  new=part.new.mean(),dropped=part.lost.mean(),
                                  dropped_larger=(part.lost.abs()>part.new.abs()).mean(),
                                  opposed=(part.lost*part.new<0).mean()))
    write(pd.DataFrame(rows),out/'regimes.csv')
    write(pd.DataFrame(transitions),out/'transitions.csv')
    write(pd.DataFrame(moves),out/'decomposition.csv')
    primary = xs.get(MAIN,xs['median'])
    write(cases(primary),out/'cases.csv')
    monthly = pd.DataFrame({'price':d.close,**{key:x.C for key,x in xs.items()}})
    write(monthly.groupby(monthly.index.str[:7]).mean().reset_index(),out/'monthly.csv')
    if MAIN in xs:
        v = primary.iloc[-1]
        nxt = np.average(b.vwap.iloc[-int(d.bars.iloc[-60:].sum()):],
                         weights=b.volume.iloc[-int(d.bars.iloc[-60:].sum()):])
        write(pd.DataFrame([dict(date=d.index[-1],C=v.C,A=v.A,M=v.M,D=v.D,new=v.new,dropped=v.lost,
                                 state=v.state,group=v.group,event=v.event,next_center=nxt)]),out/'latest.csv')


def main(source,ref,private,out):
    for path in [private,out]:
        path.mkdir(parents=True,exist_ok=True)
    b,d,h,audit,_ = load(source,ref)
    xs = build(b,d)
    write(audit,out/'coverage.csv')
    for model,x in xs.items():
        write(x.reset_index(),private/(model+'.csv'))
    publish(b,d,xs,out)


if __name__=='__main__':
    main(*map(Path,sys.argv[1:]))
