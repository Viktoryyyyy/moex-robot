"""Admit independent instruments, compare #582, never patch or fill."""
from pathlib import Path
import gzip
import hashlib
import json
import numpy as np
import pandas as pd
from acquire import jobs, PATHS

PREVIOUS = {'tradestats.csv': '9b68fb158b5350d4a2a91c6add1113bca79f816ff25e1afcdd01e34c25474259',
            'tradestats_extension.csv': 'f2f5a97b335efe1e16f976bd9ebfd15560d61c926eb60683c86d8cb987905a9e'}
BARS = ['tradedate', 'tradetime', 'pr_open', 'pr_high', 'pr_low', 'pr_close', 'vol']
NAMES = ['date', 'time', 'open', 'high', 'low', 'close', 'volume']


def write(df, path):
    df.to_csv(path, index=False, float_format='%.7g', lineterminator='\n')


def sha(data):
    return hashlib.sha256(data).hexdigest()


def pinned(path, digest):
    if sha(path.read_bytes()) != digest:
        raise ValueError('hash mismatch ' + path.name)
    return path


def admit(b, secid):
    if not b.secid.eq(secid).all() or b.duplicated(BARS[:2]).any():
        raise ValueError('identity / duplicate')
    x = b[BARS].set_axis(NAMES, axis=1).copy()
    x['ts'] = pd.to_datetime(x.date + ' ' + x.time)
    if (not x.ts.is_monotonic_increasing or not x.ts.dt.floor('5min').eq(x.ts).all()
            or not np.isfinite(x[NAMES[2:]]).all().all() or (x.low <= 0).any()
            or not x.close.between(x.low, x.high).all() or not x.open.between(x.low, x.high).all()
            or (x.volume <= 0).any() or (b.trades <= 0).any()):
        raise ValueError('OHLCV/time')
    v = b.val / (1000 * b.vol)
    scaled = b.pr_vwap > 100 * x.high
    unit = b.pr_vwap / np.where(scaled, 1000, 1)
    ok = (b.vol.eq(b.vol_b + b.vol_s) & v.between(x.low - 1e-7, x.high + 1e-7)
          & unit.sub(v).abs().le(.005001) & unit.between(x.low - .005001, x.high + .005001))
    x['scaled'] = scaled
    x['valid'] = ok
    x['vwap'] = unit
    x['gap'] = x.ts.diff().dt.total_seconds().div(300).sub(1).where(x.date.eq(x.date.shift()), 0).astype(int)
    return x


def aggregate(b):
    fields = dict(open=('open', 'first'), high=('high', 'max'), low=('low', 'min'),
                  close=('close', 'last'), volume=('volume', 'sum'), bars=('time', 'size'))
    d = b.groupby('date').agg(**fields)
    w = b.groupby(b.ts.dt.to_period('W-SUN')).agg(**fields)
    prev = d.close.shift()
    d['atr'] = pd.concat([d.high - d.low, (d.high - prev).abs(), (d.low - prev).abs()], axis=1).max(axis=1).rolling(14).mean()
    d['er'] = d.close.diff(20).abs() / d.close.diff().abs().rolling(20).sum().replace(0, np.nan)
    return d, w


def bundle(root, old, public):
    before = pd.concat([pd.read_csv(pinned(old / f, h), usecols=BARS + ['secid'])
                        for f, h in PREVIOUS.items()], ignore_index=True)
    if before.duplicated(BARS[:2]).any() or not before.secid.eq('USDRUBF').all():
        raise ValueError('bad previous set')
    manifest = {'base': PREVIOUS, 'paths': PATHS, 'files': {}}
    tables = {}
    for key, (source, a, z) in jobs():
        p = root / (key + '.csv.gz')
        digest = sha(gzip.decompress(p.read_bytes()))
        if p.with_suffix('.sha256').read_text() != digest:
            raise ValueError(key)
        frame = pd.read_csv(p, low_memory=False)
        if not frame.tradedate.between(a, z).all():
            raise ValueError('bounds ' + key)
        manifest['files'][key] = dict(start=a, end=z, rows=len(frame), sha256_csv=digest)
        tables[key] = frame
    report, bars, histories = [], {}, {}
    for m, h, sec, board in [('fo', 'rfud', 'USDRUBF', 'RFUD'), ('fx', 'cets', 'USD000UTSTOM', 'CETS')]:
        arrays, hists = [], []
        for year in range(2020, 2027):
            key = m + str(year)
            if key not in tables:
                report.append(dict(secid=sec, year=year, status='outside', prior_days=0, prior_bars=0,
                                   days=0, bars=0))
                continue
            b = tables[key].sort_values(BARS[:2]).reset_index(drop=True)
            hist = tables[h + str(year)].set_index('tradedate').sort_index()
            if hist.index.has_duplicates or not hist.secid.eq(sec).all() or not hist.boardid.eq(board).all():
                raise ValueError('history identity')
            x = admit(b, sec)
            prev = before.loc[before.tradedate.str.startswith(str(year)) & before.secid.eq(sec)]
            if len(prev):
                comp = prev.merge(b[BARS], how='left', on=BARS[:2], validate='one_to_one')
                if any(not comp[k+'_x'].eq(comp[k+'_y']).all() for k in BARS[2:]):
                    raise ValueError('OHLCV mismatch with #582 ' + key)
            d, w = aggregate(x)
            missed = hist.index.difference(d.index).tolist()
            extra = d.index.difference(hist.index).tolist()
            shared = hist.index.intersection(d.index)
            volume_diff = (d.loc[shared, 'volume'] != hist.loc[shared, 'volume']).sum() if m == 'fo' else None
            trades_diff = (b.groupby('tradedate').trades.sum().loc[shared] != hist.loc[shared, 'numtrades']).sum()
            report.append(dict(secid=sec, year=year, status='PARTIAL' if missed else 'covered_dates',
                               start=x.date.min(), end=x.date.max(), prior_days=prev.tradedate.nunique(),
                               prior_bars=len(prev), days=len(d), bars=len(x), added=len(x)-len(prev), weeks_touched=len(w),
                               ref_days=len(hist), missing_days=len(missed), missing=' '.join(missed),
                               extra_days=len(extra), nonref=' '.join(extra), duplicates=0, invalid_prices=0,
                               breaks=(x.gap > 0).sum(), unobserved_slots=x.gap.sum(), rescaled=x.scaled.sum(),
                               bad_volume=(~x.valid).sum(), d1_vol_diff=volume_diff, d1_trade_count_diff=trades_diff,
                               swaps=hist.swaprate.count() if m == 'fo' else None,
                               sha256=manifest['files'][key]['sha256_csv']))
            arrays.append(x)
            hists.append(hist)
        bars[m] = pd.concat(arrays, ignore_index=True)
        histories[m] = pd.concat(hists)
        d, w = aggregate(bars[m])
        for label, table in [('D1', d), ('W1', w)]:
            raw = table.to_csv(lineterminator='\n').encode()
            manifest[m + '_' + label] = dict(rows=len(table), sha256=sha(raw))
            (root / (m + '_' + label + '.csv')).write_bytes(raw)
    write(pd.DataFrame(report), public / 'coverage.csv')
    (public / 'inputs.json').write_text(json.dumps(manifest, indent=2, sort_keys=True)+'\n', encoding='utf8', newline='\n')
    return bars['fo'], bars['fx'], histories['fo']


if __name__ == '__main__':
    import sys
    bundle(*map(Path, sys.argv[1:]))
