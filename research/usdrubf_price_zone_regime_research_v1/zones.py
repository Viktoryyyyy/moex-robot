"""Profiles from observed bars and disjoint, direction-aware close episodes."""
import numpy as np
import pandas as pd
from inputs import aggregate

ANCHOR = 82.50
LABEL = np.array(['empty', 'thin', 'mixed', 'balance', 'reaction', 'transit'])
EMPTY, THIN, MIXED, BALANCE, REACTION, TRANSIT = range(6)
FIXED = (.25, .50, 1.)


def cell(price, width):
    return np.floor((price - ANCHOR) / width + .5000000001).astype(int)


def center(k, w):
    return ANCHOR + w * k


def normalized(atr):
    return np.clip(np.floor(np.nan_to_num(atr) * 2 + .5) / 4, .25, 2.)


def ci(values, months, probability=False):
    """Intercept-only cluster sandwich, finite cluster correction, 95% normal CI."""
    x = np.asarray(values, float)
    if not len(x):
        return np.nan, np.nan, np.nan
    m = x.mean()
    _, codes = np.unique(np.asarray(months, str), return_inverse=True)
    scores = np.bincount(codes, weights=x-m)
    g = len(scores)
    if g < 2:
        return m, np.nan, np.nan
    err = 1.96 * np.sqrt(np.dot(scores, scores)*g/(g-1)) / len(x)
    lo, hi = m-err, m+err
    if probability:
        # Include a Wilson guard for all-success/all-failure and sparse samples.
        n = len(x)
        a = 1.96**2/n
        r = 1.96 * np.sqrt(m*(1-m)/n + a/(4*n))
        lo, hi = max(0, min(lo, (m+a/2-r)/(1+a))), min(1, max(hi, (m+a/2+r)/(1+a)))
    return m, lo, hi


def episodes(c, day, contiguous):
    """No synthetic crossings of skipped cells. Each break resets confirmation."""
    up = (c[3:] > np.maximum.reduce([c[2:-1], c[1:-2], c[:-3]]))
    dn = (c[3:] < np.minimum.reduce([c[2:-1], c[1:-2], c[:-3]]))
    ids = 3 + np.flatnonzero((up | dn) & contiguous[3:] & contiguous[2:-1] & contiguous[1:-2])
    locations = {k: np.flatnonzero(c == k) for k in np.unique(c)}
    out = []
    for i in ids:
        k = c[i]
        s = 1 if c[i-1] < k else -1
        dwell, prev, outcome, accept, ret, j = 1, 0, 0, 0, -1, i+1
        while j < len(c) and contiguous[j]:
            side = (1 if c[j] > k else -1) if c[j] != k else 0
            if side and side == prev:
                outcome = side * s
                if outcome == 1:
                    if j+1 >= len(c) or not contiguous[j+1]:
                        accept = -1
                    else:
                        accept = int(side*(c[j+1]-k) > 0)
                where = locations[k]
                r = where.searchsorted(j+1)
                if r < len(where):
                    ret = day[where[r]]
                break
            dwell += int(side == 0)
            prev = side
            j += 1
        out.append((i, day[i], k, s, j if outcome else j-1, dwell, outcome, accept, ret))
    return pd.DataFrame(out, columns='entry day k side end dwell result accept ret'.split(), dtype=int)


def classify(bars, vol, days, n, hold, cross, fast):
    active = bars > 0
    qt = np.quantile(bars[active], .75) if active.any() else np.inf
    qv = np.quantile(vol[active], .75) if active.any() and vol.sum() > 0 else np.inf
    return np.select([~active, (days < 3) | (n < 5),
                      ((bars >= qt) | (vol >= qv)) & (hold >= .45*n),
                      (n-cross) >= .65*n,
                      (cross >= .50*n) & (fast >= .35*n) & (n-hold >= .60*n)],
                     [EMPTY, THIN, BALANCE, REACTION, TRANSIT], MIXED).astype('int8')


class Profile:
    def __init__(self, bars, width):
        b = bars.reset_index(drop=True)
        self.b, self.w = b, width
        self.d, _ = aggregate(b)
        self.dates = self.d.index.to_numpy()
        self.nd = len(self.d)
        self.day = self.d.index.get_indexer(b.date)
        self.c = c = cell(b.close.to_numpy(), width)
        self.low = cell(b.low.to_numpy(), width)
        self.high = cell(b.high.to_numpy(), width)
        self.offset = self.low.min()
        self.ks = np.arange(self.offset, self.high.max()+1)
        self.contiguous = b.ts.diff().eq(pd.Timedelta(minutes=5)).to_numpy() & np.r_[False, np.diff(self.day)==0]
        self.events = e = episodes(c, self.day, self.contiguous)
        self.volume_ok = bool(b.valid.all())
        self.bad = np.r_[0, (~b.valid).groupby(b.date).sum().cumsum().to_numpy()]
        self.cum = {}
        shape = self.nd, len(self.ks)

        def add(name, days, ks, values):
            a = np.zeros(shape)
            np.add.at(a, (days, ks-self.offset), values)
            self.cum[name] = np.vstack((np.zeros(len(self.ks)), a.cumsum(axis=0)))
            return a

        a = add('bars', self.day, c, 1)
        add('days', *self._presence(a), 1)
        self.last = np.maximum.accumulate(np.where(a, np.arange(self.nd)[:, None], -1), axis=0)
        # Restrict rounded VWAP to feasible range only within verified precision.
        vol = b.volume.where(b.valid,0).to_numpy()
        v = b.vwap.clip(lower=b.low, upper=b.high).where(b.valid,b.close)
        add('vol', self.day, cell(v.to_numpy(), width), vol)
        add('typ', self.day, cell(((b.high+b.low+b.close)/3).to_numpy(), width), vol)
        add('visits', e.day, e.k, 1)
        done = e.loc[e.result != 0]
        add('n', done.day, done.k, 1)
        add('hold', done.day, done.k, (done.dwell >= 4).astype(int))
        add('cross', done.day, done.k, (done.result == 1).astype(int))
        add('fast', done.day, done.k, ((done.result == 1) & (done.end-done.entry <= 6)).astype(int))

    def _presence(self, a):
        d, k = np.nonzero(a)
        return d, k+self.offset

    def window(self, start, end):
        if not 0 <= start < end <= self.nd:
            raise ValueError('bounds')
        z = {key: arr[end]-arr[start] for key, arr in self.cum.items()}
        if self.bad[end] != self.bad[start]:
            z['vol'] = np.zeros_like(z['vol'])
            z['typ'] = np.zeros_like(z['typ'])
        z['class'] = classify(*(z[k] for k in ('bars','vol','days','n','hold','cross','fast')))
        z['age'] = np.where(z['days'], end-1-self.last[end-1], -1)
        return z

    def rolling(self, n):
        # Row t sees sessions [t-n,t), including the final snapshot for tomorrow.
        rows = np.full((self.nd+1, len(self.ks)), EMPTY, dtype='int8')
        for t in range(n, self.nd+1):
            rows[t] = self.window(t-n, t)['class']
        return rows

    def table(self, start=0, end=None, directional=False):
        end = end if end is not None else self.nd
        z = self.window(start, end)
        e = self.events.loc[self.events.day.between(start, end-1)]
        by_cell = dict(tuple(e.groupby('k')))
        rows, directions = [], []
        d = self.d.iloc[start:end]
        lo, hi = cell(np.array([d.low.min(), d.high.max()]), self.w)
        atr = (self.d.atr.shift()/self.d.close.shift()).to_numpy()
        for k in range(lo, hi+1):
            j = k-self.offset
            price = center(k, self.w)
            visits = by_cell.get(k, e.iloc[:0])
            nbar, vol = z['bars'][j], z['vol'][j]
            days = np.unique(self.day[(self.c == k) & (self.day >= start) & (self.day < end)])
            vola = atr[days]
            row = dict(width=self.w, lower=price-self.w/2, center=price, upper=price+self.w/2,
                       zone=LABEL[z['class'][j]], bars=nbar, time_share=nbar/z['bars'].sum(),
                       vol_share=vol/z['vol'].sum() if self.volume_ok else np.nan,
                       hlc3_share=z['typ'][j]/z['typ'].sum() if self.volume_ok else np.nan,
                       contracts_min=vol/(nbar*5) if self.volume_ok and nbar else np.nan,
                       days=len(days), months=len(set(self.dates[a][:7] for a in days)),
                       last=self.dates[days[-1]] if len(days) else '', age=z['age'][j],
                       atr_fraction=np.nanmean(vola) if np.isfinite(vola).any() else np.nan)
            row.update(self.stats(visits, end))
            rows.append(row)
            if directional:
                for side in (1, -1):
                    v = visits.loc[visits.side == side]
                    if len(v):
                        directions.append(dict(width=self.w, center=price, side=side, **self.stats(v, end)))
        return pd.DataFrame(rows), pd.DataFrame(directions)

    def stats(self, v, end):
        a = v.loc[v.result != 0]
        passed = a.loc[a.result == 1]
        # Exit after two outside closes is the fixed class rule. Acceptance
        # additionally requires a third contiguous close on that same side.
        exit_speed = self.w / (5*(passed.end - passed.entry))
        accepted = passed.loc[passed.accept == 1]
        confirm_minutes = 5*(accepted.end + 1 - accepted.entry)
        speed = self.w / confirm_minutes
        q = np.quantile(a.dwell*5, [.25,.5,.75]) if len(a) else [np.nan]*3
        row = dict(visits=len(v), resolved=len(a), censored=len(v)-len(a),
                   evidence='n>=30' if len(a)>=30 else 'insufficient', q25_min=q[0], median_min=q[1], q75_min=q[2],
                   exit2_n=len(passed), exit2_rub_min=exit_speed.median() if len(exit_speed) else np.nan,
                   pass_n=len(accepted), pass_rub_min=speed.median() if len(speed) else np.nan,
                   confirmed_30=(confirm_minutes <= 30).sum(),
                   held=(a.dwell >= 4).mean(), fast=((a.result == 1) & (a.end-a.entry <= 6)).mean())

        def rate(name, sample, success):
            m, lo, hi = ci(success, [x[:7] for x in self.dates[sample.day]], True)
            row.update({name+'_n':len(sample), name:m, name+'_lo':lo, name+'_hi':hi})

        rate('bounce', a, a.result == -1)
        rate('cross', a, a.result == 1)
        known = a.loc[a.accept >= 0]
        rate('accept', known, known.accept)
        for h in (0, 1, 3, 5):
            # First decision is absorbing. Only the return clock continues across sessions.
            known = a.loc[a.day+h < end]
            rate('return'+str(h), known, (known.ret >= 0) & (known.ret <= known.day+h))
            row['incomplete'+str(h)] = len(a)-len(known)
        return row
