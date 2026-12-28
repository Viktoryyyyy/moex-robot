"""USDRUBF daily observations only. No broker, order or messaging API."""
import argparse
import contextlib
import io
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

MSK = timezone(timedelta(hours=3))
STATE = Path.home() / ".local/state/moex-vwap10"


def fetch(start, end):
    root = Path(os.environ.get("MOEX_HOME", str(Path.home() / "moex_bot")))
    sys.path.insert(0, str(root / "moex-robot/src"))
    os.environ.setdefault("MOEX_DATA_ROOT", str(root / "data"))
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        from dotenv import load_dotenv
        load_dotenv(root / ".env")
        from moex_data.futures.liquidity_history_metrics_probe import fetch_paged_frame
        return fetch_paged_frame(
            "https://apim.moex.com", "/iss/datashop/algopack/fo/tradestats/USDRUBF.json",
            {"from": str(start), "till": str(end)}, "tradestats", 45, True)


def daily(bars, cutoff):
    b = bars.copy()
    b.columns = b.columns.str.lower()
    b["day"] = pd.to_datetime(b.tradedate).dt.strftime("%Y-%m-%d")
    b = b[b.day <= str(cutoff)].sort_values(["day", "tradetime"])
    cols = ["pr_high", "pr_low", "pr_close", "vol", "pr_vwap"]
    b[cols] = b[cols].apply(pd.to_numeric)
    if (b.empty or not b.secid.eq("USDRUBF").all() or
            b.duplicated(["day", "tradetime"]).any() or
            not np.isfinite(b[cols]).all().all() or (b.vol < 0).any() or
            not b.pr_close.between(b.pr_low, b.pr_high).all() or
            not b.pr_vwap.between(b.pr_low - .02, b.pr_high + .02).all()):
        raise ValueError("invalid TradeStats input")
    b["amount"] = b.vol * b.pr_vwap
    d = b.groupby("day").agg(high=("pr_high", "max"), low=("pr_low", "min"),
        close=("pr_close", "last"), volume=("vol", "sum"), amount=("amount", "sum"),
        last=("tradetime", "last"))
    if (d.volume <= 0).any():
        raise ValueError("empty volume")
    d.attrs["bars"] = b[["day","tradetime","pr_high","pr_low"]].to_dict("records")
    return d


def calculate(d):
    w = d[pd.to_datetime(d.index).weekday < 5].copy()
    if len(w) < 36:
        raise ValueError("insufficient weekday history")
    prev = w.close.shift()
    tr = pd.concat([w.high, prev], axis=1).max(axis=1) - pd.concat([w.low, prev], axis=1).min(axis=1)
    tr.iloc[0] = np.nan
    w["atr14"] = tr.rolling(14).mean()
    w["vwap10"] = w.amount.rolling(10).sum() / w.volume.rolling(10).sum()
    w["z"] = (w.close - w.vwap10) / w.atr14
    if not np.isfinite(w.z.tail(22)).all():
        raise ValueError("invalid ATR or VWAP")
    return w


def observe(d):
    w = calculate(d)
    last = w.iloc[-1]
    records = []
    for i in range(len(w)-21, len(w)):
        row = w.iloc[i]
        sign = 1 if row.z > 0 else -1
        crossed = [k for k in (2.5, 3.0) if sign*w.z.iloc[i-1] < k <= abs(row.z)]
        if not crossed:
            continue
        day = w.index[i]
        future = d.attrs["bars"]
        fixed = moving = None
        adverse = 0.
        for bar in future:
            dt = bar["day"]
            if not day < dt <= w.index[-1]:
                continue
            stamp = dt + " " + str(bar["tradetime"])
            j = w.index.searchsorted(dt)
            if moving is None and bar["pr_low"] <= w.vwap10.iloc[j-1] <= bar["pr_high"]:
                moving = stamp
            if fixed is None:
                adverse = max(adverse, (bar["pr_high"]-row.close if sign > 0 else row.close-bar["pr_low"])/row.atr14)
                if (bar["pr_low"] <= row.vwap10 if sign > 0 else bar["pr_high"] >= row.vwap10):
                    fixed = stamp
        age = len(w)-1-i
        records.append(dict(date=day, thresholds=crossed, side="down" if sign > 0 else "up",
            z=float(row.z), close=float(row.close), atr14=float(row.atr14),
            target=float(row.vwap10), sessions=age, fixed_msk=fixed, moving_msk=moving,
            adverse_upper_atr=float(adverse),
            status="returned" if fixed else "expired" if age == 20 else "watch"))
    return dict(instrument="USDRUBF", version=1, observation_only=True, date=w.index[-1],
        close=float(last.close), atr14=float(last.atr14), vwap10=float(last.vwap10),
        z=float(last.z), thresholds_today=records[-1]["thresholds"] if records and
        records[-1]["date"] == w.index[-1] else [], episodes=records)


def save(result):
    STATE.mkdir(parents=True, exist_ok=True, mode=0o700)
    payload = json.dumps(result, indent=2, allow_nan=False) + "\n"
    path = STATE / (result["date"] + ".json")
    if path.exists() and path.read_text() != payload:
        raise ValueError("revised data: inspect dated record")
    for target in (path, STATE / "latest.json"):
        tmp = STATE / (target.name + "." + str(os.getpid()) + ".tmp")
        tmp.write_text(payload)
        tmp.replace(target)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--csv", type=Path)
    parser.add_argument("--as-of", type=datetime.fromisoformat)
    parser.add_argument("--save", action="store_true")
    args = parser.parse_args()
    if args.save and (args.csv or args.as_of):
        parser.error("replay cannot write live output")
    end = args.as_of.date() if args.as_of else datetime.now(MSK).date() - timedelta(days=1)
    while end.weekday() > 4:
        end -= timedelta(days=1)
    start = end - timedelta(days=90)
    bars = pd.read_csv(args.csv) if args.csv else fetch(start, end)
    d = daily(bars, end)
    if d.index[-1] != str(end) or str(d.iloc[-1]["last"])[:5] < "23:45":
        raise ValueError("check holiday, shortened or missing final session")
    result = observe(d)
    if args.save:
        save(result)
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print("NO CURRENT SIGNAL:", type(exc).__name__, file=sys.stderr)
        sys.exit(1)
