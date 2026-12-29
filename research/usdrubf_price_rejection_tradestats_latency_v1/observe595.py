"""One date, one interval, at most 24 authenticated GETs. No files written here."""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from pathlib import Path
import sys
import json
import time
import math

MSK = ZoneInfo('Europe/Moscow')
FIELDS = ['pr_open','pr_high','pr_low','pr_close','vol','vol_b','vol_s',
          'oi_open','oi_high','oi_low','oi_close']


def now():
    return datetime.now(MSK)


def label(t):
    return t.isoformat(timespec='milliseconds')


def observe(api,endpoint):
    import requests
    day = str(endpoint.date())
    stamp = endpoint.strftime('%H:%M:%S')
    launch = endpoint-timedelta(seconds=11)
    time.sleep(max(0.,(launch-now()).total_seconds()))
    previous_start = -math.inf
    previous = None
    version = 0
    for _ in range(24):
        time.sleep(max(0.,previous_start+3-time.monotonic()))
        if (now()-endpoint).total_seconds()>68:
            break
        previous_start = time.monotonic()
        sent = now()
        url = 'https://apim.moex.com'+api.tradestats_source.tradestats_instrument_path('USDRUBF')
        response = requests.get(url,headers=api.auth_headers(True),timeout=6,allow_redirects=False,
                                params={'from':day,'till':day,'iss.meta':'off','start':0,'limit':1000})
        body = response.content
        receipt = now()
        if response.status_code!=200:
            print(json.dumps(dict(status=response.status_code,at=label(receipt))),flush=True)
            return
        reply = json.loads(body)
        frame,_ = api.tradestats_source.tradestats_page(reply,'USDRUBF',day,day)
        cursor = api.tradestats_source._tradestats_cursor(reply,0,len(frame))
        if (cursor and cursor[1]!=len(frame)) or not len(frame):
            raise ValueError('incomplete session')
        frame.columns = frame.columns.str.lower()
        selected = frame[frame.tradetime==stamp]
        if len(selected)>1:
            raise ValueError('duplicate')
        info = dict(sent=label(sent),received=label(receipt),target=label(endpoint),
                    latest=frame.tradetime.max(),present=bool(len(selected)),status=200)
        if len(selected):
            row = selected.iloc[0]
            identity = tuple(str(row[x]) for x in sorted(frame.columns))
            version += int(previous is None or previous!=identity)
            previous = identity
            info.update(version=version,source=str(row.systime),complete=bool(row[FIELDS].notna().all()))
        info.update(processed=label(now()),elapsed_ms=round((time.monotonic()-previous_start)*1000,2))
        print(json.dumps(info),flush=True)


def main():
    import os
    import shutil
    from dotenv import load_dotenv
    base = Path('/home/trader/moex_bot')
    if shutil.disk_usage(base).free<5*2**30:
        raise RuntimeError('reserve')
    os.environ['MOEX_DATA_ROOT'] = str(base/'data')
    sys.path[:0] = [str(base/'moex-robot'),str(base/'moex-robot/src')]
    load_dotenv(base/'.env')
    from moex_data.futures import liquidity_history_metrics_probe as api
    if not os.getenv('MOEX_API_KEY','').strip():
        raise RuntimeError('APIM unavailable')
    t = now()+timedelta(seconds=16)
    endpoint = t.replace(second=0,microsecond=0)+timedelta(minutes=5-t.minute%5)
    print(json.dumps(dict(scheduled=label(endpoint),clock=label(now()))),flush=True)
    observe(api,endpoint)


if __name__=='__main__':
    try:
        main()
    except Exception as error:
        print(json.dumps(dict(error=type(error).__name__)),flush=True)
        sys.exit(1)
