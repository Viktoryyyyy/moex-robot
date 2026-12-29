"""Optional read-only client for #589. Only the client persists private evidence."""
import datetime as dt
import gzip
import json
from pathlib import Path
import subprocess
import sys

ROUTE = '/iss/engines/futures/markets/forts/boards/RFUD/securities/USDRUBF/candles.json'


def pause(day, end):
    if day == '2025-04-22' and 835 <= end <= 860:
        return True
    if day >= '2026-03-23':
        return False
    return end == 845 or (day >= '2022-05-30' and 1135 <= end <= 1145)


def windows(source):
    import pandas as pd
    result = []
    for y in reversed(range(2022, 2027)):
        b = pd.read_csv(source / f'fo{y}.csv.gz', usecols=['tradedate','tradetime'])
        for day, g in b.groupby('tradedate', sort=True):
            ends = sorted(int(x[:2])*60+int(x[3:5]) for x in g.tradetime)
            groups = []
            for a, z in zip(ends, ends[1:]):
                if all(pause(day,t) for t in range(a+5,z,5)):
                    continue
                if groups and z - groups[-1][0] <= 450:
                    groups[-1][1] = z
                else:
                    groups.append([a-5,z])
            result += [(day,a,z) for a,z in groups]
    return result


def remote():
    import os
    import shutil
    import time
    from dotenv import load_dotenv
    base = Path('/home/trader/moex_bot')
    load_dotenv(base / '.env')
    os.environ['MOEX_DATA_ROOT'] = str(base / 'data')
    sys.path[:0] = [str(base/'moex-robot'), str(base/'moex-robot/src')]
    from moex_data.futures import liquidity_history_metrics_probe as api
    for day,a,z in json.loads(sys.stdin.readline()):
        start = dt.datetime.fromisoformat(day) + dt.timedelta(minutes=a)
        stop = start + dt.timedelta(minutes=z-a, seconds=-1)
        if not ('2022-04-26' <= day <= '2026-12-28' and 0 < z-a <= 450):
            raise ValueError('scope')
        if shutil.disk_usage(base).free < 5 * 2**30:
            raise RuntimeError('reserve')
        for delay in (.5, 3, 9):
            time.sleep(delay)
            try:
                data = api.request_json('https://apim.moex.com', ROUTE,
                                        {'from':str(start),'till':str(stop),'interval':1,
                                         'iss.meta':'off'}, 30, True)['candles']
                print(json.dumps([day,a,z,data],separators=(',',':')),flush=True)
                break
            except Exception as e:
                status = getattr(getattr(e, 'response', None), 'status_code', None)
                if status in (401,403) or delay == 9:
                    raise RuntimeError((type(e).__name__,status)) from None


def client(source,private,config):
    import shlex
    target = private/'minutes.jsonl.gz'
    done = set()
    if target.exists():
        with gzip.open(target,'rt') as f:
            done = {tuple(json.loads(line)[:3]) for line in f}
    jobs = [x for x in windows(source) if x not in done]
    print('pending',len(jobs),flush=True)
    if not jobs:
        return
    cmd = ('cd ~/moex_bot && source venv/bin/activate && cd moex-robot && python -B -c ' +
           shlex.quote(Path(__file__).read_text(encoding='utf8') + '\nremote()'))
    with subprocess.Popen(['ssh','-F',str(config),'-o','BatchMode=yes','-o','StrictHostKeyChecking=yes',
                           '-o','ConnectTimeout=20','moex',cmd],stdout=subprocess.PIPE,
                          stdin=subprocess.PIPE) as proc:
        proc.stdin.write((json.dumps(jobs)+'\n').encode())
        proc.stdin.close()
        for i,line in enumerate(proc.stdout):
            item = json.loads(line)
            if tuple(item[:3]) != jobs[i]:
                raise ValueError('unexpected response')
            with gzip.open(target,'ab') as f:
                f.write(line)
            if i%100==0:
                print(i+1,len(item[3]['data']),flush=True)
        if proc.wait():
            raise RuntimeError('SSH read incomplete, resume with same arguments')


if __name__ == '__main__' and len(sys.argv) == 4:
    client(*map(Path,sys.argv[1:]))
