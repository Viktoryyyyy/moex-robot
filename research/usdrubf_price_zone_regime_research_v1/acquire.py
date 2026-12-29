"""Read only via project's API adapter. Store checksummed snapshots on the client."""
import argparse
import gzip
import hashlib
import json
from pathlib import Path
import subprocess

PATHS = {
    'fo': '/iss/datashop/algopack/fo/tradestats/USDRUBF.json',
    'fx': '/iss/datashop/algopack/fx/tradestats/USD000UTSTOM.json',
    'rfud': '/iss/history/engines/futures/markets/forts/securities/USDRUBF.json',
    'cets': '/iss/history/engines/currency/markets/selt/boards/CETS/securities/USD000UTSTOM.json',
}
END = '2026-12-28'
SPOT_END = '2024-06-11'


def jobs():
    for market in ('rfud', 'cets', 'fo', 'fx'):
        spot = market in ('fx', 'cets')
        for y in range(2024 if spot else 2026, 2019 if spot else 2021, -1):
            yield f'{market}{y}', (market, max('2020-01-01' if spot else '2022-04-26',
                                                f'{y}-01-01'), min(SPOT_END if spot else END, f'{y}-12-31'))


def remote():
    import os
    import sys
    import time
    import shutil
    import pandas as pd
    from dotenv import load_dotenv
    base = Path('/home/trader/moex_bot')
    os.environ['MOEX_DATA_ROOT'] = str(base / 'data')
    sys.path[:0] = [str(base / 'moex-robot'), str(base / 'moex-robot/src')]
    load_dotenv(base / '.env')
    from moex_data.futures import liquidity_history_metrics_probe as api

    def page(start):
        if shutil.disk_usage(base).free < 5 * 2**30:
            raise RuntimeError('disk reserve')
        for i in range(4):
            time.sleep(.50 if not i else 3**i)
            try:
                return api.request_json('https://apim.moex.com', PATHS[market],
                                        {'from': a, 'till': b, 'iss.meta': 'off', 'start': start}, 40, True)
            except Exception as e:
                status = getattr(getattr(e, 'response', None), 'status_code', None)
                if i == 3 or status in (401, 403):
                    raise RuntimeError(f'{type(e).__name__} {status}') from None

    def other():
        start = total = 0
        key = 'data' if market == 'fx' else 'history'
        while True:
            r = page(start)
            idx, count, size = r[key + '.cursor']['data'][0]
            block = r[key]
            rows = block['data']
            if idx != start or (start and count != total) or not 0 < len(rows) <= size:
                raise ValueError('invalid page')
            total = count
            yield pd.DataFrame(rows, columns=block['columns'])
            start += len(rows)
            if start == total:
                return

    for key in sys.argv[2:]:
        market, a, b = dict(jobs())[key]
        frames = api.tradestats_source.iter_tradestats_history(page, 'USDRUBF', a, b) if market == 'fo' else other()
        frame = pd.concat(frames, ignore_index=True)
        frame.columns = frame.columns.str.lower()
        data = frame.to_csv(index=False, lineterminator='\n').encode()
        blob = gzip.compress(data, compresslevel=3, mtime=0)
        print(key, len(blob), hashlib.sha256(data).hexdigest(), flush=True)
        sys.stdout.buffer.write(blob)
        sys.stdout.buffer.flush()
        del frame, data, blob


def fetch(root, config):
    root.mkdir(parents=True, exist_ok=True)
    needed = []
    for key, _ in jobs():
        target = root / (key + '.csv.gz')
        if not target.exists():
            needed.append(key)
        elif hashlib.sha256(gzip.decompress(target.read_bytes())).hexdigest() != target.with_suffix('.sha256').read_text():
            raise ValueError('cached hash mismatch ' + key)
    if not needed:
        return
    cmd = ['ssh', '-F', config, '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes',
           '-o', 'ConnectTimeout=20', '-o', 'ServerAliveInterval=30', 'moex',
           'nice -n 15 env OPENBLAS_NUM_THREADS=1 /home/trader/moex_bot/venv/bin/python -B - remote ' + ' '.join(needed)]
    with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        proc.stdin.write(Path(__file__).read_bytes())
        proc.stdin.close()
        for key in needed:
            header = proc.stdout.readline().decode().split()
            if len(header) != 3 or header[0] != key:
                raise ValueError('incomplete export ' + key)
            blob = proc.stdout.read(int(header[1]))
            if hashlib.sha256(gzip.decompress(blob)).hexdigest() != header[2]:
                raise ValueError('transport checksum ' + key)
            target = root / (key + '.csv.gz')
            target.with_suffix('.sha256').write_text(header[2])
            target.with_suffix('.part').write_bytes(blob)
            target.with_suffix('.part').replace(target)
            print(key, len(blob), header[2], flush=True)
        if proc.wait():
            raise RuntimeError('remote failed')


if __name__ == '__main__':
    import sys
    if sys.argv[1:2] == ['remote']:
        remote()
    else:
        parser = argparse.ArgumentParser()
        parser.add_argument('private_dir', type=Path)
        parser.add_argument('--ssh-config', required=True)
        args = parser.parse_args()
        fetch(args.private_dir, args.ssh_config)
