"""
Save the JBA data needed by the A/B/C comparison before JBA clears its SFTP server:
    - day-0 'ens00' depth raster of every day            -> data_events_v2/_daily/{iso}/
    - day-0 population and economic impact per district  -> data_events_v2/_impacts/{iso}.csv
      (iso, date, adm2_code, pop_1, pop_5, pop_11, eco_1, eco_5, eco_11; agreed over the ensemble members with
      utils.dataframe.agg_threshold, as the legacy pipeline does)

Rerunnable: days already saved are skipped. Read-only on the server.

Usage: set -a; . ./.env; set +a
       python scripts/save_case_data.py                                   # replay windows of all the cases
       python scripts/save_case_data.py --window moz 2026-02-10 2026-02-28
"""
import argparse
import datetime as dt
import io
import os
import sys
import zipfile

import pandas as pd
import yaml

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from events.jba_fetch import connect, fetch_day0  # noqa: E402
from events.runner import OUT_ROOT  # noqa: E402
from utils.dataframe import agg_threshold  # noqa: E402

CASES_FILE = os.path.join('validation', 'field_events.yaml')
IMPACTS_CACHE = os.path.join(OUT_ROOT, '_impacts')
BANDS = {'band_1': '1', 'band_5': '5', 'band_11': '11'}


def day0_impacts(raw: bytes, prefix: str) -> pd.DataFrame:
    """Agreed day-0 value per district. Row 2 of the file holds the dates; the first column of a band is day 0."""
    df = pd.read_csv(io.BytesIO(raw), dtype=str)
    df = df[df['admin_code'].notna() & (df['admin_code'] != 'total')]
    df = df[['admin_code', *BANDS]].astype(float)
    out = df.groupby('admin_code').agg(agg_threshold)
    return out.rename(columns={b: f'{prefix}_{n}' for b, n in BANDS.items()})


def fetch_impacts(sftp, iso: str, date: dt.date) -> pd.DataFrame:
    """District table of one day (empty if the server has no impacts that day)."""
    folder = f'{iso}/impacts/{date:%Y/%m/%d}'
    try:
        names = sftp.listdir(folder)
    except FileNotFoundError:
        return pd.DataFrame()
    parts = []
    for kind, prefix in (('population', 'pop'), ('economic', 'eco')):
        match = sorted(n for n in names if f'rd{date:%Y%m%d}' in n and f'{kind}_impacts.csv' in n)
        if not match:
            continue
        name = match[-1]   # '.csv.zip' sorts after '.csv': same content, about 20 times smaller
        buf = io.BytesIO()
        sftp.getfo(f'{folder}/{name}', buf)
        raw = buf.getvalue()
        if name.endswith('.zip'):
            with zipfile.ZipFile(io.BytesIO(raw)) as z:
                raw = z.read(z.namelist()[0])
        if not raw.strip():   # JBA left some empty files in 2022
            print(f'{iso} {date}: {name} is empty', flush=True)
            continue
        parts.append(day0_impacts(raw, prefix))
    if not parts:
        return pd.DataFrame()
    out = pd.concat(parts, axis=1).rename_axis('adm2_code').reset_index()
    out.insert(0, 'date', f'{date:%Y-%m-%d}')
    out.insert(0, 'iso', iso)
    return out


def save_window(sftp, iso: str, start: dt.date, end: dt.date):
    os.makedirs(IMPACTS_CACHE, exist_ok=True)
    path = os.path.join(IMPACTS_CACHE, f'{iso}.csv')
    table = pd.read_csv(path) if os.path.exists(path) else pd.DataFrame(columns=['date'])
    done, new = set(table['date']), []
    no_raster, no_impacts = [], []
    for k in range((end - start).days + 1):
        d = start + dt.timedelta(days=k)
        if fetch_day0(iso, d, sftp=sftp) is None:
            no_raster.append(str(d))
        if f'{d:%Y-%m-%d}' not in done:
            day = fetch_impacts(sftp, iso, d)
            if day.empty:
                no_impacts.append(str(d))
            else:
                new.append(day)
    if new:
        table = pd.concat([table, *new]).sort_values(['date', 'adm2_code'])
        table.to_csv(path, index=False)
    print(f'{iso} {start} -> {end}: {len(new)} new impact days, no raster {no_raster or "-"}, '
          f'no impacts {no_impacts or "-"}', flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--window', nargs=3, action='append', metavar=('ISO', 'START', 'END'), help='default: all cases')
    a = p.parse_args()
    if a.window:
        windows = a.window
    else:
        with open(CASES_FILE) as f:
            windows = [(c['country'], *map(str, c['replay'])) for c in yaml.safe_load(f)['cases']]
    with connect() as sftp:
        for iso, s, e in windows:
            save_window(sftp, iso, dt.date.fromisoformat(s), dt.date.fromisoformat(e))


if __name__ == '__main__':
    main()
