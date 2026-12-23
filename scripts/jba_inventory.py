"""
Inventory of the JBA Flood Foresight SFTP archive: which days have rasters and impacts, per country.

For every country folder on the server, walks {iso}/raster/YYYY/MM/DD and {iso}/impacts/YYYY/MM/DD (listings only,
nothing is downloaded) and records, per calendar day from 1 January 2022 to today:
    raster_files, raster_bytes   files in the raster day folder and their total size (0 if the folder is missing)
    day0                         True if the day-0 'ens00' depth raster (fe{date}T0000Z_rd{date}) is there
    day0_file, day0_bytes, day0_uploaded   name, size and server timestamp (UTC) of that raster
    leads, leads_full            forecast days 1 to 10 with at least one ensemble raster / with all 51 members
    impacts_files, impacts_pop, impacts_eco   files in the impacts day folder, population / economic file there

Writes validation/results/jba_inventory.csv (one row per country and day) and jba_gaps.csv (runs of consecutive
days without a day-0 raster). Reads JBA_USERNAME / JBA_PASSWORD from the environment (e.g. `set -a; . ./.env`).

Usage:
    python scripts/jba_inventory.py          # one connection per country, about 10 minutes
"""
import csv
import datetime as dt
import os
import re
import sys
from collections import Counter
from concurrent.futures import ProcessPoolExecutor

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from events.jba_fetch import connect  # noqa: E402

RESULTS_FOLDER = os.path.join('validation', 'results')
FIRST = dt.date(2022, 1, 1)
N_MEMBERS = 51
ENS_RE = re.compile(r'_fe(\d{8})T0000Z_rd(\d{8})T0000Z_ens(\d{2})\.tif$')


def list_days(sftp, base: str) -> dict:
    """{date: [file attributes]} for every YYYY/MM/DD folder under base."""
    out = {}
    if not sftp.exists(base):
        return out
    for y in sorted(d for d in sftp.listdir(base) if d.isdigit()):
        for m in sorted(d for d in sftp.listdir(f'{base}/{y}') if d.isdigit()):
            for d in sorted(x for x in sftp.listdir(f'{base}/{y}/{m}') if x.isdigit()):
                try:
                    out[dt.date(int(y), int(m), int(d))] = sftp.listdir_attr(f'{base}/{y}/{m}/{d}')
                except (ValueError, FileNotFoundError):
                    continue
    return out


def gaps(dates_ok: set, start: dt.date, end: dt.date) -> list[tuple[dt.date, dt.date, int]]:
    """Runs of consecutive days in [start, end] that are not in dates_ok."""
    runs, cur = [], None
    d = start
    while d <= end:
        if d not in dates_ok:
            cur = (cur[0], d) if cur else (d, d)
        elif cur:
            runs.append(cur)
            cur = None
        d += dt.timedelta(days=1)
    if cur:
        runs.append(cur)
    return [(a, b, (b - a).days + 1) for a, b in runs]


def day_row(iso: str, d: dt.date, rasters: list, impacts: list) -> dict:
    day0, members = None, Counter()
    for a in rasters:
        m = ENS_RE.search(a.filename)
        if not m or m[2] != f'{d:%Y%m%d}':
            continue
        lead = (dt.datetime.strptime(m[1], '%Y%m%d').date() - d).days
        if lead == 0 and m[3] == '00':
            day0 = a
        elif 1 <= lead <= 10:
            members[lead] += 1
    names = [a.filename for a in impacts]
    return {'country': iso, 'date': d.isoformat(), 'raster_files': len(rasters),
            'raster_bytes': sum(a.st_size for a in rasters), 'day0': day0 is not None,
            'day0_file': day0.filename if day0 else '', 'day0_bytes': day0.st_size if day0 else 0,
            'day0_uploaded': f'{dt.datetime.fromtimestamp(day0.st_mtime, dt.timezone.utc):%Y-%m-%d %H:%M}' if day0 else '',
            'leads': len(members), 'leads_full': sum(n >= N_MEMBERS for n in members.values()),
            'impacts_files': len(names), 'impacts_pop': any('population_impacts' in n for n in names),
            'impacts_eco': any('economic_impacts' in n for n in names)}


def inventory(iso: str) -> list[dict]:
    with connect() as sftp:
        rasters = list_days(sftp, f'{iso}/raster')
        impacts = list_days(sftp, f'{iso}/impacts')
    return [day_row(iso, d, rasters.get(d, []), impacts.get(d, []))
            for d in (FIRST + dt.timedelta(k) for k in range((dt.date.today() - FIRST).days + 1))]


def write_csv(name: str, rows: list[dict]):
    with open(os.path.join(RESULTS_FOLDER, name), 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def main():
    os.makedirs(RESULTS_FOLDER, exist_ok=True)
    with connect() as sftp:
        countries = sorted(c for c in sftp.listdir() if sftp.isdir(c))
    rows, gap_rows = [], []
    with ProcessPoolExecutor(len(countries)) as pool:
        for iso, days in zip(countries, pool.map(inventory, countries)):
            rows += days
            ok = {dt.date.fromisoformat(r['date']) for r in days if r['day0']}
            for a, b, n in gaps(ok, FIRST, dt.date.today()):
                gap_rows.append({'country': iso, 'gap_start': a.isoformat(), 'gap_end': b.isoformat(), 'days': n})
            print(f'{iso}: {len(ok)} days with a day-0 raster, first {min(ok, default="-")}', flush=True)
    write_csv('jba_inventory.csv', rows)
    write_csv('jba_gaps.csv', gap_rows)
    print(f'Written {RESULTS_FOLDER}/jba_inventory.csv and jba_gaps.csv')


if __name__ == '__main__':
    main()
