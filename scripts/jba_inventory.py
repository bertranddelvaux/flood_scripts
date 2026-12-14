"""
Inventory of the JBA Flood Foresight SFTP archive: which days have rasters and impacts, per country.

For every country folder on the server, walks {iso}/raster/YYYY/MM/DD and {iso}/impacts/YYYY/MM/DD and records,
per calendar day from the first year on the server to today:
    raster_files   number of files in the raster day folder (0 if the folder is missing)
    day0           True if the day-0 'ens00' depth raster (fe{date}T0000Z_rd{date}) is there
    impacts_files  number of files in the impacts day folder

Writes validation/results/jba_inventory.csv (one row per country and day) and jba_gaps.csv (runs of consecutive
days without a day-0 raster). Reads JBA_USERNAME / JBA_PASSWORD from the environment (e.g. `set -a; . ./.env`).

Usage:
    python scripts/jba_inventory.py
"""
import csv
import datetime as dt
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from events.jba_fetch import connect  # noqa: E402

RESULTS_FOLDER = os.path.join('validation', 'results')


def list_days(sftp, base: str) -> dict[dt.date, list[str]]:
    """Return {date: [file names]} for every YYYY/MM/DD folder under base."""
    out = {}
    if not sftp.exists(base):
        return out
    for y in sorted(d for d in sftp.listdir(base) if d.isdigit()):
        for m in sorted(d for d in sftp.listdir(f'{base}/{y}') if d.isdigit()):
            for d in sorted(x for x in sftp.listdir(f'{base}/{y}/{m}') if x.isdigit()):
                try:
                    out[dt.date(int(y), int(m), int(d))] = sftp.listdir(f'{base}/{y}/{m}/{d}')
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


def main():
    today = dt.date.today()
    os.makedirs(RESULTS_FOLDER, exist_ok=True)
    rows, gap_rows = [], []
    with connect() as sftp:
        countries = sorted(c for c in sftp.listdir() if sftp.isdir(c))
        for iso in countries:
            rasters = list_days(sftp, f'{iso}/raster')
            impacts = list_days(sftp, f'{iso}/impacts')
            if not rasters:
                continue
            first = dt.date(min(rasters).year, 1, 1)
            day0_ok = set()
            d = first
            while d <= today:
                names = rasters.get(d, [])
                tag = f'fe{d:%Y%m%d}T0000Z_rd{d:%Y%m%d}'
                has0 = any(tag in n and 'ens00' in n and 'Agreement' not in n for n in names)
                if has0:
                    day0_ok.add(d)
                rows.append({'country': iso, 'date': d.isoformat(), 'raster_files': len(names), 'day0': has0,
                             'impacts_files': len(impacts.get(d, []))})
                d += dt.timedelta(days=1)
            for a, b, n in gaps(day0_ok, first, today):
                gap_rows.append({'country': iso, 'gap_start': a.isoformat(), 'gap_end': b.isoformat(), 'days': n})
            print(f'{iso}: {len(day0_ok)} days with a day-0 raster since {first}, first {min(rasters)}')

    with open(os.path.join(RESULTS_FOLDER, 'jba_inventory.csv'), 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    with open(os.path.join(RESULTS_FOLDER, 'jba_gaps.csv'), 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=['country', 'gap_start', 'gap_end', 'days'])
        w.writeheader()
        w.writerows(gap_rows)
    print(f'Written {RESULTS_FOLDER}/jba_inventory.csv and jba_gaps.csv')


if __name__ == '__main__':
    main()
