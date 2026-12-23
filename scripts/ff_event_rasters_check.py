"""
Count the daily depth rasters still kept in the event folders of ff.arc.int for each field event of
validation/field_events.yaml. Without --download, only the country JSON and folder listings are read.
With --download, the rasters of the replay window and the event JSON (district impacts) are saved in
data_events_v2/_ff/{event}/, where scripts/compare_scenarios.py reads them.
With --not-on-jba, the day-0 rasters of every event day that is no longer on the JBA server (according to
validation/results/jba_inventory.csv) are saved in data_events_v2/_ff_archive/{iso}/, whatever the case.

Only days that belong to a legacy event are kept there, so a missing day does not prove there was no flood.

Usage: python scripts/ff_event_rasters_check.py [--cases freddy_moz gamane_mdg] [--download]
       python scripts/ff_event_rasters_check.py --not-on-jba
"""
import argparse
import csv
import datetime as dt
import glob
import json
import os
import re
import urllib.request

import yaml

URL = 'https://ff.arc.int/data'
OUT = os.path.join('data_events_v2', '_ff')
ARCHIVE = os.path.join('data_events_v2', '_ff_archive')
INVENTORY = os.path.join('validation', 'results', 'jba_inventory.csv')
CASES = os.path.join(os.path.dirname(__file__), '..', 'validation', 'field_events.yaml')
TIF_RE = re.compile(r'href="([^"]*_fe(\d{8})T\d{4}Z_rd(\d{8})T\d{4}Z[^"]*_depth\.tif)"')


def get_bytes(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=120) as r:
        return r.read()


def get(url: str) -> str:
    return get_bytes(url).decode()


def raster_days(html: str) -> set:
    """Days (YYYYMMDD) with a day-0 raster (forecast date == run date) in a folder listing."""
    return {fe for _, fe, rd in TIF_RE.findall(html) if fe == rd}


def save_file(url: str, path: str):
    if not os.path.exists(path):
        with open(path + '.part', 'wb') as f:
            f.write(get_bytes(url))
        os.replace(path + '.part', path)


def save_not_on_jba():
    """Day-0 rasters of the event folders for the days that JBA no longer has. Files already in _ff are not repeated."""
    on_jba = {}
    with open(INVENTORY) as f:
        for r in csv.DictReader(f):
            days = on_jba.setdefault(r['country'], set())
            if r['day0'] == 'True':
                days.add(r['date'].replace('-', ''))
    local = {os.path.basename(p) for p in glob.glob(os.path.join(OUT, '*', '*.tif'))}
    for iso, days in on_jba.items():
        os.makedirs(os.path.join(ARCHIVE, iso), exist_ok=True)
        found, saved = set(), 0
        for events in json.loads(get(f'{URL}/{iso}/{iso}.json'))['year_by_year'].values():
            for event in events:
                if not re.fullmatch(r'\d{4}_\d{2}_\d{2}', event):
                    continue
                url = f'{URL}/{iso}/events/{event.replace("_", "/")}/'
                for name, fe, rd in TIF_RE.findall(get(url)):
                    if fe != rd or fe in days or fe in found:
                        continue
                    found.add(fe)
                    if name not in local:
                        save_file(url + name, os.path.join(ARCHIVE, iso, name))
                        saved += 1
        print(f'{iso}: {len(found)} days not on JBA, {saved} in {ARCHIVE}, {len(found) - saved} in {OUT}', flush=True)


def save_event(url: str, event: str, html: str, window: set):
    wanted = [n for n, fe, rd in TIF_RE.findall(html) if fe == rd and fe in window]
    if not wanted:
        return
    folder = os.path.join(OUT, event)
    os.makedirs(folder, exist_ok=True)
    for name in [f'{event}.json', *wanted]:
        save_file(url + name, os.path.join(folder, name))


def country_days(iso: str, years: set, save_window: set = None) -> set:
    by_year = json.loads(get(f'{URL}/{iso}/{iso}.json'))['year_by_year']
    days = set()
    for year in sorted(years):
        for event in by_year.get(str(year), {}):
            if re.fullmatch(r'\d{4}_\d{2}_\d{2}', event):
                url = f'{URL}/{iso}/events/{event.replace("_", "/")}/'
                html = get(url)
                days |= raster_days(html)
                if save_window:
                    save_event(url, event, html, save_window)
    return days


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--cases', nargs='*', default=None, help='case ids (default: all)')
    p.add_argument('--download', action='store_true', help='save the rasters of the window and the event JSON')
    p.add_argument('--not-on-jba', action='store_true', help='save every event day that JBA no longer has')
    args = p.parse_args()
    if args.not_on_jba:
        save_not_on_jba()
        return
    with open(CASES) as f:
        cases = [c for c in yaml.safe_load(f)['cases'] if not args.cases or c['id'] in args.cases]
    for c in cases:
        start, end = (dt.date.fromisoformat(str(d)) for d in c['replay'])
        window = [start + dt.timedelta(i) for i in range((end - start).days + 1)]
        # an event can start in the year before the window
        found = country_days(c['country'], {start.year - 1, start.year, end.year},
                             {f'{d:%Y%m%d}' for d in window} if args.download else None)
        n = sum(f'{d:%Y%m%d}' in found for d in window)
        print(f'{c["id"]:24s} {n:3d}/{len(window)} days')


if __name__ == '__main__':
    main()
