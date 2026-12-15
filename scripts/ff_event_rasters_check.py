"""
Count the daily depth rasters still kept in the event folders of ff.arc.int for each field event of
validation/field_events.yaml. Read-only: nothing is downloaded except the country JSON and folder listings.

Only days that belong to a legacy event are kept there, so a missing day does not prove there was no flood.

Usage: python scripts/ff_event_rasters_check.py [--cases freddy_moz gamane_mdg]
"""
import argparse
import datetime as dt
import json
import os
import re
import urllib.request

import yaml

URL = 'https://ff.arc.int/data'
CASES = os.path.join(os.path.dirname(__file__), '..', 'validation', 'field_events.yaml')
TIF_RE = re.compile(r'href="[^"]*_fe(\d{8})T\d{4}Z_rd(\d{8})T\d{4}Z[^"]*_depth\.tif"')


def get(url: str) -> str:
    with urllib.request.urlopen(url, timeout=60) as r:
        return r.read().decode()


def raster_days(html: str) -> set:
    """Days (YYYYMMDD) with a day-0 raster (forecast date == run date) in a folder listing."""
    return {fe for fe, rd in TIF_RE.findall(html) if fe == rd}


def country_days(iso: str, years: set) -> set:
    by_year = json.loads(get(f'{URL}/{iso}/{iso}.json'))['year_by_year']
    days = set()
    for year in sorted(years):
        for event in by_year.get(str(year), {}):
            if re.fullmatch(r'\d{4}_\d{2}_\d{2}', event):
                days |= raster_days(get(f'{URL}/{iso}/events/{event.replace("_", "/")}/'))
    return days


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--cases', nargs='*', default=None, help='case ids (default: all)')
    args = p.parse_args()
    with open(CASES) as f:
        cases = [c for c in yaml.safe_load(f)['cases'] if not args.cases or c['id'] in args.cases]
    for c in cases:
        start, end = (dt.date.fromisoformat(str(d)) for d in c['replay'])
        window = [start + dt.timedelta(i) for i in range((end - start).days + 1)]
        # an event can start in the year before the window
        found = country_days(c['country'], {start.year - 1, start.year, end.year})
        n = sum(f'{d:%Y%m%d}' in found for d in window)
        print(f'{c["id"]:24s} {n:3d}/{len(window)} days')


if __name__ == '__main__':
    main()
