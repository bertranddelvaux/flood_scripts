"""
Does GloFAS have forecasts on days when the JBA Flood Foresight archive has none?

Two checks, both against the Copernicus Early Warning Data Store (EWDS):
  1. catalogue: number of forecast days per month listed for GloFAS v4 (no download, no credentials)
  2. download: one small control forecast (24 h lead time) for each date given, over a small box, and the
     number of river cells and the peak discharge it contains (needs ~/.cdsapirc and the cdsapi + eccodes
     packages, e.g. `uv run --no-project --with cdsapi --with eccodes python scripts/glofas_availability_check.py`)

Note (EWDS, 14 Dec 2026): one system version per request; `version_4_0` covers forecasts up to 8 Dec 2026,
`version_4_0_legacy` the v4 forecasts from 9 Dec 2026 (GloFAS v5.0 release).

Usage:
    python scripts/glofas_availability_check.py --catalogue 2023 2024
    python scripts/glofas_availability_check.py --download 2023-10-01 2024-03-28 2024-06-15 2024-09-15
"""
import argparse
import json
import math
import os
import urllib.request

EWDS = 'https://ewds.climate.copernicus.eu/api/retrieve/v1/processes/cems-glofas-forecast'
# small boxes (N, W, S, E) over the six countries; the first one containing the date's case is used
BOX = {'moz': [-15, 32, -27, 41], 'mdg': [-15, 43, -26, 51], 'civ': [6, -5, 4.5, -3], 'tgo': [7, 0, 6, 2],
       'gha': [7, -1, 5, 1], 'mwi': [-13, 33, -17, 36]}
DEFAULT_BOX = {'2023-10-01': 'moz', '2024-03-28': 'mdg', '2024-06-15': 'civ', '2024-09-15': 'tgo'}


def catalogue(years: list[str], version: str = 'version_4_0') -> dict[str, int]:
    out = {}
    for y in years:
        for m in range(1, 13):
            body = json.dumps({'inputs': {'system_version': [version], 'product_type': ['control_forecast'],
                                          'year': [y], 'month': [f'{m:02d}']}}).encode()
            req = urllib.request.Request(f'{EWDS}/constraints', body, {'Content-Type': 'application/json'})
            with urllib.request.urlopen(req, timeout=60) as r:
                out[f'{y}-{m:02d}'] = len(json.load(r).get('day', []))
    return out


def download(dates: list[str], folder: str, iso: str | None = None) -> list[dict]:
    import cdsapi
    import eccodes
    c = cdsapi.Client(quiet=True, progress=False)
    os.makedirs(folder, exist_ok=True)
    rows = []
    for date in dates:
        y, m, d = date.split('-')
        target = os.path.join(folder, f'glofas_v4_control_{date}.grib')
        c.retrieve('cems-glofas-forecast', {
            'system_version': ['version_4_0'], 'forcing': ['ecmwf_ifs'], 'product_type': ['control_forecast'],
            'timespan': ['time_mean'], 'variable': ['average_river_discharge_in_the_last_24_hours'],
            'year': [y], 'month': [m], 'day': [d], 'leadtime_hour': ['24'],
            'area': BOX[iso or DEFAULT_BOX.get(date, 'moz')], 'data_format': 'grib',
            'download_format': 'unarchived'}, target)
        with open(target, 'rb') as fh:
            g = eccodes.codes_grib_new_from_file(fh)
            miss = eccodes.codes_get(g, 'missingValue')
            vals = [v for v in eccodes.codes_get_values(g) if v != miss and not math.isnan(v)]
            rows.append({'date': date, 'grib_date': eccodes.codes_get(g, 'dataDate'),
                         'river_cells': sum(1 for v in vals if v > 1), 'max_m3s': round(max(vals), 1)})
            eccodes.codes_release(g)
        print(rows[-1])
    return rows


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--catalogue', nargs='*', metavar='YEAR')
    p.add_argument('--download', nargs='*', metavar='YYYY-MM-DD')
    p.add_argument('--country', default=None, choices=sorted(BOX))
    p.add_argument('--folder', default=os.path.join('validation', 'results', 'glofas_check'))
    a = p.parse_args()
    if a.catalogue:
        for k, n in catalogue(a.catalogue).items():
            print(k, n)
    if a.download:
        download(a.download, a.folder, a.country)


if __name__ == '__main__':
    main()
