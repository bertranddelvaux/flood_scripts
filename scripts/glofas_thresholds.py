"""
GloFAS v5 flood thresholds (return levels), published by ECMWF as attachments of the page
https://confluence.ecmwf.int/display/CEMS/Auxiliary+Data.

  --download  Gumbel parameters (mu, sigma) and the 2, 5 and 20-year levels: 5 files of about 20 MB. Sizes are read
              before downloading; it stops above --max-mb. Address, size, date and SHA-256 go to sources.json.
  --check     the grid is the one of the v5 upstream area, the levels calculated from mu and sigma match the published
              ones, the Shire at Chikwawa, and the large rivers of the six countries.

Usage (xarray is not in the Poetry venv):
    uv run --no-project --with xarray --with netcdf4 --with geopandas --with rasterio --with requests \\
        python scripts/glofas_thresholds.py --download --check
"""
import argparse
import datetime as dt
import hashlib
import json
import os

import numpy as np

FOLDER = os.path.join('data_events_v2', '_cache', 'glofas')
SITE = 'https://confluence.ecmwf.int'
ATTACHMENTS = f'{SITE}/rest/api/content/242067380/child/attachment'
RETURN_PERIODS = [2, 5, 20]
FILES = ['mu', 'sigma'] + [f'rl_{t}.0' for t in RETURN_PERIODS]
PREFIX = 'flood_threshold_glofas_v5_'
# levels of the note of 28 Dec 2026, from station files of the Netherlands Red Cross (m3/s)
NOTE_CHIKWAWA = {2: 1630, 5: 2037, 20: 2566}


def return_level(mu, sigma, years: float):
    """Flow (m3/s) reached on average once every `years` years: quantile of the Gumbel law (mu, sigma)."""
    if years <= 1:
        raise ValueError('the return period must be above 1 year')
    return mu - sigma * np.log(-np.log(1 - 1 / years))


def level_problems(levels: list, mask: np.ndarray) -> dict:
    """Cells of `mask` with a missing level, a level <= 0, or levels not increasing with the return period."""
    s = np.stack([lv[mask] for lv in levels])
    ok = np.isfinite(s).all(0)
    return {'cells': int(mask.sum()), 'missing': int((~ok).sum()), 'zero_or_less': int((s[:, ok] <= 0).any(0).sum()),
            'not_increasing': int((np.diff(s[:, ok], axis=0) <= 0).any(0).sum())}


def attachments() -> dict:
    """{file name: attachment} of the ECMWF page."""
    import requests
    out, start = {}, 0
    while True:
        r = requests.get(ATTACHMENTS, params={'limit': 100, 'start': start, 'expand': 'version'}, timeout=60)
        r.raise_for_status()
        page = r.json()
        out.update({a['title']: a for a in page['results']})
        start += page['size']
        if 'next' not in page['_links'] or not page['size']:
            return out


def download(folder: str, max_mb: float):
    import requests
    os.makedirs(folder, exist_ok=True)
    names = [n for n in (f'{PREFIX}{f}.nc' for f in FILES) if not os.path.exists(os.path.join(folder, n))]
    if not names:
        return
    found = attachments()
    missing = [n for n in names if n not in found]
    if missing:
        raise SystemExit(f'Not on the ECMWF page any more: {missing}')
    total = sum(found[n]['extensions']['fileSize'] for n in names) / 1e6
    print(f'{len(names)} files, {total:.1f} MB')
    if total > max_mb:
        raise SystemExit(f'Above the limit of {max_mb} MB, nothing downloaded')
    log = os.path.join(folder, 'sources.json')
    sources = json.load(open(log)) if os.path.exists(log) else {}
    for n in names:
        a, path, sha, size = found[n], os.path.join(folder, n), hashlib.sha256(), 0
        url = SITE + a['_links']['download']
        with requests.get(url, stream=True, timeout=300) as r:
            r.raise_for_status()
            with open(path + '.part', 'wb') as f:
                for chunk in r.iter_content(1 << 20):
                    f.write(chunk)
                    sha.update(chunk)
                    size += len(chunk)
        if size != a['extensions']['fileSize']:
            raise SystemExit(f'{n}: {size} bytes received, {a["extensions"]["fileSize"]} expected')
        os.replace(path + '.part', path)
        sources[n] = {'url': url, 'bytes': size, 'sha256': sha.hexdigest(), 'published': a['version']['when'],
                      'downloaded': dt.date.today().isoformat()}
        with open(log, 'w') as f:
            json.dump(sources, f, indent=2)
        print(f'\t{n}: {size / 1e6:.1f} MB')


def load(folder: str) -> tuple:
    """({'mu', 'sigma', 2, 5, 20: array}, lat, lon), north up, checked to be on one grid."""
    import xarray as xr
    out, lat, lon = {}, None, None
    for f in FILES:
        ds = xr.open_dataset(os.path.join(folder, f'{PREFIX}{f}.nc'))
        name = [v for v in ds.data_vars if ds[v].ndim == 2]
        assert len(name) == 1, f'{f}: variables {list(ds.data_vars)}'
        a = ds[name[0]].sortby('lat', ascending=False)
        if lat is None:
            lat, lon = a.lat.values, a.lon.values
        assert np.allclose(a.lat, lat, atol=1e-6) and np.allclose(a.lon, lon, atol=1e-6), f'{f}: other grid'
        out[int(float(f[3:])) if f.startswith('rl_') else f] = a.values
    return out, lat, lon


def check(folder: str, compare_folder: str):
    import geopandas as gpd
    import pandas as pd
    import xarray as xr
    from rasterio import features
    from rasterio.transform import from_origin
    from scripts.glofas_v4_v5_compare import COUNTRIES, LARGE_KM2, POINTS
    lv, lat, lon = load(folder)
    up = xr.open_dataset(os.path.join(compare_folder, 'upstream_area_v5.nc')).Band1.sortby('lat', ascending=False)
    same = up.shape == lv['mu'].shape and np.allclose(up.lat, lat, atol=1e-3) and np.allclose(up.lon, lon, atol=1e-3)
    print(f'1. Grid {lv["mu"].shape}, same as the v5 upstream area: {same}')
    if not same:
        raise SystemExit('Different grids')
    km2 = up.values / 1e6
    print(f'   land cells: upstream area {np.isfinite(km2).sum()}, mu {np.isfinite(lv["mu"]).sum()}, '
          f'both {(np.isfinite(km2) & np.isfinite(lv["mu"])).sum()}')

    print('2. Levels calculated from mu and sigma, against the published ones (cells of 1 m3/s or more)')
    for t in RETURN_PERIODS:
        calc, ref = return_level(lv['mu'], lv['sigma'], t), lv[t]
        ok = np.isfinite(calc) & np.isfinite(ref) & (ref >= 1)
        rel = np.abs(calc[ok] - ref[ok]) / ref[ok]
        print(f'   {t:>2} years: {ok.sum()} cells, relative difference median {np.median(rel):.2e}, '
              f'99.9% {np.percentile(rel, 99.9):.2e}, max {rel.max():.2e}; '
              f'missing in one only {(np.isfinite(calc) != np.isfinite(ref)).sum()}')

    la, lo = POINTS['Shire at Chikwawa']
    r, c = np.abs(lat - la).argmin(), np.abs(lon - lo).argmin()
    print(f'3. Shire at Chikwawa ({lat[r]:.3f}, {lon[c]:.3f}), {km2[r, c]:.0f} km2')
    for t in RETURN_PERIODS:
        print(f'   {t:>2} years: {lv[t][r, c]:.1f} m3/s, note {NOTE_CHIKWAWA[t]}')

    tr = from_origin(lon[0] - .025, lat[0] + .025, .05, .05)
    rows = []
    for iso in COUNTRIES:
        geo = gpd.read_file(os.path.join('countries', f'{iso}_adm_shapefile.zip')).to_crs(4326).geometry
        inside = features.rasterize([(g, 1) for g in geo if g is not None], out_shape=km2.shape, transform=tr, fill=0,
                                    dtype='uint8').astype(bool)
        rows.append({'country': iso, **level_problems([lv[t] for t in RETURN_PERIODS], inside & (km2 >= LARGE_KM2))})
    print(f'4. Rivers of {LARGE_KM2} km2 or more')
    print(pd.DataFrame(rows).to_string(index=False))


if __name__ == '__main__':
    import sys
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--download', action='store_true')
    p.add_argument('--check', action='store_true')
    p.add_argument('--folder', default=FOLDER)
    p.add_argument('--compare-folder', default=os.path.join('validation', 'results', 'glofas_v4_v5'))
    p.add_argument('--max-mb', type=float, default=120)
    a = p.parse_args()
    if a.download:
        download(a.folder, a.max_mb)
    if a.check:
        check(a.folder, a.compare_folder)
