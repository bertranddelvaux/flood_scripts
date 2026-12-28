"""
GloFAS v4 against v5 over the six countries, on days when EWDS has both (v5 since 9 Dec 2026, v4 as `version_4_0_legacy`).

  --download  upstream area of both versions, and the 24 h control forecast of a few dates
              (EWDS, needs ~/.cdsapirc). Sizes are read before downloading; it stops above --max-mb in total.
  --compare   per country: river cells whose upstream area changed, and v5/v4 discharge on large rivers.

Usage (cdsapi and xarray are not in the Poetry venv):
    uv run --no-project --with cdsapi --with xarray --with netcdf4 --with geopandas --with rasterio \\
        python scripts/glofas_v4_v5_compare.py --download --compare
"""
import argparse
import os

import numpy as np

FOLDER = os.path.join('validation', 'results', 'glofas_v4_v5')
REGIONS = {'west': [11.5, -9, 4, 2.5], 'southeast': [-9, 30, -27, 51]}  # N, W, S, E
COUNTRIES = {'civ': 'west', 'gha': 'west', 'tgo': 'west', 'moz': 'southeast', 'mwi': 'southeast', 'mdg': 'southeast'}
DATES = ['2026-12-10', '2026-12-15', '2026-12-20', '2026-12-24', '2026-12-25', '2026-12-26', '2026-12-27']
VERSIONS = {'v4': 'version_4_0_legacy', 'v5': 'version_5_0'}
STATIC = ['upstream_area']  # a change of the river network shows here; the drainage direction would take us above 200 MB


def requests_():
    """(file name, EWDS request) of everything the comparison needs."""
    out = []
    for region, area in REGIONS.items():
        for v, version in VERSIONS.items():
            out.append((f'dis_{v}_{region}.nc', {
                'system_version': [version], 'forcing': ['ecmwf_ifs'], 'product_type': ['control_forecast'],
                'timespan': ['time_mean'], 'variable': ['average_river_discharge_in_the_last_24_hours'],
                'year': [DATES[0][:4]], 'month': [DATES[0][5:7]], 'day': [d[8:] for d in DATES],
                'leadtime_hour': ['24'], 'area': area, 'data_format': 'netcdf', 'download_format': 'unarchived'}))
    for name in STATIC:
        for v in VERSIONS:
            out.append((f'{name}_{v}.nc', {'variable': [f'{name}_{v}_0'], 'data_format': 'netcdf',
                                           'download_format': 'unarchived'}))
    return out


def download(folder: str, max_mb: float):
    import cdsapi
    os.makedirs(folder, exist_ok=True)
    c = cdsapi.Client(quiet=True, progress=False)
    todo = [(n, r) for n, r in requests_() if not os.path.exists(os.path.join(folder, n))]
    results, total = [], 0.0
    for name, req in todo:  # one at a time: EWDS rejects requests sent in parallel
        r = c.retrieve('cems-glofas-forecast', req)
        total += r.content_length / 1e6
        print(f'{name}: {r.content_length / 1e6:.1f} MB', flush=True)
        if total > max_mb:
            raise SystemExit(f'Above the limit of {max_mb} MB in total, nothing downloaded')
        results.append((name, r))
    for name, r in results:
        r.download(os.path.join(folder, name))


def ratio_stats(v4: np.ndarray, v5: np.ndarray, mask: np.ndarray, floor: float = 1.0) -> dict:
    """v5/v4 discharge over the cells of `mask` where both versions carry at least `floor` m3/s."""
    ok = mask & np.isfinite(v4) & np.isfinite(v5) & (v4 >= floor) & (v5 >= floor)
    if not ok.any():
        return {'cells': 0, 'median': np.nan, 'p10': np.nan, 'p90': np.nan}
    r = v5[ok] / v4[ok]
    return {'cells': int(ok.sum()), 'median': float(np.median(r)), 'p10': float(np.percentile(r, 10)),
            'p90': float(np.percentile(r, 90))}


def factor_two_share(v4: np.ndarray, v5: np.ndarray, mask: np.ndarray, floor: float = 10.0) -> dict:
    """Share of the cells of `mask` where one version is at least twice the other. A cell counts when either version
    carries `floor` m3/s, so that a river that is nearly dry in only one version is not left out."""
    ok = mask & np.isfinite(v4) & np.isfinite(v5) & (np.maximum(v4, v5) >= floor)
    if not ok.any():
        return {'cells': 0, 'v5_higher': np.nan, 'v5_lower': np.nan}
    a, b = v4[ok], v5[ok]
    return {'cells': int(ok.sum()), 'v5_higher': float((b >= 2 * a).mean()), 'v5_lower': float((a >= 2 * b).mean())}


def changed_share(a: np.ndarray, b: np.ndarray, mask: np.ndarray, tol: float = 0.0) -> float:
    """Share of the cells of `mask` whose value differs by more than `tol` (relative)."""
    ok = mask & np.isfinite(a) & np.isfinite(b)
    return float((np.abs(b[ok] - a[ok]) > tol * np.abs(a[ok])).mean()) if ok.any() else np.nan


# river mouths: a box (W, S, E, N) around the lower river; its cell with the largest upstream area is used
RIVERS = {'Zambezi (moz)': (34.5, -18.9, 36.4, -17.0), 'Limpopo (moz)': (33.0, -25.3, 33.8, -24.3),
          'Save (moz)': (34.0, -21.4, 35.1, -20.8), 'Rovuma (moz)': (39.3, -11.1, 40.5, -10.4),
          'Shire (mwi)': (34.7, -16.9, 35.3, -15.5), 'Mangoky (mdg)': (43.4, -22.0, 44.5, -21.2),
          'Betsiboka (mdg)': (46.3, -17.0, 47.0, -16.0), 'Volta (gha)': (0.0, 5.7, 0.7, 6.4),
          'Bandama (civ)': (-5.1, 5.1, -4.7, 6.0), 'Comoe (civ)': (-3.8, 5.2, -3.4, 6.2),
          'Mono (tgo)': (1.4, 6.4, 1.8, 7.2)}
LARGE_KM2 = 5000
UPSTREAM_STEPS = 12  # rivers are read about 60 km above the mouth: the last cells before the sea are not reliable
# single cells quoted in the note (lat, lon)
POINTS = {'Shire at Chikwawa': (-16.025, 34.825), 'Save tributary': (-21.375, 33.425)}


def go_upstream(up: np.ndarray, r: int, c: int, steps: int) -> tuple:
    """Follow the main stem upstream from (r, c): at each step, the neighbour with the largest smaller upstream area."""
    for _ in range(steps):
        best = None
        for i in range(max(r - 1, 0), min(r + 2, up.shape[0])):
            for j in range(max(c - 1, 0), min(c + 2, up.shape[1])):
                if up[i, j] < up[r, c] and (best is None or up[i, j] > up[best]):
                    best = (i, j)
        if best is None:
            break
        r, c = best
    return r, c


def load(folder: str, region: str) -> dict:
    """Discharge of both versions (date, lat, lon) and upstream area (km2) of a region, checked to be on one grid."""
    import xarray as xr
    dis = {v: xr.open_dataset(os.path.join(folder, f'dis_{v}_{region}.nc')).avg_dis[0] for v in VERSIONS}
    a, b = dis['v4'], dis['v5']
    for c in ('latitude', 'longitude', 'valid_time'):
        assert np.array_equal(a[c].values, b[c].values), f'{region}: {c} differs between v4 and v5'
    assert (a.attrs['GRIB_configuration'], b.attrs['GRIB_configuration']) == ('v4.0', 'v5.0')
    lat, lon = a.latitude.values, a.longitude.values
    up = {v: xr.open_dataset(os.path.join(folder, f'upstream_area_{v}.nc')).Band1.sel(
        lat=xr.DataArray(lat, dims='y'), lon=xr.DataArray(lon, dims='x'), method='nearest', tolerance=1e-3).values / 1e6
        for v in VERSIONS}
    dates = [str(t)[:10] for t in a.forecast_reference_time.values]
    return {'v4': a.values, 'v5': b.values, 'up': up, 'lat': lat, 'lon': lon, 'dates': dates}


def compare(folder: str):
    import geopandas as gpd
    import pandas as pd
    from rasterio import features
    from rasterio.transform import from_origin
    from events.basins import hydrobasins_path
    data = {r: load(folder, r) for r in REGIONS}
    rows, daily, basins = [], [], []
    hb = gpd.read_file(hydrobasins_path(6))
    for iso, region in COUNTRIES.items():
        d = data[region]
        tr = from_origin(d['lon'][0] - .025, d['lat'][0] + .025, .05, .05)
        shape = d['up']['v4'].shape
        geo = gpd.read_file(os.path.join('countries', f'{iso}_adm_shapefile.zip')).to_crs(4326).geometry
        inside = features.rasterize([(g, 1) for g in geo if g is not None], out_shape=shape, transform=tr, fill=0,
                                    dtype='uint8').astype(bool)
        up4, up5 = d['up']['v4'], d['up']['v5']
        large = inside & (up4 >= LARGE_KM2)
        mean4, mean5 = d['v4'].mean(0), d['v5'].mean(0)
        rows.append({'country': iso, 'cells_large': int(large.sum()),
                     'network_changed': changed_share(up4, up5, inside & (np.fmax(up4, up5) >= 500), .01),
                     **{f'ratio_{k}': v for k, v in ratio_stats(mean4, mean5, large).items()},
                     **{f'x2_{k}': v for k, v in factor_two_share(mean4, mean5, large).items()}})
        for i, date in enumerate(d['dates']):
            daily.append({'country': iso, 'date': date, **ratio_stats(d['v4'][i], d['v5'][i], large),
                          **{f'x2_{k}': v for k, v in factor_two_share(d['v4'][i], d['v5'][i], large).items()}})
        # basins: the area draining to the outlet, HydroBASINS UP_AREA against the largest upstream area in the polygon
        own = hb.cx[d['lon'][0]:d['lon'][-1], d['lat'][-1]:d['lat'][0]].reset_index(drop=True)
        own = own[own.within(gpd.GeoSeries.from_wkt([f"POLYGON(({d['lon'][0]} {d['lat'][0]},{d['lon'][-1]} {d['lat'][0]},"
                  f"{d['lon'][-1]} {d['lat'][-1]},{d['lon'][0]} {d['lat'][-1]},{d['lon'][0]} {d['lat'][0]}))"], crs=4326)[0])]
        idx = features.rasterize([(g, i) for i, g in zip(own.index, own.geometry)], out_shape=shape, transform=tr,
                                 fill=-1, dtype='int32')
        for i in np.unique(idx[inside & (idx >= 0)]):
            m = idx == i
            if (inside & m).sum() * 2 < m.sum() or own.UP_AREA[i] < 2000 or own.COAST[i]:
                continue  # mostly outside the country, too small for a 5 km grid, or several coastal rivers
            basins.append({'country': iso, 'hybas_id': own.HYBAS_ID[i], 'up_area': own.UP_AREA[i],
                           'glofas_km2': float(np.nanmax(np.where(m, up5, np.nan)))})
    rivers = []
    for name, (w, s, e, n) in RIVERS.items():
        d = data[COUNTRIES[name[-4:-1]]]
        lon, lat = np.meshgrid(d['lon'], d['lat'])
        up = np.where((lon >= w) & (lon <= e) & (lat >= s) & (lat <= n), d['up']['v5'], np.nan)
        r, c = go_upstream(d['up']['v5'], *np.unravel_index(np.nanargmax(up), up.shape), UPSTREAM_STEPS)
        for i, date in enumerate(d['dates']):
            rivers.append({'river': name, 'lat': round(lat[r, c], 3), 'lon': round(lon[r, c], 3), 'km2': round(d['up']['v5'][r, c]),
                           'date': date, 'v4': float(d['v4'][i, r, c]), 'v5': float(d['v5'][i, r, c])})
    d, points = data['southeast'], []
    for name, (la, lo) in POINTS.items():
        r, c = np.abs(d['lat'] - la).argmin(), np.abs(d['lon'] - lo).argmin()
        points += [{'point': name, 'km2': round(d['up']['v5'][r, c]), 'date': t, 'v4': float(d['v4'][i, r, c]),
                    'v5': float(d['v5'][i, r, c])} for i, t in enumerate(d['dates'])]
    out = {'points': pd.DataFrame(points), 'countries': pd.DataFrame(rows), 'daily': pd.DataFrame(daily), 'basins': pd.DataFrame(basins),
           'rivers': pd.DataFrame(rivers)}
    b = out['basins']
    b['ratio'] = b.glofas_km2 / b.up_area
    for k, df in out.items():
        df.to_csv(os.path.join(folder, f'compare_{k}.csv'), index=False)
    print(out['countries'].round(3).to_string(index=False))
    print(out['daily'].round(2).to_string(index=False))
    print(out['rivers'].pivot_table(index=['river', 'lat', 'lon', 'km2'], columns='date', values=['v4', 'v5']).round().to_string())
    print(b.groupby('country').ratio.agg(basins='size', within_10pct=lambda r: ((r - 1).abs() <= .1).mean(),
                                         median='median').round(2).to_string())
    return out


if __name__ == '__main__':
    import sys
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--download', action='store_true')
    p.add_argument('--compare', action='store_true')
    p.add_argument('--folder', default=FOLDER)
    p.add_argument('--max-mb', type=float, default=200)
    a = p.parse_args()
    if a.download:
        download(a.folder, a.max_mb)
    if a.compare:
        compare(a.folder)
