"""
Tropical cyclones from IBTrACS v04 (https://www.ncei.noaa.gov/products/international-best-track-archive).

Rule (evaluated before the rainfall case):
    a storm is relevant for a country on day t if its track passed within `tc_distance_deg` of a flooded
    cell during [t - tc_lookback_days, t]. Its swath (track buffered by R34 wind radius, or by
    `tc_fallback_radius_km` when R34 is missing) is accumulated over time and every flooded cell inside the
    accumulated swath belongs to the TC event, whatever the basin.
"""
import datetime as dt
import os
import warnings
from dataclasses import dataclass

import numpy as np
from scipy.spatial import cKDTree

IBTRACS_URL = ('https://www.ncei.noaa.gov/data/international-best-track-archive-for-climate-stewardship-ibtracs/'
               'v04r01/access/csv/ibtracs.{basin}.list.v04r01.csv')
CACHE_FOLDER = os.path.join('data_events_v2', '_cache', 'ibtracs')
NMI_TO_KM = 1.852
KM_PER_DEG = 111.32


@dataclass
class Storm:
    sid: str
    name: str
    times: np.ndarray      # datetime64[s]
    lat: np.ndarray
    lon: np.ndarray
    r34_km: np.ndarray     # nan when unknown

    def window(self, date: dt.date, lookback_days: int) -> np.ndarray:
        """Boolean index of track points in [date - lookback_days, date] (whole days)."""
        start = np.datetime64(date - dt.timedelta(days=lookback_days))
        end = np.datetime64(date + dt.timedelta(days=1))
        return (self.times >= start) & (self.times < end)


def densify(lat: np.ndarray, lon: np.ndarray, step_deg: float = 0.05) -> tuple:
    """Linear interpolation between successive track points so that the track behaves as a line."""
    if len(lat) < 2:
        return lat, lon
    out_lat, out_lon = [lat[:1]], [lon[:1]]
    for i in range(1, len(lat)):
        n = max(int(np.ceil(np.hypot(lat[i] - lat[i - 1], lon[i] - lon[i - 1]) / step_deg)), 1)
        f = np.arange(1, n + 1) / n
        out_lat.append(lat[i - 1] + f * (lat[i] - lat[i - 1]))
        out_lon.append(lon[i - 1] + f * (lon[i] - lon[i - 1]))
    return np.concatenate(out_lat), np.concatenate(out_lon)


def track_near_mask(grid, mask: np.ndarray, lat: np.ndarray, lon: np.ndarray, dist_deg: float) -> bool:
    """True if the (densified) track passes within dist_deg of any flooded cell."""
    if not mask.any() or len(lat) == 0:
        return False
    rows, cols = np.nonzero(mask)
    x, y = grid.cell_centers(rows, cols)
    tlat, tlon = densify(lat, lon)
    d, _ = cKDTree(np.column_stack([x, y])).query(np.column_stack([tlon, tlat]), k=1)
    return bool(np.min(d) <= dist_deg + grid.res / 2)


def swath_mask(grid, lat: np.ndarray, lon: np.ndarray, radius_km: np.ndarray) -> np.ndarray:
    """Union of ellipses (circles in km) around each (densified) track point."""
    out = np.zeros(grid.shape, dtype=bool)
    ok = np.isfinite(lat) & np.isfinite(lon) & np.isfinite(radius_km) & (radius_km > 0)
    lat, lon, radius_km = lat[ok], lon[ok], radius_km[ok]
    if len(lat) == 0:
        return out
    # densify, carrying radii along
    if len(lat) > 1:
        seg_lat, seg_lon, seg_r = [lat[:1]], [lon[:1]], [radius_km[:1]]
        for i in range(1, len(lat)):
            n = max(int(np.ceil(np.hypot(lat[i] - lat[i - 1], lon[i] - lon[i - 1]) / 0.1)), 1)
            f = np.arange(1, n + 1) / n
            seg_lat.append(lat[i - 1] + f * (lat[i] - lat[i - 1]))
            seg_lon.append(lon[i - 1] + f * (lon[i] - lon[i - 1]))
            seg_r.append(radius_km[i - 1] + f * (radius_km[i] - radius_km[i - 1]))
        lat, lon, radius_km = map(np.concatenate, (seg_lat, seg_lon, seg_r))
    h, w = grid.shape
    for la, lo, r in zip(lat, lon, radius_km):
        dlat = r / KM_PER_DEG
        dlon = r / (KM_PER_DEG * max(np.cos(np.radians(la)), 1e-3))
        r0, c0 = grid.lonlat_to_rowcol(lo - dlon, la + dlat)
        r1, c1 = grid.lonlat_to_rowcol(lo + dlon, la - dlat)
        r0, c0, r1, c1 = max(int(r0), 0), max(int(c0), 0), min(int(r1) + 1, h), min(int(c1) + 1, w)
        if r0 >= r1 or c0 >= c1:
            continue
        rr, cc = np.mgrid[r0:r1, c0:c1]
        x, y = grid.cell_centers(rr, cc)
        out[r0:r1, c0:c1] |= ((x - lo) / dlon) ** 2 + ((y - la) / dlat) ** 2 <= 1.0
    return out & grid.country_mask


def storm_radii(storm: Storm, idx: np.ndarray, fallback_km: float) -> np.ndarray:
    r = storm.r34_km[idx].astype(float)
    return np.where(np.isfinite(r) & (r > 0), r, fallback_km)


# ---------------------------------------------------------------------------------------------- IBTrACS IO
def load_ibtracs(basin: str = 'SI', seasons: tuple = None, cache_folder: str = CACHE_FOLDER,
                 bbox: tuple = None) -> list[Storm]:
    """
    Load IBTrACS storms of a basin (SI covers Madagascar, Mozambique, Malawi). Downloads and caches the CSV.
    :param seasons: (first, last) season to keep
    :param bbox: (minx, miny, maxx, maxy) keep storms with at least one point within bbox (+5 deg)
    """
    import pandas as pd
    import requests
    os.makedirs(cache_folder, exist_ok=True)
    path = os.path.join(cache_folder, f'ibtracs.{basin}.list.v04r01.csv')
    if not os.path.exists(path):
        url = IBTRACS_URL.format(basin=basin)
        print(f'\tDownloading {url} ...')
        with requests.get(url, stream=True, timeout=600) as r:
            r.raise_for_status()
            with open(path + '.part', 'wb') as f:
                for chunk in r.iter_content(1 << 20):
                    f.write(chunk)
        os.replace(path + '.part', path)
    r34_cols = [f'{a}_R34_{q}' for a in ('REU', 'USA') for q in ('NE', 'SE', 'SW', 'NW')]
    df = pd.read_csv(path, skiprows=[1], low_memory=False,
                     usecols=lambda c: c in ['SID', 'SEASON', 'NAME', 'ISO_TIME', 'LAT', 'LON'] + r34_cols)
    df['SEASON'] = pd.to_numeric(df['SEASON'], errors='coerce')
    if seasons:
        df = df[(df.SEASON >= seasons[0]) & (df.SEASON <= seasons[1])]
    for c in ['LAT', 'LON'] + [c for c in r34_cols if c in df]:
        df[c] = pd.to_numeric(df[c], errors='coerce')
    return storms_from_dataframe(df, bbox=bbox)


def storms_from_dataframe(df, bbox: tuple = None) -> list[Storm]:
    import pandas as pd
    storms = []
    for sid, g in df.groupby('SID', sort=False):
        g = g.sort_values('ISO_TIME')
        if bbox is not None:
            minx, miny, maxx, maxy = bbox
            near = g.LON.between(minx - 5, maxx + 5) & g.LAT.between(miny - 5, maxy + 5)
            if not near.any():
                continue
        r34 = np.full(len(g), np.nan)
        for agency in ('REU', 'USA'):   # RSMC La Reunion first (official for SI), then JTWC
            cols = [f'{agency}_R34_{q}' for q in ('NE', 'SE', 'SW', 'NW') if f'{agency}_R34_{q}' in g]
            if cols:
                with warnings.catch_warnings():
                    warnings.simplefilter('ignore', RuntimeWarning)   # all-NaN rows
                    vals = np.nanmean(g[cols].to_numpy(float), axis=1)
                r34 = np.where(np.isfinite(r34), r34, vals * NMI_TO_KM)
        name = str(g['NAME'].iloc[0]).strip().upper().replace(' ', '-')
        if name in ('UNNAMED', 'NOT_NAMED', 'NAN', ''):
            name = f'UNNAMED-{sid}'
        storms.append(Storm(sid=str(sid), name=name,
                            times=pd.to_datetime(g['ISO_TIME']).to_numpy('datetime64[s]'),
                            lat=g['LAT'].to_numpy(float), lon=g['LON'].to_numpy(float), r34_km=r34))
    return storms
