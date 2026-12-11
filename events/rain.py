"""
Phase 2: rain connectivity ("lit by the same rain").

A rain cell is an 8-connected region where the precipitation accumulated over the last
`rain_window_days` days is >= `rain_threshold_mm`. Under scenario D two flood clusters are merged when the
same rain cell covers both.

Data sources:
    - historic / validation: CHIRPS v3.0 daily final (global, 0.05 deg, ~3 weeks latency) -> implemented below
    - live: GPM IMERG Early run (~4 h latency, 0.1 deg, NASA Earthdata login)        -> TODO
"""
import datetime as dt
import os

import numpy as np
import rasterio
from rasterio.enums import Resampling
from rasterio.warp import reproject
from rasterio.windows import from_bounds

from events.spatial import components

CHIRPS_URL = 'https://data.chc.ucsb.edu/products/CHIRPS/v3.0/daily/final/rnl/{y}/chirps-v3.0.rnl.{y}.{m:02d}.{d:02d}.tif'
CACHE_FOLDER = os.path.join('data_events_v2', '_cache', 'chirps')


def rain_cells_from_array(accum_mm: np.ndarray, threshold_mm: float) -> np.ndarray:
    """Label contiguous rain cells (0 = below threshold)."""
    return components(np.nan_to_num(accum_mm, nan=0.0) >= threshold_mm)


def chirps_day(grid, date: dt.date, cache_folder: str = CACHE_FOLDER) -> np.ndarray:
    """
    CHIRPS v3 daily precipitation (mm) for one day, resampled on the grid (bilinear).
    Only the country window is read over HTTP (GDAL /vsicurl/), then cached as .npy.
    """
    os.makedirs(cache_folder, exist_ok=True)
    cache = os.path.join(cache_folder, f'{grid.iso}_{grid.res:g}_{date:%Y%m%d}.npy')
    if os.path.exists(cache):
        return np.load(cache)
    url = CHIRPS_URL.format(y=date.year, m=date.month, d=date.day)
    minx, miny, maxx, maxy = grid.bounds
    dst = np.zeros(grid.shape, dtype='float32')
    with rasterio.Env(GDAL_DISABLE_READDIR_ON_OPEN='EMPTY_DIR'):
        with rasterio.open(f'/vsicurl/{url}') as src:
            win = from_bounds(minx - 0.5, miny - 0.5, maxx + 0.5, maxy + 0.5, src.transform).round_offsets().round_lengths()
            arr = src.read(1, window=win, boundless=True, fill_value=0).astype('float32')
            arr[arr < 0] = 0   # nodata = -9999
            reproject(arr, dst, src_transform=src.window_transform(win), src_crs=src.crs,
                      dst_transform=grid.transform, dst_crs=grid.crs, resampling=Resampling.bilinear)
    np.save(cache, dst)
    return dst


def rain_accumulation(grid, date: dt.date, window_days: int, cache_folder: str = CACHE_FOLDER) -> np.ndarray:
    """CHIRPS precipitation summed over [date - window_days + 1, date] on the grid."""
    return sum(chirps_day(grid, date - dt.timedelta(days=k), cache_folder) for k in range(window_days))


def rain_cells(grid, date: dt.date, cfg, cache_folder: str = CACHE_FOLDER) -> np.ndarray:
    """Rain-cell labels on the grid. Rain cells are NOT clipped to the country (a rain cell may link two flood
    clusters of the same country through a neighbouring country); flood clusters remain per country."""
    return rain_cells_from_array(rain_accumulation(grid, date, cfg.rain_window_days, cache_folder),
                                 cfg.rain_threshold_mm)
