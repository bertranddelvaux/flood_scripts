import os
import sys

import numpy as np
import pytest
from rasterio.transform import from_origin

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from events.basins import BasinRaster  # noqa: E402
from events.grid import CountryGrid  # noqa: E402

RES = 0.01


def make_grid(iso='tst', width_deg=3.0, height_deg=2.0, west=30.0, north=-14.0, country_mask=None):
    shape = (int(round(height_deg / RES)), int(round(width_deg / RES)))
    mask = np.ones(shape, bool) if country_mask is None else country_mask
    return CountryGrid(iso=iso, transform=from_origin(west, north, RES, RES), shape=shape, country_mask=mask, res=RES)


def blob(grid, lon, lat, half_size_deg=0.02):
    """Square flooded patch centred on (lon, lat)."""
    m = np.zeros(grid.shape, bool)
    r0, c0 = grid.lonlat_to_rowcol(lon - half_size_deg, lat + half_size_deg)
    r1, c1 = grid.lonlat_to_rowcol(lon + half_size_deg, lat - half_size_deg)
    m[max(r0, 0):r1 + 1, max(c0, 0):c1 + 1] = True
    return m


def two_basins(grid, divide_lon):
    """Basin 0 (HYBAS 111, MAIN_BAS 1000) west of divide_lon, basin 1 (HYBAS 222, MAIN_BAS 2000) east."""
    idx = np.zeros(grid.shape, np.int32)
    _, c = grid.lonlat_to_rowcol(divide_lon, grid.transform.f)
    idx[:, c:] = 1
    return BasinRaster(idx=idx, hybas_id=np.array([111, 222]), main_bas=np.array([1000, 2000]))


@pytest.fixture
def grid():
    return make_grid()
