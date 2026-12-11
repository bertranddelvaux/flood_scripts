"""
HydroBASINS (Lehner & Grill 2013, https://www.hydrosheds.org/products/hydrobasins), Africa, standard
version (no lakes), level configurable (1..12).

Each grid cell gets the index of the basin polygon it falls in. Event names use MAIN_BAS (the ID of the
most downstream sub-basin of the whole river system); event JSONs also list the HYBAS_IDs at the
configured level.
"""
import os
import zipfile
from dataclasses import dataclass

import numpy as np
import requests
from rasterio import features

HYDROBASINS_URL = 'https://data.hydrosheds.org/file/HydroBASINS/standard/hybas_af_lev{level:02d}_v1c.zip'
CACHE_FOLDER = os.path.join('data_events_v2', '_cache', 'hydrobasins')


@dataclass
class BasinRaster:
    idx: np.ndarray        # int32 grid, -1 = no basin
    hybas_id: np.ndarray   # int64, per basin index
    main_bas: np.ndarray   # int64, per basin index
    level: int = 0

    def hybas_counts(self, mask: np.ndarray) -> dict:
        v, c = np.unique(self.idx[mask & (self.idx >= 0)], return_counts=True)
        return {int(self.hybas_id[i]): int(n) for i, n in zip(v, c)}

    def main_bas_counts(self, mask: np.ndarray) -> dict:
        out = {}
        v, c = np.unique(self.idx[mask & (self.idx >= 0)], return_counts=True)
        for i, n in zip(v, c):
            key = int(self.main_bas[i])
            out[key] = out.get(key, 0) + int(n)
        return out

    def dominant_main_bas(self, mask: np.ndarray):
        counts = self.main_bas_counts(mask)
        return max(counts, key=counts.get) if counts else None


def hydrobasins_path(level: int, cache_folder: str = CACHE_FOLDER, download: bool = True) -> str:
    """Return the path of the HydroBASINS Africa shapefile (zip) of `level`, downloading it if needed."""
    os.makedirs(cache_folder, exist_ok=True)
    path = os.path.join(cache_folder, f'hybas_af_lev{level:02d}_v1c.zip')
    if not os.path.exists(path):
        if not download:
            raise FileNotFoundError(path)
        url = HYDROBASINS_URL.format(level=level)
        print(f'\tDownloading {url} ...')
        with requests.get(url, stream=True, timeout=300) as r:
            r.raise_for_status()
            with open(path + '.part', 'wb') as f:
                for chunk in r.iter_content(1 << 20):
                    f.write(chunk)
        os.replace(path + '.part', path)
        with zipfile.ZipFile(path) as z:  # sanity check
            assert any(n.endswith('.shp') for n in z.namelist()), f'No shapefile in {path}'
    return path


def basin_raster_from_gdf(grid, gdf, level: int = 0) -> BasinRaster:
    gdf = gdf.to_crs(grid.crs).cx[grid.bounds[0]:grid.bounds[2], grid.bounds[1]:grid.bounds[3]].reset_index(drop=True)
    idx = features.rasterize([(g, i) for i, g in enumerate(gdf.geometry)], out_shape=grid.shape,
                             transform=grid.transform, fill=-1, dtype='int32')
    return BasinRaster(idx=idx, hybas_id=gdf['HYBAS_ID'].to_numpy(np.int64),
                       main_bas=gdf['MAIN_BAS'].to_numpy(np.int64), level=level)


def load_basin_raster(grid, level: int, cache_folder: str = CACHE_FOLDER) -> BasinRaster:
    """Basin raster for a CountryGrid, cached as .npz per (country, level, resolution)."""
    cache = os.path.join(cache_folder, f'{grid.iso}_lev{level:02d}_{grid.res:g}.npz')
    if os.path.exists(cache):
        z = np.load(cache)
        if z['idx'].shape == tuple(grid.shape):
            return BasinRaster(idx=z['idx'], hybas_id=z['hybas_id'], main_bas=z['main_bas'], level=level)
    import geopandas as gpd
    # no bbox filter at read time: the .sbn spatial index shipped with HydroBASINS is not readable by GDAL
    # (FeatureError 'Invalid node descriptor size'); basin_raster_from_gdf crops with .cx instead
    gdf = gpd.read_file(hydrobasins_path(level, cache_folder), columns=['HYBAS_ID', 'MAIN_BAS'])
    br = basin_raster_from_gdf(grid, gdf, level)
    np.savez_compressed(cache, idx=br.idx, hybas_id=br.hybas_id, main_bas=br.main_bas)
    return br
