"""
Working grid of a country (EPSG:4326, regular lat/lon cells of `work_res_deg`).

JBA depth rasters are ~30 m and cropped to the flooded bbox; they are aggregated on this grid with
"max" resampling, i.e. a cell is flooded if any 30 m pixel inside it is flooded. The country polygon
clips the mask: this is the mandatory first split (one event stream per country).
"""
import os
from dataclasses import dataclass, field

import numpy as np
import rasterio
from rasterio import features
from rasterio.enums import Resampling
from rasterio.transform import from_origin
from rasterio.warp import reproject

COUNTRIES_FOLDER = 'countries'


@dataclass
class CountryGrid:
    iso: str
    transform: rasterio.Affine
    shape: tuple
    country_mask: np.ndarray                  # bool, True inside the country
    res: float
    crs: str = 'EPSG:4326'
    admin: dict = field(default_factory=dict)  # {'ADM1': (index raster int32, names list), 'ADM2': ...}

    # ------------------------------------------------------------------ construction
    @classmethod
    def from_geometry(cls, iso: str, geometry, res: float, admin_gdf=None) -> 'CountryGrid':
        minx, miny, maxx, maxy = geometry.bounds
        minx, miny = np.floor(minx / res) * res, np.floor(miny / res) * res
        maxx, maxy = np.ceil(maxx / res) * res, np.ceil(maxy / res) * res
        width, height = int(round((maxx - minx) / res)), int(round((maxy - miny) / res))
        transform = from_origin(minx, maxy, res, res)
        mask = features.rasterize([(geometry, 1)], out_shape=(height, width), transform=transform,
                                  fill=0, all_touched=True, dtype='uint8').astype(bool)
        grid = cls(iso=iso, transform=transform, shape=(height, width), country_mask=mask, res=res)
        if admin_gdf is not None:
            for level in ('ADM1', 'ADM2'):
                col = f'{level}_NAME'
                if col in admin_gdf.columns:
                    grid.admin[level] = grid._rasterize_index(admin_gdf.geometry, admin_gdf[col].tolist())
        return grid

    @classmethod
    def from_country(cls, iso: str, res: float, countries_folder: str = COUNTRIES_FOLDER) -> 'CountryGrid':
        import geopandas as gpd
        gdf = gpd.read_file(os.path.join(countries_folder, f'{iso}_adm_shapefile.zip')).to_crs('EPSG:4326')
        geometry = gdf.geometry.union_all() if hasattr(gdf.geometry, 'union_all') else gdf.geometry.unary_union
        return cls.from_geometry(iso, geometry, res, admin_gdf=gdf)

    def _rasterize_index(self, geometries, names) -> tuple:
        idx = features.rasterize([(g, i) for i, g in enumerate(geometries) if g is not None],
                                 out_shape=self.shape, transform=self.transform, fill=-1, dtype='int32')
        return idx, list(names)

    # ------------------------------------------------------------------ helpers
    @property
    def bounds(self) -> tuple:
        h, w = self.shape
        minx, maxy = self.transform.c, self.transform.f
        return minx, maxy - h * self.res, minx + w * self.res, maxy

    def cell_centers(self, rows: np.ndarray, cols: np.ndarray) -> tuple:
        """(lon, lat) of cell centres."""
        lon = self.transform.c + (cols + 0.5) * self.res
        lat = self.transform.f - (rows + 0.5) * self.res
        return lon, lat

    def lonlat_to_rowcol(self, lon, lat) -> tuple:
        col = np.floor((np.asarray(lon) - self.transform.c) / self.res).astype(int)
        row = np.floor((self.transform.f - np.asarray(lat)) / self.res).astype(int)
        return row, col

    def admin_names(self, mask: np.ndarray, level: str) -> dict:
        """{admin name: n cells} for the flooded cells of `mask`."""
        if level not in self.admin:
            return {}
        idx, names = self.admin[level]
        values, counts = np.unique(idx[mask & (idx >= 0)], return_counts=True)
        return {names[v]: int(c) for v, c in zip(values, counts)}

    # ------------------------------------------------------------------ IO
    def depth_tif_to_mask(self, tif_file: str, trigger_band: int = 1) -> tuple[np.ndarray, np.ndarray]:
        """
        Aggregate a JBA depth GeoTIFF (any CRS, any extent) onto the grid.
        :return: (flooded mask bool, max depth band uint8) on the grid, clipped to the country
        """
        band_max = np.zeros(self.shape, dtype='uint8')
        with rasterio.open(tif_file) as src:
            arr = src.read(1)
            if arr.size and arr.max() > 0:
                reproject(source=arr, destination=band_max,
                          src_transform=src.transform, src_crs=src.crs,
                          dst_transform=self.transform, dst_crs=self.crs,
                          src_nodata=src.nodata if src.nodata is not None else None, dst_nodata=0,
                          resampling=Resampling.max)
        band_max[~self.country_mask] = 0
        return band_max >= trigger_band, band_max

    def write_geotiff(self, array: np.ndarray, path: str, nodata=0) -> str:
        os.makedirs(os.path.dirname(path) or '.', exist_ok=True)
        meta = dict(driver='GTiff', height=self.shape[0], width=self.shape[1], count=1, dtype=array.dtype.name,
                    crs=self.crs, transform=self.transform, nodata=nodata, compress='lzw', tiled=True)
        with rasterio.open(path, 'w', **meta) as dst:
            dst.write(array, 1)
        return path
