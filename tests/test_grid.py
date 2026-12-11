import numpy as np
import rasterio
from rasterio.transform import from_origin
from rasterio.warp import calculate_default_transform, reproject, Resampling
from shapely.geometry import box

from events.grid import CountryGrid

JBA_RES = 0.00027777777999999997


def write_jba_like(path, west, north, n, band_value, crs='EPSG:4326'):
    """n x n JBA-like tile (~30 m) filled with band_value, optionally reprojected to EPSG:3857."""
    arr = np.full((n, n), band_value, np.uint8)
    transform = from_origin(west, north, JBA_RES, JBA_RES)
    if crs == 'EPSG:4326':
        with rasterio.open(path, 'w', driver='GTiff', height=n, width=n, count=1, dtype='uint8',
                           crs=crs, transform=transform) as dst:
            dst.write(arr, 1)
        return path
    left, top = west, north
    right, bottom = west + n * JBA_RES, north - n * JBA_RES
    t, w, h = calculate_default_transform('EPSG:4326', crs, n, n, left, bottom, right, top)
    out = np.zeros((h, w), np.uint8)
    reproject(arr, out, src_transform=transform, src_crs='EPSG:4326', dst_transform=t, dst_crs=crs,
              resampling=Resampling.nearest)
    with rasterio.open(path, 'w', driver='GTiff', height=h, width=w, count=1, dtype='uint8', crs=crs,
                       transform=t) as dst:
        dst.write(out, 1)
    return path


def test_from_geometry_and_clip(tmp_path):
    grid = CountryGrid.from_geometry('tst', box(30.0, -16.0, 31.0, -15.0), res=0.01)
    assert grid.shape == (100, 100) and grid.country_mask.all()
    # tile straddling the eastern border: only the part inside the country is kept
    tif = write_jba_like(str(tmp_path / 'a.tif'), west=30.9, north=-15.4, n=720, band_value=3)  # 0.2 deg wide
    mask, band = grid.depth_tif_to_mask(tif, trigger_band=1)
    assert mask.any() and band.max() == 3
    _, cols = np.nonzero(mask)
    assert cols.max() == 99      # clipped at the border


def test_trigger_band_threshold(tmp_path):
    grid = CountryGrid.from_geometry('tst', box(30.0, -16.0, 31.0, -15.0), res=0.01)
    tif = write_jba_like(str(tmp_path / 'b.tif'), west=30.5, north=-15.5, n=40, band_value=2)
    assert grid.depth_tif_to_mask(tif, trigger_band=1)[0].any()
    assert not grid.depth_tif_to_mask(tif, trigger_band=5)[0].any()


def test_epsg3857_input(tmp_path):
    grid = CountryGrid.from_geometry('tst', box(30.0, -16.0, 31.0, -15.0), res=0.01)
    tif = write_jba_like(str(tmp_path / 'c.tif'), west=30.5, north=-15.5, n=72, band_value=9, crs='EPSG:3857')
    mask, band = grid.depth_tif_to_mask(tif)
    rows, cols = np.nonzero(mask)
    assert band.max() == 9
    assert abs(cols.min() - 50) <= 1 and abs(rows.min() - 50) <= 1


def test_empty_tile(tmp_path):
    grid = CountryGrid.from_geometry('tst', box(30.0, -16.0, 31.0, -15.0), res=0.01)
    tif = write_jba_like(str(tmp_path / 'd.tif'), west=30.5, north=-15.5, n=3, band_value=0)
    assert not grid.depth_tif_to_mask(tif)[0].any()
