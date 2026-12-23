"""
Open every day-0 JBA raster saved in data_events_v2/ and record what it contains. Two sources:
    jba   _daily/{iso}/                       'ens00' raster from the JBA server
    ff    _ff_archive/{iso}/, _ff/{event}/    copy kept in the event folders of ff.arc.int (only if there is no jba one)

A dry day is delivered as a 3 x 3 pixel raster with only zeros. Per raster:
    null          True if no pixel is flooded
    pixels        flooded pixels (any depth, the trigger of the new event definition)
    pixels_20cm   flooded pixels from 0.2 m (band 5, the trigger of the current pipeline)
    area_km2      flooded area, with the pixel size at each latitude
    max_depth_m   lower limit of the deepest band (constants/range_classes.csv)
The rasters are read as delivered, not clipped to the country.

Writes validation/results/jba_day0_stats.csv. Local files only: run
scripts/save_case_data.py --window and scripts/ff_event_rasters_check.py --not-on-jba first.

Usage: python scripts/jba_day0_stats.py
"""
import csv
import glob
import math
import os
import re
import sys
from concurrent.futures import ProcessPoolExecutor

import numpy as np
import rasterio
from rasterio.windows import Window

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from events.runner import DAILY_CACHE, OUT_ROOT  # noqa: E402
from utils.depth import create_band_depth_mapping  # noqa: E402

OUT = os.path.join('validation', 'results', 'jba_day0_stats.csv')
DAY0_RE = re.compile(r'for_(\w{3})_ts_fe(\d{8})T0000Z_rd\2T0000Z_(?:ens00|_2d_depth)\.tif$')
TRIGGER_BAND = 5
KM_PER_DEG = 111.195   # sphere of 6371 km
ROWS = 1024


def raster_stats(path: str) -> dict:
    iso, day = DAY0_RE.search(path).groups()
    pixels = deep = top = 0
    area = 0.0
    with rasterio.open(path) as src:
        width, height, t = src.width, src.height, src.transform
        for r0 in range(0, height, ROWS):
            a = src.read(1, window=Window(0, r0, width, min(ROWS, height - r0)))
            per_row = np.count_nonzero(a, axis=1)
            if not per_row.any():
                continue
            pixels += int(per_row.sum())
            deep += int(np.count_nonzero(a >= TRIGGER_BAND))
            top = max(top, int(a.max()))
            lat = t.f + (r0 + np.arange(len(per_row)) + 0.5) * t.e
            area += float((per_row * np.cos(np.radians(lat))).sum()) * abs(t.a * t.e) * KM_PER_DEG ** 2
    return {'country': iso, 'date': f'{day[:4]}-{day[4:6]}-{day[6:]}',
            'source': 'jba' if path.endswith('ens00.tif') else 'ff', 'file': os.path.basename(path),
            'bytes': os.path.getsize(path), 'width': width, 'height': height, 'null': pixels == 0,
            'pixels': pixels, 'pixels_20cm': deep, 'area_km2': round(area, 3), 'max_band': top}


def main():
    depth = create_band_depth_mapping(os.path.join('constants', 'range_classes.csv'))
    by_day = {}
    for folder in (DAILY_CACHE, os.path.join(OUT_ROOT, '_ff_archive'), os.path.join(OUT_ROOT, '_ff')):
        for p in glob.glob(os.path.join(folder, '*', '*.tif')):
            if m := DAY0_RE.search(p):
                by_day.setdefault(m.groups(), p)   # first folder wins
    paths = [by_day[k] for k in sorted(by_day)]
    with ProcessPoolExecutor(4) as pool:
        rows = list(pool.map(raster_stats, paths, chunksize=8))
    for r in rows:
        r['max_depth_m'] = depth.get(r['max_band'], math.nan) if r['max_band'] else 0
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print(f'{len(rows)} rasters read, {sum(not r["null"] for r in rows)} with flooded pixels. Written {OUT}')


if __name__ == '__main__':
    main()
