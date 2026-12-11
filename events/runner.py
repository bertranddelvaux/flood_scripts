"""
Glue between the JBA depth rasters and the EventTracker, used by
    - scripts/pipeline.py  (--event_definition A|B|C|D, one day at a time, state persisted on disk)
    - scripts/rebuild_events.py (replay of a date range)

Output tree:  data_events_v2/{scenario}/{iso}/
                  {iso}_events.json                     all events (summary, config, merge log)
                  {event_id}/masks/{YYYYMMDD}.npy       daily cells (flat indices on the country grid)
                  {event_id}/{event_id}_max_band.tif    max depth band over the event (working grid)
                  labels/{iso}_{YYYYMMDD}_labels.tif    event label per cell (propagation, for GeoServer time mosaic)
                  tc_swath/{iso}_{YYYYMMDD}_tc_swath.tif accumulated TC swath masks
"""
import datetime as dt
import glob
import os
import re
from functools import lru_cache

import numpy as np

from events.basins import load_basin_raster
from events.config import EventDefinitionConfig
from events.grid import CountryGrid
from events.tracker import EventTracker, to_date

OUT_ROOT = 'data_events_v2'
DAILY_CACHE = os.path.join(OUT_ROOT, '_daily')
# IBTrACS basin per country (West African countries are not exposed to tropical cyclones)
TC_BASIN = {'moz': 'SI', 'mwi': 'SI', 'mdg': 'SI'}


@lru_cache(maxsize=None)
def get_grid(iso: str, res: float) -> CountryGrid:
    return CountryGrid.from_country(iso, res)


@lru_cache(maxsize=None)
def get_basins(iso: str, res: float, level: int):
    return load_basin_raster(get_grid(iso, res), level)


@lru_cache(maxsize=None)
def _storms(iso: str, first_season: int, last_season: int, res: float) -> tuple:
    if iso not in TC_BASIN:
        return ()
    from events.tc import load_ibtracs
    return tuple(load_ibtracs(TC_BASIN[iso], seasons=(first_season, last_season), bbox=get_grid(iso, res).bounds))


def get_storms(iso: str, start: dt.date, end: dt.date, res: float) -> list:
    # SI seasons run July -> June and are labelled with the year in which they end
    return list(_storms(iso, start.year, end.year + 1, res))


def out_dir(iso: str, scenario: str, out_root: str = OUT_ROOT) -> str:
    return os.path.join(out_root, scenario, iso)


def make_tracker(iso: str, cfg: EventDefinitionConfig, start: dt.date, end: dt.date,
                 out_root: str = OUT_ROOT, resume: bool = True, **kw) -> EventTracker:
    grid = get_grid(iso, cfg.work_res_deg)
    basins = get_basins(iso, cfg.work_res_deg, cfg.hybas_level)   # always loaded: event names use MAIN_BAS
    storms = get_storms(iso, start, end, cfg.work_res_deg) if cfg.tc_enabled else []
    path = out_dir(iso, cfg.scenario, out_root)
    if resume and os.path.exists(os.path.join(path, f'{iso}_events.json')):
        return EventTracker.load(path, grid, cfg, basins=basins, storms=storms, **kw)
    return EventTracker(grid, cfg, basins=basins, storms=storms, out_dir=path, **kw)


def day_inputs(tracker: EventTracker, date: dt.date, tif: str = None):
    """(mask, band_max, rain_labels) for one day; tif=None means 'no flooded pixel'."""
    grid, cfg = tracker.grid, tracker.cfg
    if tif:
        mask, band = grid.depth_tif_to_mask(tif, cfg.trigger_band)
    else:
        mask, band = np.zeros(grid.shape, bool), None
    rain = None
    if cfg.scenario == 'D' and mask.any():
        from events.rain import rain_cells
        rain = rain_cells(grid, date, cfg)
    return mask, band, rain


def update_from_depth_tif(iso: str, date, tif: str, scenario: str = 'C', out_root: str = OUT_ROOT,
                          cfg: EventDefinitionConfig = None, verbose: bool = True) -> dict:
    """Live pipeline hook: load the tracker state, process one day, save."""
    date = to_date(date)
    cfg = cfg or EventDefinitionConfig(scenario=scenario)
    tr = make_tracker(iso, cfg, date, date, out_root, verbose=verbose)
    if tr.last_date is not None and date <= tr.last_date:
        print(f'\t\t\t[events v2] {iso} {date} already processed (last date {tr.last_date}), skipped')
        return {}
    mask, band, rain = day_inputs(tr, date, tif)
    res = tr.update(date, mask, band, rain)
    tr.save()
    print(f'\t\t\t[events v2 / scenario {cfg.scenario}] {iso} {date}: {int(mask.sum())} flooded cells, '
          f'events today: {res["events"] or "-"}, open: {[e.id for e in tr.open_events()]}')
    return res


# ------------------------------------------------------------------------------------- finding daily rasters
DATE_RE = re.compile(r'fe(\d{8})T\d{4}Z_rd(\d{8})')


def index_day0_tifs(folders: list[str], iso: str) -> dict:
    """
    {date: tif} of day-0 rasters (forecast date == run date) found recursively in folders.
    Priority: ensemble-agreed '*depth.tif' > 'ens00' member. Accepts any CRS.
    """
    found = {}
    for folder in folders:
        for f in glob.glob(os.path.join(folder, '**', f'*{iso}*.tif'), recursive=True):
            m = DATE_RE.search(os.path.basename(f))
            if not m or m.group(1) != m.group(2):
                continue
            name = os.path.basename(f)
            if 'Agreement' in name or 'max_depth' in name:
                continue
            rank = 0 if name.endswith('depth.tif') else 1 if 'ens00' in name else 2
            d = to_date(m.group(1))
            if d not in found or rank < found[d][0]:
                found[d] = (rank, f)
    return {d: f for d, (_, f) in sorted(found.items())}
