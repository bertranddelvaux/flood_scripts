"""
Days, footprint, population and loss of each event.

JBA gives population and loss per district and day, not per pixel. A district flooded by several events on the same
day is shared between them in proportion to their flooded cells in that district on that day. Totals are unchanged.
"""
import datetime as dt
import json
import os

import numpy as np
import pandas as pd

KM_PER_DEG = 111.32
VALUES = ('pop_1', 'pop_5', 'eco_1')


def load_event_days(path: str, iso: str) -> tuple[dict, dict]:
    """
    Read a tracker output folder.
    :return: ({event id: {date: flat cell indices}}, {event id: summary}) for the final events. The masks of events
             merged into another one are given to the event they ended up in.
    """
    with open(os.path.join(path, f'{iso}_events.json')) as f:
        state = json.load(f)

    def final(eid):
        while eid in state['alias']:
            eid = state['alias'][eid]
        return eid

    days = {}
    for eid in state['events']:
        folder = os.path.join(path, eid, 'masks')
        target = days.setdefault(final(eid), {})
        for name in sorted(os.listdir(folder)) if os.path.isdir(folder) else []:
            d = dt.datetime.strptime(name[:8], '%Y%m%d').date()
            idx = np.load(os.path.join(folder, name))
            target[d] = np.union1d(target[d], idx) if d in target else idx
    days = {e: v for e, v in days.items() if v}
    return days, {e: state['events'][e] for e in days}


def district_codes(iso: str, countries_folder: str = 'countries') -> np.ndarray:
    """ADM2_CODE of each district index of CountryGrid.admin['ADM2'] (same row order as the shapefile)."""
    import geopandas as gpd
    return gpd.read_file(os.path.join(countries_folder, f'{iso}_adm_shapefile.zip'))['ADM2_CODE'].to_numpy(float)


def cell_area_km2(grid) -> np.ndarray:
    rows = np.arange(grid.shape[0])
    _, lat = grid.cell_centers(rows, np.zeros_like(rows))
    side = grid.res * KM_PER_DEG
    return np.repeat(side * side * np.cos(np.radians(lat)), grid.shape[1])


def share_impacts(event_days: dict, district_idx: np.ndarray, codes: np.ndarray, impacts: pd.DataFrame) -> tuple:
    """
    :param district_idx: district index per grid cell (-1 = none)
    :param impacts: columns date (YYYY-MM-DD), adm2_code and VALUES
    :return: (shares, unallocated): one row per event, day and district with its part of the impact and `shared` (True if
             several events flood the district that day); and the impact rows of districts without any flooded cell
    """
    flat, rows = district_idx.ravel(), []
    for eid, days in event_days.items():
        for d, idx in days.items():
            k = flat[idx]
            v, c = np.unique(k[k >= 0], return_counts=True)
            rows += [(eid, f'{d:%Y-%m-%d}', float(codes[i]), int(n)) for i, n in zip(v, c)]
    cells = pd.DataFrame(rows, columns=['event', 'date', 'adm2_code', 'cells'])
    keys = ['date', 'adm2_code']
    group = cells.groupby(keys)['cells']
    cells['part'] = cells['cells'] / group.transform('sum')
    cells['shared'] = group.transform('count') > 1
    merged = cells.merge(impacts[keys + list(VALUES)], on=keys, how='left')
    for v in VALUES:
        merged[v] = merged[v] * merged['part']
    has = impacts[(impacts[list(VALUES)].fillna(0) > 0).any(axis=1)]
    left = has.merge(cells[keys].drop_duplicates(), on=keys, how='left', indicator=True)
    return merged, left[left['_merge'] == 'left_only'].drop(columns='_merge')


def event_table(event_days: dict, summaries: dict, shares: pd.DataFrame, area: np.ndarray) -> pd.DataFrame:
    """
    One row per event: dates, flooded days, footprint (km2 of 0.01 deg cells with any flooding), population and loss on
    the peak day (as the legacy pipeline), and the share of the impact that had to be split between events.
    """
    out = []
    for eid, days in event_days.items():
        s = shares[shares['event'] == eid]
        daily = s.groupby('date')[list(VALUES)].sum(min_count=1)
        peak = {v: (float(daily[v].max()) if daily[v].notna().any() else np.nan) for v in VALUES}
        tot = {v: s[v].sum() for v in ('pop_1', 'eco_1')}
        split = {v: s.loc[s['shared'], v].sum() for v in ('pop_1', 'eco_1')}
        blind = s.loc[s['pop_1'].isna(), 'cells'].sum() / max(s['cells'].sum(), 1)
        out.append({
            'event': eid, 'kind': summaries[eid]['kind'], 'start': min(days), 'last_day': max(days),
            'flooded_days': len(days), 'footprint_km2': float(area[np.unique(np.concatenate(list(days.values())))].sum()),
            'cell_days': sum(i.size for i in days.values()),
            'population': peak['pop_1'], 'population_20cm': peak['pop_5'], 'loss': peak['eco_1'],
            'split_pop': split['pop_1'] / tot['pop_1'] if tot['pop_1'] else 0.0,
            'split_loss': split['eco_1'] / tot['eco_1'] if tot['eco_1'] else 0.0,
            'no_population_data': float(blind)})
    cols = ['loss', 'population', 'cell_days']
    return pd.DataFrame(out).sort_values(cols, ascending=False).reset_index(drop=True) if out else pd.DataFrame()
