"""
A/B/C comparison on the field events (validation/field_events.yaml, report_set main and example).

Each case is replayed with the three settings of each scenario: A and C at HydroBASINS levels 4, 5 and 6, B at 0.1,
0.25 and 0.5 deg. A control ('one event per country') shows how much a score rewards merging.

Output (validation/results/abc_dec2026/):
    runs.csv        one row per case and run: event counts, purity / completeness, impact shares
    events.csv      one row per case, run and event: days, footprint, population, loss, category
    leftover.csv    impacts in districts without any flooded cell (not given to an event)
Daily masks stay in data_events_v2/compare/{case}/{run}/ for the maps.

Usage: python scripts/compare_scenarios.py [--cases id ...]
       (rasters and impacts first: scripts/save_case_data.py, scripts/ff_event_rasters_check.py --download)
"""
import argparse
import datetime as dt
import json
import os
import shutil
import sys

import numpy as np
import pandas as pd
import yaml

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from events import evaluation as ev  # noqa: E402
from events.basins import hydrobasins_path  # noqa: E402
from events.config import EventDefinitionConfig  # noqa: E402
from events.impacts import cell_area_km2, district_codes, event_table, load_event_days, share_impacts  # noqa: E402
from events.runner import DAILY_CACHE, OUT_ROOT, get_basins, get_grid, index_day0_tifs, make_tracker, out_dir  # noqa: E402
from events.tracker import to_date  # noqa: E402
from scripts.rebuild_events import daterange  # noqa: E402
from scripts.validate_events import CASES_FILE, score_case  # noqa: E402

RESULTS = os.path.join('validation', 'results', 'abc_dec2026')
RUNS_ROOT = os.path.join(OUT_ROOT, 'compare')
FF_FOLDER = os.path.join(OUT_ROOT, '_ff')
RUNS = {f'{s}_L{lev}': dict(scenario=s, hybas_level=lev) for s in 'AC' for lev in (4, 5, 6)}
RUNS.update({f'B_{sep:g}': dict(scenario='B', separation_deg=sep) for sep in (0.1, 0.25, 0.5)})
CONTROL = 'one_per_country'
# provisional flash flood rule: short, and only small rivers
FLASH_MAX_DAYS = 3
FLASH_MAX_UPSTREAM_KM2 = 10_000


def load_cases(ids=None) -> list:
    with open(CASES_FILE) as f:
        cases = yaml.safe_load(f)['cases']
    return [c for c in cases if (c['id'] in ids if ids else c['report_set'] != 'none')]


def ff_impacts(iso: str) -> pd.DataFrame:
    """District impacts of the legacy event files kept on ff.arc.int (for the days JBA no longer has)."""
    import geopandas as gpd
    g = gpd.read_file(f'countries/{iso}_adm_shapefile.zip')
    code = {(a, b): c for a, b, c in zip(g.ADM1_NAME, g.ADM2_NAME, g.ADM2_CODE)}
    rows = {}
    for folder in sorted(os.listdir(FF_FOLDER)):
        with open(os.path.join(FF_FOLDER, folder, f'{folder}.json')) as f:
            event = json.load(f)
        for day in event['day_by_day']:
            date = day['map'].split('_fe')[1][:8]
            date = f'{date[:4]}-{date[4:6]}-{date[6:]}'
            for key, prefix in (('adm2', 'pop'), ('adm2_eco', 'eco')):
                for r in day.get(key, []):
                    row = rows.setdefault((date, code[(r['ADM1_NAME'], r['ADM2_NAME'])]), {})
                    row.update({f'{prefix}_{b}': r[f'band_{b}'] for b in (1, 5, 11)})
    out = pd.DataFrame([{'date': d, 'adm2_code': c, **v} for (d, c), v in rows.items()])
    return out


def load_inputs(case: dict) -> tuple:
    """({date: (mask, band)}, impacts) of a case."""
    iso = case['country']
    start, end = map(to_date, case['replay'])
    legacy = end < dt.date(2024, 12, 14)
    folders = [FF_FOLDER] if legacy else [os.path.join(DAILY_CACHE, iso)]
    grid = get_grid(iso, 0.01)
    tifs = {d: f for d, f in index_day0_tifs(folders, iso).items() if start <= d <= end}
    inputs = {d: grid.depth_tif_to_mask(f, 1) for d, f in tifs.items()}
    imp = ff_impacts(iso) if legacy else pd.read_csv(os.path.join(OUT_ROOT, '_impacts', f'{iso}.csv'))
    return inputs, imp[(imp['date'] >= str(start)) & (imp['date'] <= str(end))]


def replay(case: dict, run: str, inputs: dict):
    cfg = EventDefinitionConfig(**RUNS[run])
    iso = case['country']
    start, end = map(to_date, case['replay'])
    root = os.path.join(RUNS_ROOT, case['id'], run)
    if os.path.isdir(root):
        shutil.rmtree(root)   # output of a previous comparison only
    tr = make_tracker(iso, cfg, start, end, root, resume=False, write_rasters=False)
    for d in daterange(start, end):
        tr.update(d, *inputs[d]) if d in inputs else tr.skip_day(d)
    tr.save()
    return tr, out_dir(iso, cfg.scenario, root)


def river_truth(day: np.ndarray, idx: np.ndarray, basins, window: int = 2) -> np.ndarray:
    """Reference of the river view: one flood per river system (MAIN_BAS), cut when the river is dry > window days."""
    b = basins.idx.ravel()[idx]
    main = np.where(b >= 0, basins.main_bas[np.maximum(b, 0)], -1)
    truth, n = np.full(idx.size, ev.OTHER), 0
    for m in np.unique(main[main >= 0]):
        at = np.flatnonzero(main == m)
        days = np.unique(day[at])
        spell = np.concatenate([[0], np.cumsum(np.diff(days) > window)])
        truth[at] = n + spell[np.searchsorted(days, day[at])]
        n += spell[-1] + 1
    return truth


def upstream_area(level: int = 6) -> dict:
    import geopandas as gpd
    g = gpd.read_file(hydrobasins_path(level), ignore_geometry=True)
    return dict(zip(g['HYBAS_ID'].astype('int64'), g['UP_AREA']))


def add_category(table: pd.DataFrame, event_days: dict, basins6, up: dict) -> pd.DataFrame:
    """cyclone / flash / river. The river size is the largest upstream area among basins holding >= 5 % of the cells."""
    size = []
    for e in table['event']:
        b = basins6.idx.ravel()[np.concatenate(list(event_days[e].values()))]
        v, c = np.unique(b[b >= 0], return_counts=True)
        big = v[c >= 0.05 * c.sum()] if c.size else []
        size.append(max((up[int(basins6.hybas_id[i])] for i in big), default=0.0))
    table['upstream_km2'] = size
    flash = (table['flooded_days'] <= FLASH_MAX_DAYS) & (table['upstream_km2'] < FLASH_MAX_UPSTREAM_KM2)
    table['category'] = np.where(table['kind'] == 'tc', 'cyclone', np.where(flash, 'flash', 'river'))
    return table


def evaluate(case: dict, event_days: dict, ref: dict) -> dict:
    """Two-sided scores: field view for all the cases, river view for the floods that are not cyclones."""
    rep = case['reported']
    grid, basins = ref['grid'], ref['basins']
    e, day, idx = ev.flatten(event_days)
    area_idx, names = grid.admin[rep['admin_level']]
    episodes = rep.get('episodes') or [{k: rep[k] for k in ('start', 'end', 'areas')}]
    field = ev.bcubed(e, ev.field_truth(day, idx, episodes, area_idx, names), case.get('areas_complete', True))
    out = {f'field_{k}': v for k, v in field.items()}
    if rep['kind'] != 'tc':
        out.update({f'river_{k}': v for k, v in
                    ev.bcubed(e, river_truth(day, idx, basins), other_is_wrong=False).items()})
    return out


def run_case(case: dict, up: dict) -> tuple:
    iso, rep = case['country'], case['reported']
    grid, basins6 = get_grid(iso, 0.01), get_basins(iso, 0.01, 6)
    inputs, impacts = load_inputs(case)
    start, end = map(to_date, case['replay'])
    n_days = (end - start).days + 1
    print(f'{case["id"]}: {len(inputs)}/{n_days} days with rasters', flush=True)
    ref = {'grid': grid, 'basins': basins6}
    district, codes, area = grid.admin['ADM2'][0], district_codes(iso), cell_area_km2(grid)
    runs, tables, left = [], [], None
    results = {}
    for run in RUNS:
        tr, path = replay(case, run, inputs)
        days, summ = load_event_days(path, iso)
        results[run] = (days, summ, score_case(case, tr.final_events()))
    lumped = ev.lump(results['B_0.25'][0])
    results[CONTROL] = (lumped, {k: {'kind': 'all'} for k in lumped}, None)
    for run, (days, summ, score) in results.items():
        shares, leftover = share_impacts(days, district, codes, impacts)
        t = add_category(event_table(days, summ, shares, area), days, basins6, up)
        t.insert(0, 'run', run), t.insert(0, 'case', case['id'])
        tables.append(t)
        left = leftover if left is None else left
        total = {v: shares[v].sum() for v in ('pop_1', 'eco_1')}
        by_event = shares.groupby('event')[['pop_1', 'eco_1']].sum()
        small = (t['cell_days'] < 0.01 * t['cell_days'].sum())
        runs.append({
            'case': case['id'], 'run': run, 'scenario': run[0] if run != CONTROL else '-', 'category': case['category'],
            'report_set': case['report_set'], 'coverage': len(inputs) / n_days, 'n_events': len(t),
            'n_matched': score['n_matched'] if score else np.nan,
            'expected_field': rep['expected_events'], 'expected_river': rep['expected_events_basin'],
            'error_field': score['count_error'] if score else np.nan,
            'error_river': abs(score['n_matched'] - rep['expected_events_basin']) if score else np.nan,
            'area_recall': score['area_recall'] if score else np.nan,
            'storm_ok': score['storm_ok'] if score else None,
            'n_small': int(small.sum()),
            'main_share_cells': t['cell_days'].max() / t['cell_days'].sum(),
            'main_share_pop': by_event['pop_1'].max() / total['pop_1'] if total['pop_1'] else np.nan,
            'main_share_loss': by_event['eco_1'].max() / total['eco_1'] if total['eco_1'] else np.nan,
            'sum_pop_days': total['pop_1'], 'sum_loss_days': total['eco_1'],
            'split_loss': shares.loc[shares['shared'], 'eco_1'].sum() / total['eco_1'] if total['eco_1'] else 0.0,
            'tc_share_cells': t.loc[t['kind'] == 'tc', 'cell_days'].sum() / t['cell_days'].sum(),
            **evaluate(case, days, ref)})
    r = pd.DataFrame(runs)
    for c in ('sum_pop_days', 'sum_loss_days'):   # sharing between events must not change the totals
        assert np.allclose(r[c], r[c].iloc[0]), (case['id'], c, r[c].tolist())
    left = left.assign(case=case['id'])
    return r, pd.concat(tables), left


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--cases', nargs='*', default=None)
    a = p.parse_args()
    os.makedirs(RESULTS, exist_ok=True)
    up = upstream_area()
    for case in load_cases(a.cases):
        for name, new in zip(('runs', 'events', 'leftover'), run_case(case, up)):
            path = os.path.join(RESULTS, f'{name}.csv')
            if os.path.exists(path):   # a rerun replaces the rows of its cases only
                old = pd.read_csv(path)
                new = pd.concat([old[old['case'] != case['id']], new])
            new.to_csv(path, index=False)


if __name__ == '__main__':
    main()
