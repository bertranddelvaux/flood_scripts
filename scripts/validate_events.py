"""
A/B/C(/D) testing of the flood event definition against field-reported events (validation/field_events.yaml).

For every case and scenario the replay window is processed with scripts/rebuild_events.py logic, then the
detected events are compared with the field report:
    matched events  = events overlapping [reported.start - 3 d, reported.end + 3 d] and touching a reported area
    count error     = |n matched events - expected_events|   (0 is best)
    temporal IoU    = |union of matched event periods  n  reported period| / |... u ...|
    area recall     = reported areas touched by matched events / reported areas
    area precision  = matched-event areas that were reported / matched-event areas  (only if areas_complete)
    storm           = for TC cases, whether a TC event carries the reported storm name
    noise           = other events in the replay window (not matched)

Usage:
    python scripts/validate_events.py                       # all cases, scenarios A B C, local rasters only
    python scripts/validate_events.py --cases freddy_mwi --download --scenarios A B C D
"""
import argparse
import csv
import datetime as dt
import os
import sys

import yaml

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from events.config import EventDefinitionConfig, SCENARIOS  # noqa: E402
from events.tracker import to_date  # noqa: E402
from scripts.rebuild_events import collect_tifs, rebuild, daterange  # noqa: E402

CASES_FILE = os.path.join('validation', 'field_events.yaml')
RESULTS_FOLDER = os.path.join('validation', 'results')
OUT_ROOT = os.path.join('data_events_v2', 'validation')
TOLERANCE_DAYS = 3


def score_case(case: dict, events: list) -> dict:
    rep = case['reported']
    r0, r1 = to_date(rep['start']), to_date(rep['end'])
    w0, w1 = r0 - dt.timedelta(days=TOLERANCE_DAYS), r1 + dt.timedelta(days=TOLERANCE_DAYS)
    level = rep['admin_level'].lower()
    reported = set(rep['areas'])
    matched, noise = [], []
    for e in events:
        s = e.summary()
        overlaps = to_date(s['start']) <= w1 and to_date(s['last_seen']) >= w0
        touched = reported & set(s[level])
        (matched if overlaps and touched else noise).append(s)
    days_matched = set()
    for s in matched:
        days_matched |= set(daterange(to_date(s['start']), to_date(s['last_seen'])))
    days_reported = set(daterange(r0, r1))
    union = days_matched | days_reported
    detected_areas = set().union(*[set(s[level]) for s in matched]) if matched else set()
    out = {
        'n_matched': len(matched),
        'expected': rep['expected_events'],
        'count_error': abs(len(matched) - rep['expected_events']),
        'temporal_iou': round(len(days_matched & days_reported) / len(union), 2) if union else 0.0,
        'area_recall': round(len(reported & detected_areas) / len(reported), 2),
        'area_precision': (round(len(reported & detected_areas) / len(detected_areas), 2)
                           if detected_areas and case.get('areas_complete', True) else None),
        'storm_ok': (any(s['kind'] == 'tc' and s['storm']['name'] == rep['storm'] for s in matched)
                     if rep.get('storm') else None),
        'noise_events': len(noise),
        'matched_ids': ' '.join(s['id'] for s in matched),
    }
    return out


def tc_swath_check(case: dict, fallback_radii_km=(0, 150, 300), min_share: float = 0.25) -> list[dict]:
    """
    JBA-independent check of the TC case: does the IBTrACS swath (whole storm life, R34 or fallback radius)
    cover the admin units reported as affected? An admin unit counts as covered if >= min_share of its cells
    are inside the swath. fallback 0 = R34 only (no swath where R34 is missing).
    """
    import numpy as np
    from events.runner import get_grid, get_storms
    from events import tc as tcmod
    rep = case['reported']
    grid = get_grid(case['country'], 0.01)
    start, end = map(to_date, case['replay'])
    storm = next(s for s in get_storms(case['country'], start, end, 0.01) if s.name == rep['storm'])
    adm_idx, names = grid.admin[rep['admin_level']]
    reported = set(rep['areas'])
    out = []
    for fb in fallback_radii_km:
        radii = np.where(np.isfinite(storm.r34_km) & (storm.r34_km > 0), storm.r34_km, fb)
        sw = tcmod.swath_mask(grid, storm.lat, storm.lon, radii)
        covered = set()
        for i, name in enumerate(names):
            cells = adm_idx == i
            if cells.any() and sw[cells].mean() >= min_share:
                covered.add(name)
        out.append({'case': case['id'], 'storm': storm.name, 'fallback_km': fb,
                    'r34_median_km': round(float(np.nanmedian(storm.r34_km)), 0) if np.isfinite(storm.r34_km).any() else None,
                    'recall': round(len(reported & covered) / len(reported), 2),
                    'precision': round(len(reported & covered) / len(covered), 2) if covered else None,
                    'missed': sorted(reported - covered), 'extra': sorted(covered - reported)})
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--cases', nargs='*', default=None, help='case ids (default: all)')
    p.add_argument('--scenarios', nargs='+', default=['A', 'B', 'C'], choices=SCENARIOS)
    p.add_argument('--download', action='store_true', help='fetch missing day-0 rasters from JBA SFTP')
    p.add_argument('--separation_deg', type=float, default=0.25)
    p.add_argument('--hybas_level', type=int, default=6)
    p.add_argument('--max_gap_days', type=int, default=1)
    p.add_argument('--min_event_cells', type=int, default=0)
    p.add_argument('--min_coverage', type=float, default=0.8, help='min share of replay days with data to score a case')
    p.add_argument('--tc_swath_only', action='store_true',
                   help='JBA-independent check: IBTrACS swath vs reported areas for the TC cases')
    a = p.parse_args()

    with open(CASES_FILE) as f:
        cases = yaml.safe_load(f)['cases']
    if a.cases:
        cases = [c for c in cases if c['id'] in a.cases]

    if a.tc_swath_only:
        os.makedirs(RESULTS_FOLDER, exist_ok=True)
        rows = [r for c in cases if c['reported'].get('storm') for r in tc_swath_check(c)]
        path = os.path.join(RESULTS_FOLDER, 'tc_swath_check.md')
        cols = ['case', 'storm', 'fallback_km', 'r34_median_km', 'recall', 'precision', 'missed', 'extra']
        with open(path, 'w') as f:
            f.write('| ' + ' | '.join(cols) + ' |\n|' + '---|' * len(cols) + '\n')
            for r in rows:
                f.write('| ' + ' | '.join(str(r[c]) for c in cols) + ' |\n')
        print(open(path).read())
        return

    # settings in the output folder: a run at another basin level must not overwrite the previous one
    settings = f'L{a.hybas_level}_sep{a.separation_deg:g}_gap{a.max_gap_days}_min{a.min_event_cells}'
    rows = []
    for case in cases:
        iso = case['country']
        start, end = map(to_date, case['replay'])
        tifs, missing = collect_tifs(iso, start, end, None, a.download)
        n_days = (end - start).days + 1
        coverage = len(tifs) / n_days
        print(f'\n{case["id"]} ({iso} {start} -> {end}): {len(tifs)}/{n_days} days with rasters')
        for scen in a.scenarios:
            row = {'case': case['id'], 'country': iso, 'scenario': scen, 'coverage': round(coverage, 2)}
            if coverage < a.min_coverage:
                row['status'] = 'no data'
                rows.append(row)
                continue
            cfg = EventDefinitionConfig(scenario=scen, separation_deg=a.separation_deg, hybas_level=a.hybas_level,
                                        max_gap_days=a.max_gap_days, min_event_cells=a.min_event_cells)
            tr = rebuild(iso, start, end, cfg, tifs, out_root=os.path.join(OUT_ROOT, case['id'], settings))
            row.update(status='ok', **score_case(case, tr.final_events()))
            print(f'  {scen}: {row}')
            rows.append(row)

    os.makedirs(RESULTS_FOLDER, exist_ok=True)
    # settings in the name: two runs finishing in the same second must not overwrite each other
    stamp = f'{dt.datetime.now():%Y%m%d_%H%M%S}_{"".join(a.scenarios)}_{settings}'
    cols = ['case', 'country', 'scenario', 'status', 'coverage', 'expected', 'n_matched', 'count_error',
            'temporal_iou', 'area_recall', 'area_precision', 'storm_ok', 'noise_events', 'matched_ids']
    csv_path = os.path.join(RESULTS_FOLDER, f'validation_{stamp}.csv')
    with open(csv_path, 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=cols, extrasaction='ignore')
        w.writeheader()
        w.writerows(rows)
    md_path = csv_path.replace('.csv', '.md')
    with open(md_path, 'w') as f:
        f.write('| ' + ' | '.join(cols) + ' |\n|' + '---|' * len(cols) + '\n')
        for r in rows:
            f.write('| ' + ' | '.join(str(r.get(c, '')) for c in cols) + ' |\n')
        # per-scenario aggregate
        f.write('\n| scenario | cases scored | mean count error | mean temporal IoU | mean area recall | storms ok |\n'
                '|---|---|---|---|---|---|\n')
        for scen in a.scenarios:
            ok = [r for r in rows if r['scenario'] == scen and r.get('status') == 'ok']
            if not ok:
                f.write(f'| {scen} | 0 | | | | |\n')
                continue
            mean = lambda k: round(sum(r[k] for r in ok) / len(ok), 2)  # noqa: E731
            storms = [r['storm_ok'] for r in ok if r['storm_ok'] is not None]
            f.write(f'| {scen} | {len(ok)} | {mean("count_error")} | {mean("temporal_iou")} | '
                    f'{mean("area_recall")} | {sum(storms)}/{len(storms)} |\n')
    print(f'\nResults: {md_path}')


if __name__ == '__main__':
    main()
