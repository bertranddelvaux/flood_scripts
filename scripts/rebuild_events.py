"""
Replay a date range through the new flood event definition, for one or several scenarios.

Examples (from the repository root):
    python scripts/rebuild_events.py -c moz mwi -s 2023_02_15 -e 2023_04_15 --scenarios A B C
    python scripts/rebuild_events.py -c gha -s 2023_09_01 -e 2023_11_15 --download

Daily day-0 rasters are looked up recursively in data/{iso}/ and data_events_v2/_daily/{iso}/
(ensemble-agreed *depth.tif first, then the ens00 member). With --download, missing days are fetched
from JBA's SFTP (ens00 only, into data_events_v2/_daily/{iso}/; legacy folders are not touched).
Days without any raster are treated as missing data (they count as dry days for the gap rule).
"""
import argparse
import datetime as dt
import os
import shutil
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from constants.constants import DATA_FOLDER  # noqa: E402
from events.config import EventDefinitionConfig, SCENARIOS  # noqa: E402
from events.runner import OUT_ROOT, DAILY_CACHE, make_tracker, day_inputs, index_day0_tifs, out_dir  # noqa: E402
from events.tracker import to_date  # noqa: E402


def daterange(start: dt.date, end: dt.date):
    for k in range((end - start).days + 1):
        yield start + dt.timedelta(days=k)


def collect_tifs(iso: str, start: dt.date, end: dt.date, tif_dirs: list[str], download: bool) -> tuple[dict, list]:
    folders = tif_dirs or [os.path.join(DATA_FOLDER, iso), os.path.join(DAILY_CACHE, iso)]
    tifs = {d: f for d, f in index_day0_tifs(folders, iso).items() if start <= d <= end}
    missing = [d for d in daterange(start, end) if d not in tifs]
    if download and missing:
        from events.jba_fetch import fetch_day0, connect
        print(f'\t{iso}: downloading {len(missing)} day-0 rasters from JBA ...')
        with connect() as sftp:
            for d in missing:
                f = fetch_day0(iso, d, sftp=sftp)
                if f:
                    tifs[d] = f
        missing = [d for d in daterange(start, end) if d not in tifs]
    return tifs, missing


def rebuild(iso: str, start: dt.date, end: dt.date, cfg: EventDefinitionConfig, tifs: dict,
            out_root: str = OUT_ROOT, fresh: bool = True, verbose: bool = False):
    path = out_dir(iso, cfg.scenario, out_root)
    if fresh and os.path.isdir(path):
        shutil.rmtree(path)   # generated output of a previous replay only
    tr = make_tracker(iso, cfg, start, end, out_root, resume=not fresh, verbose=verbose)
    for d in daterange(start, end):
        if tr.last_date is not None and d <= tr.last_date:
            continue
        if d in tifs:
            mask, band, rain = day_inputs(tr, d, tifs[d])
            tr.update(d, mask, band, rain)
        else:
            tr.skip_day(d)
    tr.save()
    return tr


def print_summary(tr, title: str):
    evs = tr.final_events()
    print(f'\n  {title}: {len(evs)} events')
    for e in evs:
        s = e.summary()
        adm1 = ', '.join(list(s['adm1'])[:5])
        print(f'    {e.id:<34} {s["start"]} -> {s["last_seen"]}  {s["flooded_days"]:>3} d  '
              f'peak {s["peak_cells"]:>6} cells  [{s["status"]}]  {adm1}')


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('-c', '--countries', nargs='+', required=True)
    p.add_argument('-s', '--start_date', required=True, help='YYYY_MM_DD')
    p.add_argument('-e', '--end_date', required=True, help='YYYY_MM_DD')
    p.add_argument('--scenarios', nargs='+', default=['A', 'B', 'C'], choices=SCENARIOS)
    p.add_argument('--tif_dirs', nargs='*', default=None, help='folders searched for daily rasters')
    p.add_argument('--download', action='store_true', help='fetch missing days from JBA SFTP (ens00)')
    p.add_argument('--out_root', default=OUT_ROOT)
    p.add_argument('--separation_deg', type=float, default=0.25)
    p.add_argument('--hybas_level', type=int, default=6)
    p.add_argument('--max_gap_days', type=int, default=1)
    p.add_argument('--trigger_band', type=int, default=1)
    p.add_argument('--min_event_cells', type=int, default=0)
    p.add_argument('--no_tc', action='store_true')
    p.add_argument('--verbose', action='store_true')
    a = p.parse_args()
    start, end = to_date(a.start_date), to_date(a.end_date)
    for iso in a.countries:
        tifs, missing = collect_tifs(iso, start, end, a.tif_dirs, a.download)
        print(f'\n{iso}: {len(tifs)} daily rasters, {len(missing)} missing days'
              + (f' (first missing: {[str(d) for d in missing[:5]]})' if missing else ''))
        for scen in a.scenarios:
            cfg = EventDefinitionConfig(scenario=scen, separation_deg=a.separation_deg, hybas_level=a.hybas_level,
                                        max_gap_days=a.max_gap_days, trigger_band=a.trigger_band,
                                        min_event_cells=a.min_event_cells, tc_enabled=not a.no_tc)
            tr = rebuild(iso, start, end, cfg, tifs, a.out_root, verbose=a.verbose)
            print_summary(tr, f'{iso} / scenario {scen}')


if __name__ == '__main__':
    main()
