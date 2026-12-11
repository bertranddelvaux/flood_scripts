import datetime as dt

import numpy as np
import pytest

from conftest import blob, make_grid, two_basins
from events.config import EventDefinitionConfig
from events.tc import Storm
from events.tracker import EventTracker

D0 = dt.date(2025, 1, 10)


def day(k):
    return D0 + dt.timedelta(days=k)


def final(tr):
    return tr.final_events()


def tracker(grid, scenario='B', basins=None):
    return EventTracker(grid, EventDefinitionConfig(scenario=scenario, tc_enabled=False), basins=basins)


# --------------------------------------------------------------------------- temporal rules
def test_one_day_gap_continues(grid):
    tr = tracker(grid)
    m = blob(grid, 31.0, -15.0)
    tr.update(day(0), m)
    tr.update(day(1), np.zeros_like(m))   # 1 dry day
    tr.update(day(2), m)
    tr.close_all()
    ev = final(tr)
    assert len(ev) == 1 and ev[0].n_days == 2 and ev[0].last_seen == day(2)


def test_two_day_gap_closes_and_reopens(grid):
    tr = tracker(grid)
    m = blob(grid, 31.0, -15.0)
    tr.update(day(0), m)
    tr.update(day(1), np.zeros_like(m))
    tr.update(day(2), np.zeros_like(m))   # 2 dry days
    tr.update(day(3), m)
    tr.close_all()
    ev = final(tr)
    assert len(ev) == 2
    assert ev[0].end == day(0) and ev[1].start == day(3)


def test_missing_days_count_as_gap(grid):
    tr = tracker(grid)
    m = blob(grid, 31.0, -15.0)
    tr.update(day(0), m)
    tr.update(day(3), m)                   # days 1-2 missing from the data
    assert len(final(tr)) == 2


def test_migrating_flood_continues(grid):
    tr = tracker(grid)
    for k in range(6):                     # moves 0.1 deg per day, 0.5 deg in total
        tr.update(day(k), blob(grid, 30.5 + 0.1 * k, -15.0))
    assert len(final(tr)) == 1


def test_far_flood_next_day_is_new_event(grid):
    tr = tracker(grid)
    tr.update(day(0), blob(grid, 30.5, -15.0))
    tr.update(day(1), blob(grid, 30.5, -15.0) | blob(grid, 32.0, -15.0))
    assert len(final(tr)) == 2


def test_growing_events_merge_keep_oldest(grid):
    tr = tracker(grid)
    tr.update(day(0), blob(grid, 30.5, -15.0))
    tr.update(day(1), blob(grid, 30.5, -15.0) | blob(grid, 31.5, -15.0))
    # both grow until they are closer than 0.25 deg
    tr.update(day(2), blob(grid, 30.5, -15.0, 0.45) | blob(grid, 31.5, -15.0, 0.45))
    ev = final(tr)
    assert len(ev) == 1
    assert ev[0].start == day(0) and len(ev[0].merged_from) == 1
    assert tr.resolve(ev[0].merged_from[0]) == ev[0].id


# --------------------------------------------------------------------------- scenarios and basins
def test_scenario_a_same_basin_far_apart_continues(grid):
    basins = two_basins(grid, 32.5)
    tr = tracker(grid, 'A', basins)
    tr.update(day(0), blob(grid, 30.3, -15.0))
    tr.update(day(1), blob(grid, 32.2, -15.0))     # same basin, 1.9 deg away
    assert len(final(tr)) == 1


def test_scenario_c_same_basin_far_apart_is_new(grid):
    basins = two_basins(grid, 32.5)
    tr = tracker(grid, 'C', basins)
    tr.update(day(0), blob(grid, 30.3, -15.0))
    tr.update(day(1), blob(grid, 32.2, -15.0))
    assert len(final(tr)) == 2


def test_scenario_c_across_divide_is_new(grid):
    basins = two_basins(grid, 31.0)
    tr = tracker(grid, 'C', basins)
    tr.update(day(0), blob(grid, 30.97, -15.0))
    tr.update(day(1), blob(grid, 31.03, -15.0))    # very close, but other basin
    assert len(final(tr)) == 2


def test_naming_and_hybas_ids(grid):
    basins = two_basins(grid, 31.0)
    tr = tracker(grid, 'C', basins)
    tr.update(day(0), blob(grid, 30.5, -15.0))
    ev = final(tr)[0]
    assert ev.id == f'tst_1000_{day(0):%Y%m%d}'
    s = ev.summary()
    assert s['main_bas'] == 1000 and list(s['hybas_ids']) == ['111']


def test_trigger_any_non_null_pixel(grid):
    """A day whose only flooded pixel has band 1 opens an event (trigger_band=1)."""
    band = np.zeros(grid.shape, np.uint8)
    r, c = grid.lonlat_to_rowcol(31.0, -15.0)
    band[r, c] = 1
    cfg = EventDefinitionConfig(scenario='B', tc_enabled=False)
    tr = EventTracker(grid, cfg)
    tr.update(day(0), band >= cfg.trigger_band, band_max=band)
    assert len(final(tr)) == 1


def test_scenario_needs_basins(grid):
    with pytest.raises(ValueError):
        EventTracker(grid, EventDefinitionConfig(scenario='A'))


# --------------------------------------------------------------------------- country split
def test_country_split_cross_border():
    """Same flood over two countries -> one event per country (each country has its own tracker)."""
    west = np.zeros((200, 300), bool)
    west[:, :150] = True
    g_a = make_grid('aaa', country_mask=west)
    g_b = make_grid('bbb', country_mask=~west)
    flood = blob(g_a, 31.5, -15.0, 0.3)            # straddles the border at lon 31.5
    ids = []
    for g in (g_a, g_b):
        tr = EventTracker(g, EventDefinitionConfig(scenario='B', tc_enabled=False))
        tr.update(day(0), flood)
        ev = final(tr)
        assert len(ev) == 1
        ids.append(ev[0].id)
        # the event never contains cells of the other country
        assert g.country_mask.ravel()[ev[0].footprint].all()
    assert ids[0].startswith('aaa_') and ids[1].startswith('bbb_')


# --------------------------------------------------------------------------- tropical cyclones
def storm_over(lat=-15.0):
    times = np.array([np.datetime64(f'{day(0)}T{h:02d}:00') for h in (0, 6, 12, 18)])
    return Storm(sid='2025010S15030', name='TEST', times=times, lat=np.full(4, lat),
                 lon=np.array([30.2, 30.8, 31.4, 32.0]), r34_km=np.full(4, np.nan))


def test_tc_event_crosses_basins(grid):
    basins = two_basins(grid, 31.0)
    cfg = EventDefinitionConfig(scenario='C', tc_enabled=True, tc_fallback_radius_km=100)
    tr = EventTracker(grid, cfg, basins=basins, storms=[storm_over()])
    m = blob(grid, 30.5, -15.0) | blob(grid, 31.6, -15.2)          # two basins, 1.1 deg apart
    tr.update(day(0), m)
    ev = final(tr)
    assert len(ev) == 1 and ev[0].kind == 'tc'
    assert ev[0].id == f'tst_TC_TEST_{day(0):%Y%m%d}'
    assert set(ev[0].hybas) == {111, 222}


def test_tc_aftermath_stays_in_tc_event(grid):
    """Days after the storm, flooded cells inside the accumulated swath still belong to the TC event."""
    cfg = EventDefinitionConfig(scenario='B', tc_enabled=True, tc_fallback_radius_km=100, tc_lookback_days=0)
    tr = EventTracker(grid, cfg, storms=[storm_over()])
    tr.update(day(0), blob(grid, 30.5, -15.0))
    tr.update(day(1), blob(grid, 31.8, -15.3))                    # far from day-0 flood, inside swath
    ev = final(tr)
    assert len(ev) == 1 and ev[0].kind == 'tc' and ev[0].n_days == 2


def test_no_tc_when_track_is_far(grid):
    cfg = EventDefinitionConfig(scenario='B', tc_enabled=True, tc_distance_deg=0.25)
    tr = EventTracker(grid, cfg, storms=[storm_over(lat=-14.05)])   # track ~0.9 deg north
    tr.update(day(0), blob(grid, 30.5, -15.0))
    ev = final(tr)
    assert len(ev) == 1 and ev[0].kind == 'rain'


# --------------------------------------------------------------------------- persistence
def test_save_load_roundtrip(grid, tmp_path):
    cfg = EventDefinitionConfig(scenario='B', tc_enabled=False)
    tr = EventTracker(grid, cfg, out_dir=str(tmp_path))
    m = blob(grid, 31.0, -15.0)
    tr.update(day(0), m, band_max=m.astype(np.uint8) * 7)
    tr.save()
    tr2 = EventTracker.load(str(tmp_path), grid)
    tr2.update(day(2), m)                                     # 1-day gap across the reload
    tr2.save()
    assert len(final(tr2)) == 1
    assert (tmp_path / 'labels' / f'tst_{day(2):%Y%m%d}_labels.tif').exists()
    assert (tmp_path / final(tr2)[0].id / f'{final(tr2)[0].id}_max_band.tif').exists()
