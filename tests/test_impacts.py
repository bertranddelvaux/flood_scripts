import datetime as dt

import numpy as np
import pandas as pd
import pytest

from conftest import blob, two_basins
from events import evaluation as ev
from events.config import EventDefinitionConfig
from events.impacts import event_table, load_event_days, share_impacts
from events.tracker import EventTracker

D = [dt.date(2026, 1, d) for d in range(1, 8)]


def impacts(rows):
    return pd.DataFrame(rows, columns=['date', 'adm2_code', 'pop_1', 'pop_5', 'eco_1'])


def test_district_totals_are_unchanged_after_sharing():
    district = np.array([[0, 0, 0, 0, 1, 1, -1, -1]])
    days = {'a': {D[0]: np.array([0, 1, 2, 4])}, 'b': {D[0]: np.array([3, 6])}}
    imp = impacts([('2026-01-01', 10., 100, 50, 1000), ('2026-01-01', 20., 7, 7, 70), ('2026-01-02', 10., 5, 5, 5)])
    shares, left = share_impacts(days, district, np.array([10., 20.]), imp)
    assert shares['pop_1'].sum() == 107 and shares['eco_1'].sum() == 1070
    a = shares[shares.event == 'a'].set_index('adm2_code')
    assert a.loc[10., 'pop_1'] == 75 and a.loc[10., 'shared'] and not a.loc[20., 'shared']
    assert left['date'].tolist() == ['2026-01-02']     # impact without any flooded cell is reported, not lost


def test_missing_population_is_not_zero():
    days = {'a': {D[0]: np.array([0])}}
    shares, _ = share_impacts(days, np.array([[0]]), np.array([10.]), impacts([('2026-01-01', 10., np.nan, np.nan, 9)]))
    t = event_table(days, {'a': {'kind': 'rain'}}, shares, np.ones(1))
    assert np.isnan(t['population'][0]) and t['loss'][0] == 9 and t['no_population_data'][0] == 1


def test_days_before_a_merge_are_kept(grid, tmp_path):
    tr = EventTracker(grid, EventDefinitionConfig(scenario='B', tc_enabled=False), basins=two_basins(grid, 31.5),
                      out_dir=str(tmp_path), write_rasters=False)
    west, east = blob(grid, 31.0, -15), blob(grid, 31.8, -15)
    bridge = np.zeros(grid.shape, bool)
    r, c0 = grid.lonlat_to_rowcol(31.0, -15)
    bridge[r, c0:c0 + 80] = True
    tr.update(D[0], west | east)
    tr.update(D[1], west | east | bridge)
    tr.save()
    days, summ = load_event_days(str(tmp_path), 'tst')
    assert len(days) == 1
    (d,) = days.values()
    assert np.array_equal(d[D[0]], np.flatnonzero(west | east))


def cells(*groups):
    """groups: (event, truth, n cells)"""
    return (np.concatenate([np.full(n, g) for g, _, n in groups]), np.concatenate([np.full(n, t) for _, t, n in groups]))


def test_scores_see_both_splitting_and_merging():
    perfect = ev.bcubed(*cells((0, 0, 10), (1, 1, 10)))
    split = ev.bcubed(*cells((0, 0, 5), (1, 0, 5), (2, 1, 10)))
    merged = ev.bcubed(*cells((0, 0, 10), (0, 1, 10)))
    assert perfect == {'purity': 1, 'completeness': 1, 'f1': 1}
    assert split['purity'] == 1 and split['completeness'] == pytest.approx(0.75)
    assert merged['completeness'] == 1 and merged['purity'] == pytest.approx(0.5)


def test_unreported_cells_count_only_when_the_areas_are_complete():
    e, t = cells((0, 0, 10), (0, ev.OTHER, 10))
    assert ev.bcubed(e, t)['purity'] == 0.5
    assert ev.bcubed(e, t, other_is_wrong=False)['purity'] == 1


def test_field_truth_uses_area_dates_and_nearest_episode():
    names, area = ['X', 'Y'], np.array([[0, 1]])
    eps = [dict(start='2026-01-01', end='2026-01-02', areas=['X']), dict(start='2026-01-06', end='2026-01-06', areas=['X'])]
    day = np.array([d.toordinal() for d in (D[0], D[3], D[4], D[0])])
    assert ev.field_truth(day, np.array([0, 0, 0, 1]), eps, area, names).tolist() == [0, 0, 1, ev.OTHER]


def test_control_is_one_event_until_the_dry_spell_is_too_long():
    i = np.array([1])
    out = ev.lump({'a': {D[0]: i, D[2]: i}, 'b': {D[0]: np.array([5]), D[6]: i}})
    assert [sorted(v) for v in out.values()] == [[D[0], D[2]], [D[6]]]
