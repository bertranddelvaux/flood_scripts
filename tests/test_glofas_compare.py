import numpy as np

from scripts.glofas_v4_v5_compare import changed_share, factor_two_share, go_upstream, ratio_stats

ALL = np.ones(4, dtype=bool)


def test_ratio_stats_ignores_dry_and_missing_cells():
    v4 = np.array([10., 20., 0.1, np.nan])
    v5 = np.array([20., 10., 50., 5.])
    s = ratio_stats(v4, v5, ALL)
    assert s['cells'] == 2 and s['median'] == 1.25


def test_factor_two_share_counts_rivers_dry_in_one_version():
    v4 = np.array([0., 100., 100., 1.])
    v5 = np.array([50., 40., 110., 2.])  # last cell is below the floor in both versions
    s = factor_two_share(v4, v5, ALL)
    assert s['cells'] == 3
    assert np.isclose(s['v5_higher'], 1 / 3) and np.isclose(s['v5_lower'], 1 / 3)


def test_changed_share_uses_a_relative_tolerance():
    a = np.array([100., 100., 100., np.nan])
    b = np.array([100., 100.5, 150., 1.])
    assert np.isclose(changed_share(a, b, ALL, .01), 1 / 3)


def test_go_upstream_follows_the_main_stem():
    up = np.array([[5., 60., 1.],
                   [2., 80., 1.],
                   [9., 100., 1.]])
    assert go_upstream(up, 2, 1, 1) == (1, 1)
    assert go_upstream(up, 2, 1, 2) == (0, 1)
