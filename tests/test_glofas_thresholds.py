import numpy as np
import pytest

from scripts.glofas_thresholds import level_problems, return_level


def test_return_level_is_the_gumbel_quantile():
    x = return_level(1000., 300., 20)
    assert np.isclose(np.exp(-np.exp(-(x - 1000) / 300)), 1 - 1 / 20)  # 1 chance in 20 of being exceeded in a year


def test_return_level_increases_and_keeps_missing_cells():
    mu, sigma = np.array([100., np.nan]), np.array([20., np.nan])
    a, b = return_level(mu, sigma, 2), return_level(mu, sigma, 5)
    assert b[0] > a[0] and np.isnan(a[1])


def test_return_level_rejects_one_year():
    with pytest.raises(ValueError):
        return_level(100., 20., 1)


def test_level_problems_counts_each_kind_inside_the_mask():
    two = np.array([10., np.nan, 0., 10., np.nan])
    five = np.array([20., 20., 5., 10., np.nan])
    mask = np.array([True, True, True, True, False])
    assert level_problems([two, five], mask) == {'cells': 4, 'missing': 1, 'zero_or_less': 1, 'not_increasing': 1}
