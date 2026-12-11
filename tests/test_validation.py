import datetime as dt
import os

import geopandas as gpd
import numpy as np
import pytest
import yaml

from conftest import blob, make_grid
from events.config import EventDefinitionConfig
from events.tracker import EventTracker

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
CASES = yaml.safe_load(open(os.path.join(ROOT, 'validation', 'field_events.yaml')))['cases']


@pytest.mark.parametrize('case', CASES, ids=[c['id'] for c in CASES])
def test_case_areas_exist_in_admin_shapefile(case):
    gdf = gpd.read_file(os.path.join(ROOT, 'countries', f'{case["country"]}_adm_shapefile.zip'))
    names = set(gdf[f'{case["reported"]["admin_level"]}_NAME'])
    assert set(case['reported']['areas']) <= names, set(case['reported']['areas']) - names


def test_score_case():
    from scripts.validate_events import score_case
    grid = make_grid()
    adm = np.zeros(grid.shape, np.int32)
    adm[:, 150:] = 1
    grid.admin['ADM1'] = (adm, ['West', 'East'])
    tr = EventTracker(grid, EventDefinitionConfig(scenario='B', tc_enabled=False))
    tr.update(dt.date(2025, 1, 10), blob(grid, 30.5, -15.0))
    tr.update(dt.date(2025, 1, 11), blob(grid, 30.5, -15.0) | blob(grid, 32.0, -15.0))
    case = {'reported': {'start': '2025-01-10', 'end': '2025-01-11', 'expected_events': 1,
                         'admin_level': 'ADM1', 'areas': ['West']}}
    s = score_case(case, tr.final_events())
    assert s['n_matched'] == 1 and s['count_error'] == 0 and s['temporal_iou'] == 1.0
    assert s['area_recall'] == 1.0 and s['area_precision'] == 1.0 and s['noise_events'] == 1
