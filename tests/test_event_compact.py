import json

import pytest

from utils.event_compact import compact, expand


def row(name, *bands):
    return {'ADM0_NAME': 'Togo', 'ADM1_NAME': name, **dict(zip(('band_1', 'band_5', 'band_11'), bands))}


@pytest.fixture
def event():
    return {'ongoing': True, 'peak_losses': None, 'population_total': [{'band_1': 7}, {'band_5': 0}, {'band_11': 0}],
            'adm1_max': [row('Kara', 7, 0, 0), row('Savanes', 0, 0, 0)],
            'day_by_day': [{'day': 1, 'bbox': [1.5, 2.5], 'adm1': [row('Savanes', 0, 0, 0), row('Kara', 7, 0, 0)]},
                           {'day': 2, 'bbox': [], 'adm1': [row('Savanes', 0, 0, 0), row('Kara', 0, 0, 0)],
                            'adm1_eco': []}]}


def text(d):
    return json.dumps(d)  # compares the order of rows and keys too


def test_nothing_is_lost(event):
    before = text(event)
    small = json.loads(text(compact(event)))
    assert text(expand(small)) == before and text(event) == before


def test_names_stored_once_and_zero_rows_left_out(event):
    c = compact(event)
    assert len(c['row_sets']) == 2  # two different orders of the same regions
    assert c['day_by_day'][0]['adm1'] == {'rows': 1, 'v': [[1, 7, 0, 0]]}
    assert c['day_by_day'][1]['adm1'] == {'rows': 1, 'v': []}
    assert c['population_total'] == event['population_total']


def test_old_files_are_read_and_compact_is_not_applied_twice(event):
    assert expand(event) is event
    c = compact(event)
    assert compact(c) is c


def test_new_day_field_is_kept(event):
    event['day_by_day'][0]['glofas_version'] = 'v5'
    assert expand(compact(event))['day_by_day'][0]['glofas_version'] == 'v5'


def test_unknown_format_is_refused():
    with pytest.raises(ValueError):
        expand({'format': 3, 'row_sets': []})
