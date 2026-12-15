"""Day sequencing of the historic pipeline (no SFTP, no raster processing)."""
import json
import os
from types import SimpleNamespace

import pytest

# interface/connection.py reads them at import time
os.environ.setdefault('JBA_USERNAME', 'test')
os.environ.setdefault('JBA_PASSWORD', 'test')

from scripts import pipeline  # noqa: E402
from utils import sftp  # noqa: E402


@pytest.fixture
def run(tmp_path, monkeypatch):
    """run(...) calls process_pipeline_historic once and returns the (country, day) pairs processed so far."""
    monkeypatch.chdir(tmp_path)
    processed, missing = [], set()

    def download(start_date, list_countries, **_):
        if start_date in missing:
            raise FileNotFoundError

    monkeypatch.setattr(pipeline, 'download_pipeline', download)
    monkeypatch.setattr(pipeline, 'process_pipeline',
                        lambda start_date, list_countries, **_: processed.append((list_countries[0], start_date)))

    def _run(**kwargs):
        pipeline.process_pipeline_historic(**kwargs)
        return processed

    _run.missing = missing
    return _run


def latest(country, dates=None):
    path = os.path.join('data', country, 'latest_date.json')
    if dates is None:
        with open(path) as f:
            return json.load(f)['latest_date']
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w') as f:
        json.dump({'latest_date': dates}, f)


@pytest.mark.parametrize('start, expected', [
    ('2026_12_01', '2026_12_08'),  # already processed: not redone
    ('2026_12_07', '2026_12_08'),
    ('2026_12_08', '2026_12_08'),
    ('2026_12_10', '2026_12_10'),  # later start date: jumps there
    (None, '2026_12_08'),
])
def test_start_date_with_existing_state(run, start, expected):
    latest('moz', ['2026_12_07'])
    assert run(start_date=start, list_countries=['moz']) == [('moz', expected)]
    assert latest('moz') == [expected, '2026_12_07']


def test_start_date_without_state(run):
    assert run(start_date='2026_12_07', list_countries=['moz']) == [('moz', '2026_12_07')]


def test_each_country_advances_on_its_own(run):
    latest('moz', ['2026_12_07'])
    latest('tgo', ['2026_12_05'])
    run(list_countries=['moz', 'tgo'])
    assert run(list_countries=['moz', 'tgo']) == [
        ('moz', '2026_12_08'), ('tgo', '2026_12_06'), ('moz', '2026_12_09'), ('tgo', '2026_12_07')]


def test_missing_day_is_skipped(run):
    latest('gha', ['2026_04_10'])
    run.missing.add('2026_04_11')
    assert run(list_countries=['gha']) == [('gha', '2026_04_12')]
    assert latest('gha') == ['2026_04_12', 'missing_data', '2026_04_10']


def test_end_date_is_not_passed(run):
    latest('gha', ['2026_04_10'])
    latest('moz', ['2026_04_09'])
    run.missing.add('2026_04_11')
    assert run(end_date='2026_04_11', list_countries=['gha', 'moz']) == [('moz', '2026_04_10')]
    assert latest('gha') == ['2026_04_10']


@pytest.mark.parametrize('names, ok', [
    (['for_gha_ts_fe20260412T0000Z_rd20260411T0000Z_ens00.tif'], False),
    (['for_gha_ts_fe20260411T0000Z_rd20260411T0000Z_ens00.tif'], True),
])
def test_download_without_day0_raster(tmp_path, monkeypatch, names, ok):
    class FakeSftp:
        def __init__(self, **_): pass
        def __enter__(self): return self
        def __exit__(self, *_): return False
        def get_d(self, *_, **__): pass
        def get(self, *_): pass
        def listdir_attr(self, _): return [SimpleNamespace(filename=n) for n in names]

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sftp.pysftp, 'Connection', FakeSftp)
    args = dict(start_date='2026_04_11', end_date='2026_04_11', n_days=1, list_countries=['gha'], include_str='ens00')
    if ok:
        sftp.download_pipeline(**args)
    else:
        with pytest.raises(FileNotFoundError):
            sftp.download_pipeline(**args)
