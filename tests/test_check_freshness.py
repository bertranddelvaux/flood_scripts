"""Freshness check of the daily pipeline (no network)."""
import datetime as dt

import pytest

from scripts import check_freshness as cf

NOW = dt.datetime(2026, 12, 21, 9, 0, tzinfo=dt.timezone.utc)


def result(entries):
    return cf.check('moz', NOW, get=lambda c: {'latest_date': entries, 'last_edited': '2026-12-17 20:57:22.7'})


@pytest.mark.parametrize('entries, status, late', [
    (['2026_12_21', '2026_12_20'], 'OK', 0),
    (['2026_12_20'], 'OK', 0),  # today is not expected yet
    (['2026_12_19'], 'LATE', 1),
    (['2026_12_17', '2026_12_16'], 'LATE', 3),
    (['missing_data', '2026_12_19'], 'OK', 0),  # 20 Dec skipped: the pipeline did run
    (['missing_data', '2026_12_17'], 'LATE', 2),
])
def test_status(entries, status, late):
    r = result(entries)
    assert (r['status'], r['days_late']) == (status, late)


@pytest.mark.parametrize('entries', [[], ['missing_data'], ['garbage'], None])
def test_unusable_content_is_an_error(entries):
    assert result(entries)['status'] == 'ERROR'


def test_unreachable_file_is_an_error():
    def get(country):
        raise OSError('timed out')
    r = cf.check('moz', NOW, get=get)
    assert r['status'] == 'ERROR' and 'timed out' in r['detail']


def test_history_has_one_header(tmp_path):
    path = tmp_path / 'h.csv'
    for _ in range(2):
        cf.append_history(str(path), [result(['2026_12_17'])])
    lines = path.read_text().splitlines()
    assert len(lines) == 3 and lines[0].startswith('checked_utc') and lines[2].endswith(',')


def test_exit_code(monkeypatch):
    monkeypatch.setattr(cf.sys, 'argv', ['check_freshness.py'])
    recent = dt.datetime.now(dt.timezone.utc).strftime('%Y_%m_%d')
    monkeypatch.setattr(cf, 'fetch', None)
    for entries, code in (([recent], 0), (['2020_01_01'], 1)):
        monkeypatch.setattr(cf.check, '__defaults__', (lambda c, e=entries: {'latest_date': e},))
        assert cf.main() == code
