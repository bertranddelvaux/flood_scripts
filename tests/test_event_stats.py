"""The peak flood of an event follows the most severe day, not the first one."""
import os

os.environ.setdefault('JBA_USERNAME', 'test')
os.environ.setdefault('JBA_PASSWORD', 'test')

from scripts.pipeline import update_event_stats  # noqa: E402


def day(severity, area, max_depth):
    return {'severity_index_1m': severity, 'flooded_area_km2': area, 'max': max_depth}


def event_after_day_1(stats):
    return {'total_days_event': 1, 'stats': dict(stats), 'peak_flood': {'day': 1, 'stats': stats}}


def test_worse_second_day_becomes_the_peak():
    event = event_after_day_1(day(0.1, 9, 20))
    event['total_days_event'] = 2
    update_event_stats(event, day(5.0, 36973, 205))
    assert event['peak_flood'] == {'day': 2, 'stats': day(5.0, 36973, 205)}
    assert event['stats'] == day(5.0, 36973, 205)


def test_milder_second_day_keeps_the_peak():
    event = event_after_day_1(day(5.0, 36973, 205))
    event['total_days_event'] = 2
    update_event_stats(event, day(0.1, 9, 20))
    assert event['peak_flood']['day'] == 1
    assert event['stats'] == day(5.0, 36973, 205)


def test_stats_take_the_maximum_of_each_value():
    event = event_after_day_1(day(1.0, 100, 50))
    event['total_days_event'] = 2
    update_event_stats(event, day(0.5, 200, 30))
    assert event['peak_flood']['day'] == 1
    assert event['stats'] == day(1.0, 200, 50)
