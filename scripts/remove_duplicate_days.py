"""
Remove the days counted twice in an event (same depth map twice in 'day_by_day'), and update the event, year and
country JSON files. The event statistics are maxima over the days, so they do not change.

Run from the folder that contains data/, e.g. for the Mozambique event of 7 December 2026:
    python scripts/remove_duplicate_days.py moz 2026_12_07
The three JSON files are first copied next to the originals with the suffix .bak
"""
import argparse
import os
import shutil

from constants.constants import DATA_FOLDER, EVENTS_FOLDER
from utils.event import update_event_to_jsons
from utils.json import jsonFileToDict


def remove_duplicate_days(country: str, event: str) -> int:
    """Return the number of days removed. Nothing is written if there is no duplicate."""
    year, month, day = event.split('_')
    path_country = os.path.join(DATA_FOLDER, country)
    path_year = os.path.join(path_country, EVENTS_FOLDER, year)
    files = [(os.path.join(path_year, month, day), f'{event}.json'), (path_year, f'{country}_{year}.json'),
             (path_country, f'{country}.json')]
    dict_event, dict_year, dict_country = [jsonFileToDict(*f) for f in files]

    days, new_day = {}, {}  # depth map -> day kept, old day number -> new day number
    for d in dict_event['day_by_day']:
        kept = days.setdefault(d['map'], {**d, 'day': len(days) + 1})
        if {**d, 'day': None} != {**kept, 'day': None}:
            raise ValueError(f'{d["map"]} appears twice with different data, nothing changed')
        new_day[d['day']] = kept['day']

    removed = len(dict_event['day_by_day']) - len(days)
    if removed == 0:
        return 0

    for path, file in files:
        shutil.copy(os.path.join(path, file), os.path.join(path, f'{file}.bak'))

    dict_event['day_by_day'] = list(days.values())
    dict_event['total_days_event'] = len(days)
    for key in ('peak_flood', 'peak_population', 'peak_economic'):
        if dict_event.get(key):
            dict_event[key]['day'] = new_day[dict_event[key]['day']]

    update_event_to_jsons(*[(*f, d) for f, d in zip(files, (dict_event, dict_year, dict_country))])
    return removed


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Remove the days counted twice in an event')
    parser.add_argument('country', help='Country code, e.g. moz')
    parser.add_argument('event', help='Event start date (YYYY_MM_DD)')
    args = parser.parse_args()
    print(f'{args.country} {args.event}: {remove_duplicate_days(args.country, args.event)} duplicate day(s) removed')
