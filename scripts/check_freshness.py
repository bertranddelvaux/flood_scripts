"""
Check that the daily pipeline is up to date on ff.arc.int, from the latest_date.json of each country.

JBA delivers a day at about 11:20 UTC, so the server should have processed yesterday (UTC) at the latest.
A country whose latest date is older is LATE. A file that cannot be read is an ERROR, never up to date.
Days skipped for lack of JBA data ("missing_data") count as processed: the pipeline did run.

Exit code: 0 if every country is up to date, 1 otherwise.

Usage: python scripts/check_freshness.py [--history freshness.csv] [--notify]
"""
import argparse
import csv
import datetime as dt
import json
import os
import subprocess
import sys
import time
import urllib.request

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from constants.constants import LIST_COUNTRIES  # noqa: E402

URL = 'https://ff.arc.int/data'
FIELDS = ['checked_utc', 'country', 'status', 'latest_date', 'days_late', 'last_run', 'detail']


def fetch(country: str, attempts: int = 3, wait: float = 10) -> dict:
    """latest_date.json of a country. Tried again: the network may not be back yet when the Mac wakes up."""
    for left in reversed(range(attempts)):
        try:
            with urllib.request.urlopen(f'{URL}/{country}/latest_date.json', timeout=20) as r:
                return json.loads(r.read())
        except OSError:
            if not left:
                raise
            time.sleep(wait)


def last_processed(entries: list) -> dt.date:
    """Last day handled: the most recent date, plus the days skipped since then (listed first)."""
    for skipped, entry in enumerate(entries):
        if entry != 'missing_data':
            return dt.datetime.strptime(entry, '%Y_%m_%d').date() + dt.timedelta(days=skipped)
    raise ValueError('no date in latest_date')


def check(country: str, now: dt.datetime, get=fetch) -> dict:
    row = dict.fromkeys(FIELDS, '')
    row.update(checked_utc=now.strftime('%Y-%m-%d %H:%M'), country=country)
    try:
        data = get(country)
        latest = last_processed(data['latest_date'])
    except Exception as e:  # one unreadable country must not hide the others
        row.update(status='ERROR', detail=f'{type(e).__name__}: {e}')
        return row
    late = max(0, (now.date() - dt.timedelta(days=1) - latest).days)
    row.update(status='LATE' if late else 'OK', latest_date=latest.isoformat(), days_late=late,
               last_run=str(data.get('last_edited', ''))[:16])
    return row


def append_history(path: str, rows: list):
    new = not os.path.exists(path)
    with open(path, 'a', newline='') as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        if new:
            w.writeheader()
        w.writerows(rows)


def summary(bad: list) -> str:
    return ', '.join(f"{r['country']} {r['days_late']}d late" if r['status'] == 'LATE' else f"{r['country']} unreadable"
                     for r in bad)


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--history', help='CSV file that gets one row per country at each check')
    p.add_argument('--notify', action='store_true', help='macOS notification if a country is late or unreadable')
    args = p.parse_args()

    now = dt.datetime.now(dt.timezone.utc)
    rows = [check(c, now) for c in LIST_COUNTRIES]
    print(f"{now:%Y-%m-%d %H:%M} UTC, expected at least {now.date() - dt.timedelta(days=1)}")
    for r in rows:
        print(f"  {r['country']}  {r['status']:<5}  {r['latest_date'] or '-':<10}  "
              f"{r['days_late'] or 0} day(s) late  last run {r['last_run'] or '-'}  {r['detail']}".rstrip())
    if args.history:
        append_history(args.history, rows)
    bad = [r for r in rows if r['status'] != 'OK']
    if bad and args.notify:
        # the text is passed as an argument, never as AppleScript code
        subprocess.run(['osascript', '-e', 'on run argv', '-e',
                        'display notification (item 1 of argv) with title "FLE pipeline not up to date"',
                        '-e', 'end run', summary(bad)], check=False)
    return 1 if bad else 0


if __name__ == '__main__':
    sys.exit(main())
