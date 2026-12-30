"""
Space taken by the flood data on ff.arc.int, per kind of file and country, and size of the country event files in the
old and the compact form. Read only: folder sizes come from the server's listings (rounded to about 1%), only the six
country JSON files are downloaded.

Usage: .venv/bin/python scripts/storage_footprint.py [--csv files.csv]
"""
import argparse
import csv
import gzip
import json
import os
import re
import sys
import urllib.request
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from constants.constants import LIST_COUNTRIES  # noqa: E402
from utils.event_compact import compact, expand  # noqa: E402

URL = 'https://ff.arc.int/data/'
ENTRY = re.compile(r'<a href="([^"?/][^"]*)">[^<]*</a>\s*(?:</td><td[^>]*>)?\s*\d{4}-\d\d-\d\d \d\d:\d\d\s*'
                   r'(?:</td><td[^>]*>)?\s*([\d.]+[KMG]?|-)')
UNITS = {'K': 1 << 10, 'M': 1 << 20, 'G': 1 << 30}
OLD_FOLDERS = ('2d', '3d', 'prod', 'old')  # tests of 2023, not read by the app


def parse_listing(html: str) -> list:
    """[(name, bytes)] of an Apache folder listing; folders end with '/' and have 0 bytes."""
    return [(n, 0 if s == '-' else int(float(s[:-1]) * UNITS[s[-1]] if s[-1] in UNITS else float(s)))
            for n, s in ENTRY.findall(html)]


def kind(path: str) -> str:
    """Group of a file, from its path under data/."""
    parts, ext = path.split('/'), path.rsplit('.', 1)[-1]
    if parts[1] in OLD_FOLDERS:
        return 'old test folders'
    if ext == 'tif':
        return 'depth maps' if 'depth' in parts[-1] else 'other rasters'
    return {'geojson': 'impact GeoJSON', 'csv': 'impact CSV', 'json': 'JSON'}.get(ext, 'other')


def get(path: str) -> bytes:
    with urllib.request.urlopen(URL + path, timeout=60) as r:
        return r.read()


def crawl(countries: list) -> list:
    todo, files = [f'{c}/' for c in countries], []
    with ThreadPoolExecutor(4) as ex:
        while todo:
            found = [(u + n, s) for u, html in zip(todo, ex.map(get, todo)) for n, s in parse_listing(html.decode())]
            todo = [p for p, _ in found if p.endswith('/')]
            files += [(p, s) for p, s in found if not p.endswith('/')]
    return files


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--csv', help='save the list of files here')
    a = p.parse_args()
    files = crawl(LIST_COUNTRIES)
    if a.csv:
        with open(a.csv, 'w', newline='') as f:
            csv.writer(f).writerows([('path', 'bytes'), *files])
    size, count = defaultdict(Counter), Counter()
    for path, b in files:
        size[kind(path)][path[:3]] += b
        count[kind(path)] += 1
    print(f'{"MB":18}{"files":>7}' + ''.join(f'{c:>8}' for c in LIST_COUNTRIES) + f'{"total":>9}')
    for k in sorted(size, key=lambda k: -sum(size[k].values())):
        print(f'{k:18}{count[k]:7}' + ''.join(f'{size[k][c] / 1e6:8.0f}' for c in LIST_COUNTRIES)
              + f'{sum(size[k].values()) / 1e6:9.0f}')
    print(f'{"total":18}{len(files):7}' + ''.join(f'{sum(s[c] for s in size.values()) / 1e6:8.0f}' for c in LIST_COUNTRIES)
          + f'{sum(b for _, b in files) / 1e6:9.0f}')

    print('\nCountry event files, MB:  as stored   gzip   compact   compact + gzip')
    total = [0] * 4
    for c in LIST_COUNTRIES:
        raw = get(f'{c}/{c}.json')
        old = expand(json.loads(raw))
        small = json.dumps(compact(old), separators=(',', ':'), ensure_ascii=False).encode()
        assert json.dumps(expand(json.loads(small))) == json.dumps(old), f'{c}: the compact form loses data'
        row = [len(raw), len(gzip.compress(raw, 6)), len(small), len(gzip.compress(small, 6))]
        total = [t + r for t, r in zip(total, row)]
        print(f'{c:24}' + ''.join(f'{x / 1e6:10.3f}' for x in row))
    print(f'{"total":24}' + ''.join(f'{x / 1e6:10.3f}' for x in total))


if __name__ == '__main__':
    main()
