"""
Figure for docs/jba_data_availability_dec2026.md: day-0 JBA raster availability per country, against the
GloFAS v4 public forecast archive and the field-event validation windows.

Input: validation/results/jba_inventory.csv (scripts/jba_inventory.py). Output: docs/figures/jba_availability.png
Usage: python docs/build_data_gap_figure.py
"""
import csv
import datetime as dt
import os

import matplotlib
matplotlib.use('Agg')
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import Rectangle  # noqa: E402
import yaml  # noqa: E402

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
INVENTORY = os.path.join(ROOT, 'validation', 'results', 'jba_inventory.csv')
CASES = os.path.join(ROOT, 'validation', 'field_events.yaml')
OUT = os.path.join(ROOT, 'docs', 'figures', 'jba_availability.png')

GLOFAS_V4_START = dt.date(2023, 7, 26)   # first day of the public GloFAS v4 forecast archive (EWDS catalogue)
START = dt.date(2022, 1, 1)

# reference palette (dataviz skill): slot 1 blue = JBA, slot 2 orange = GloFAS; gray = missing
BLUE, ORANGE, MISSING = '#257de0', '#f47230', '#efefef'
INK, INK2 = '#191919', '#666666'
NAMES = {'civ': "Côte d'Ivoire", 'gha': 'Ghana', 'mdg': 'Madagascar', 'moz': 'Mozambique', 'mwi': 'Malawi',
         'tgo': 'Togo'}


def _num(d: dt.date) -> float:
    return float(mdates.date2num(d))


def runs(dates: list[dt.date]) -> list[tuple[dt.date, int]]:
    """Consecutive-day runs as (start, length) for broken_barh."""
    out = []
    for d in sorted(dates):
        if out and (d - out[-1][0]).days == out[-1][1]:
            out[-1] = (out[-1][0], out[-1][1] + 1)
        else:
            out.append((d, 1))
    return out


def main():
    ok = {}
    end = START
    with open(INVENTORY) as f:
        for r in csv.DictReader(f):
            d = dt.date.fromisoformat(r['date'])
            end = max(end, d)
            if r['day0'] == 'True' and d >= START:
                ok.setdefault(r['country'], []).append(d)
    countries = sorted(NAMES)
    with open(CASES) as f:
        cases = yaml.safe_load(f)['cases']

    fig, ax = plt.subplots(figsize=(11, 4.2), dpi=180)
    total = (end - START).days + 1
    rows = ['glofas'] + countries
    for i, key in enumerate(rows):
        y = len(rows) - 1 - i
        ax.broken_barh([(_num(START), total)], (y - 0.32, 0.64), facecolors=MISSING)
        if key == 'glofas':
            spans = [(GLOFAS_V4_START, (end - GLOFAS_V4_START).days + 1)]
            color = ORANGE
        else:
            spans = runs(ok.get(key, []))
            color = BLUE
        ax.broken_barh([(_num(s), n) for s, n in spans], (y - 0.32, 0.64), facecolors=color)
        if key == 'glofas':
            # GloFAS v3.1 ran operationally before v4, but is no longer in the public archive: not "no data"
            ax.text(_num(START) + (GLOFAS_V4_START - START).days / 2, y,
                    'v3.1 period: not in the public archive, not checked', ha='center', va='center',
                    fontsize=7.5, color=INK2)
        else:
            for c in cases:
                if c['country'] != key:
                    continue
                a, b = (dt.date.fromisoformat(str(x)) for x in c['replay'])
                ax.add_patch(Rectangle((_num(a), y - 0.42), (b - a).days + 1, 0.84,
                                           fill=False, edgecolor=INK, linewidth=1.0))
    ax.set_yticks(range(len(rows)))
    ax.set_yticklabels([NAMES.get(k, 'GloFAS v4 (public archive)') for k in reversed(rows)], color=INK, fontsize=9)
    ax.xaxis.set_major_locator(mdates.MonthLocator(bymonth=[1, 7]))
    ax.xaxis.set_major_formatter(mdates.DateFormatter('%b %Y'))
    ax.tick_params(axis='x', colors=INK2, labelsize=8)
    ax.set_xlim(_num(START), _num(end) + 1)
    for s in ax.spines.values():
        s.set_visible(False)
    ax.tick_params(axis='y', length=0)
    handles = [Rectangle((0, 0), 1, 1, color=BLUE), Rectangle((0, 0), 1, 1, color=ORANGE),
               Rectangle((0, 0), 1, 1, color=MISSING),
               Rectangle((0, 0), 1, 1, fill=False, edgecolor=INK)]
    ax.legend(handles, ['JBA day-0 raster on the SFTP', 'GloFAS v4 forecast available', 'No data',
                        'Validation case window'],
              loc='upper center', bbox_to_anchor=(0.5, -0.12), ncol=4, frameon=False, fontsize=8,
              labelcolor=INK2)
    ax.set_title(f'JBA Flood Foresight archive vs GloFAS, {START:%b %Y} – {end:%d %b %Y}', color=INK,
                 fontsize=10, loc='left')
    fig.tight_layout()
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    fig.savefig(OUT, facecolor='white')
    print(f'Written {OUT}')


if __name__ == '__main__':
    main()
