"""
Maps, charts and tables of docs/abc_comparison_report_dec2026.md, from the output of scripts/compare_scenarios.py.

Writes docs/figures/abc/*.png and docs/figures/abc/tables/*.md (pasted in the report).
Run from the repository root: python docs/build_abc_report_figures.py [case ...]
"""
import os
import re
import sys

import geopandas as gpd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.colors import LinearSegmentedColormap, ListedColormap

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from events.basins import hydrobasins_path  # noqa: E402
from events.impacts import load_event_days  # noqa: E402
from events.runner import get_grid, get_storms  # noqa: E402
from events.tracker import to_date  # noqa: E402
from scripts.compare_scenarios import RESULTS, RUNS_ROOT, load_cases  # noqa: E402

OUT = os.path.join('docs', 'figures', 'abc')
TABLES = os.path.join(OUT, 'tables')
REPORT = os.path.join('docs', 'abc_comparison_report_dec2026.md')
INK, MUTED, LINE = '#191919', '#666666', '#d9d8d3'
SERIES = ['#257de0', '#f47230', '#00b894']          # validated for maps (three hues at most)
REST = '#8f8f8f'
SHOWN = {'A_L4': 'A · basin', 'B_0.25': 'B · distance', 'C_L4': 'C · basin + distance'}
SMALL = 0.003        # events under 0.3 % of the flooded cell-days are not numbered on the maps
DEPTH = LinearSegmentedColormap.from_list('depth', ['#cfe2f8', '#257de0', '#0b2f5c'])
plt.rcParams.update({'font.family': ['Helvetica Neue', 'Arial', 'DejaVu Sans'], 'font.size': 8, 'text.color': INK,
                     'axes.edgecolor': LINE, 'axes.labelcolor': MUTED, 'xtick.color': MUTED, 'ytick.color': MUTED,
                     'savefig.dpi': 200, 'figure.facecolor': 'white'})


def events_of(case: dict, run: str) -> tuple:
    folder = os.path.join(RUNS_ROOT, case['id'], run, run[0], case['country'])
    days, summ = load_event_days(folder, case['country'])
    order = sorted(days, key=lambda e: -sum(i.size for i in days[e].values()))
    return folder, {e: days[e] for e in order}, summ


def block_max(a: np.ndarray, k: int) -> np.ndarray:
    h, w = (int(np.ceil(s / k)) * k for s in a.shape)
    p = np.zeros((h, w), a.dtype)
    p[:a.shape[0], :a.shape[1]] = a
    return p.reshape(h // k, k, w // k, k).max(axis=(1, 3))


def case_maps(case: dict):
    iso, grid = case['country'], get_grid(case['country'], 0.01)
    admin = gpd.read_file(f'countries/{iso}_adm_shapefile.zip').to_crs('EPSG:4326')
    adm1 = admin.dissolve('ADM1_NAME')
    basins = gpd.read_file(hydrobasins_path(4), bbox=tuple(admin.total_bounds))
    data = {run: events_of(case, run) for run in SHOWN}
    folder, days, _ = data['B_0.25']
    cells = np.unique(np.concatenate([i for d in days.values() for i in d.values()]))
    r, c = np.unravel_index(cells, grid.shape)
    pad = max(15, int(0.06 * max(np.ptp(r), np.ptp(c))))
    r0, r1 = max(r.min() - pad, 0), min(r.max() + pad, grid.shape[0])
    c0, c1 = max(c.min() - pad, 0), min(c.max() + pad, grid.shape[1])
    tall, wide_ = max(r1 - r0, int(0.46 * (c1 - c0)), 200), max(c1 - c0, 200)     # some height and context around
    mid_r, mid_c = (r0 + r1) // 2, (c0 + c1) // 2
    r0, r1 = max(mid_r - tall // 2, 0), min(mid_r + tall // 2, grid.shape[0])
    c0, c1 = max(mid_c - wide_ // 2, 0), min(mid_c + wide_ // 2, grid.shape[1])
    west, north = grid.transform.c + c0 * grid.res, grid.transform.f - r0 * grid.res
    east, south = grid.transform.c + c1 * grid.res, grid.transform.f - r1 * grid.res
    ratio = (r1 - r0) / (c1 - c0)
    nrow, ncol = (1, 4) if ratio > 0.8 else (2, 2)
    width = 5.4 if ncol == 2 and ratio > 0.6 else 7.2       # squarer maps would fill the page
    wide = width / ncol
    k = max(1, int(round((c1 - c0) / (wide * 110))))       # cells per drawn pixel: thin floods stay visible
    fig, axes = plt.subplots(nrow, ncol, figsize=(width, nrow * (wide * ratio / np.cos(np.radians((north + south) / 2)) + 0.32) + 0.25), squeeze=False)
    axes = axes.ravel()
    storm = None
    if case['reported'].get('storm'):
        start, end = map(to_date, case['replay'])
        storm = next(s for s in get_storms(iso, start, end, 0.01) if s.name == case['reported']['storm'])

    def base(ax, title):
        ax.set_title(title, loc='left', fontsize=8.5, color=INK, pad=3)
        ax.set_xlim(west, east), ax.set_ylim(south, north)
        ax.set_xticks([]), ax.set_yticks([]), ax.set_aspect('equal')
        adm1.boundary.plot(ax=ax, color='#a9a8a3', linewidth=0.35, zorder=3)
        if storm is not None:
            ax.plot(storm.lon, storm.lat, color=INK, linewidth=0.9, linestyle=(0, (4, 2)), zorder=5)

    for ax, (run, title) in zip(axes, SHOWN.items()):
        _, days, _ = data[run]
        # 3 = first event, 2 = second, 1 = third, the rest below; drawn pixels keep the highest rank
        label = np.zeros(grid.shape[0] * grid.shape[1], np.uint8)
        for n, (e, d) in reversed(list(enumerate(days.items()))):
            label[np.unique(np.concatenate(list(d.values())))] = 4 - n if n < 3 else 1
        view = block_max(label.reshape(grid.shape)[r0:r1, c0:c1], k).astype(float)
        view[view == 0] = np.nan
        base(ax, f'{title}: {len(days)} event{"s" if len(days) > 1 else ""}')
        ext = (west, west + view.shape[1] * k * grid.res, north - view.shape[0] * k * grid.res, north)
        ax.imshow(view, extent=ext, cmap=ListedColormap([REST, SERIES[2], SERIES[1], SERIES[0]]), vmin=0.5, vmax=4.5,
                  interpolation='nearest', zorder=2)
        ax.set_xlim(west, east), ax.set_ylim(south, north)
        if run != 'B_0.25':
            basins.boundary.plot(ax=ax, color='#c9b98c', linewidth=0.5, zorder=1)
            ax.set_xlim(west, east), ax.set_ylim(south, north)
        total = sum(i.size for d in days.values() for i in d.values())
        for n, (e, d) in enumerate(list(days.items())[:3]):
            if sum(i.size for i in d.values()) < SMALL * total:
                continue
            rr, cc = np.unravel_index(np.unique(np.concatenate(list(d.values()))), grid.shape)
            j = np.argmin((rr - np.median(rr)) ** 2 + (cc - np.median(cc)) ** 2)
            x, y = grid.cell_centers(rr[j], cc[j])
            ax.annotate(str(n + 1), (x, y), xytext=(9, 7 if y < north - 0.06 * (north - south) else -9), textcoords='offset points', fontsize=7.5, fontweight='bold',
                        color=INK, zorder=7, ha='center', va='center',
                        bbox=dict(boxstyle='circle,pad=0.22', fc='white', ec=SERIES[n], lw=1.2),
                        arrowprops=dict(arrowstyle='-', color=INK, lw=0.5, shrinkA=0, shrinkB=0))

    ax = axes[3]
    depth = np.zeros(grid.shape[0] * grid.shape[1], np.uint8)
    for e in data['B_0.25'][1]:
        z = np.load(os.path.join(folder, e, 'maxband.npz'))
        depth[z['idx']] = np.maximum(depth[z['idx']], z['val'])
    view = block_max(depth.reshape(grid.shape)[r0:r1, c0:c1], k).astype(float)
    view[view == 0] = np.nan
    base(ax, 'Deepest flooding')
    im = ax.imshow((view - 1) * 0.05, extent=(west, west + view.shape[1] * k * grid.res,
                                             north - view.shape[0] * k * grid.res, north),
                   cmap=DEPTH, vmin=0, vmax=4, interpolation='nearest', zorder=2)
    ax.set_xlim(west, east), ax.set_ylim(south, north)
    cb = fig.colorbar(im, cax=ax.inset_axes([0.15, -0.055 / ratio ** 0.5, 0.7, 0.022 / ratio ** 0.5]),
                      orientation='horizontal', extend='max', ticks=[0, 2, 4])
    cb.ax.tick_params(labelsize=6.5, length=2), cb.outline.set_visible(False)
    cb.set_label('m, deepest pixel in each cell', fontsize=6.5, labelpad=1)
    for ax in axes:     # geopandas and imshow each set their own aspect: same one for all the panels
        ax.set_aspect(1 / np.cos(np.radians((north + south) / 2)))
    fig.subplots_adjust(left=0.005, right=0.995, top=0.95, bottom=0.03, wspace=0.04, hspace=0.1)
    fig.savefig(os.path.join(OUT, f'map_{case["id"]}.png'), bbox_inches='tight', pad_inches=0.03)
    plt.close(fig)


def number(v, money=False) -> str:
    if pd.isna(v):
        return 'no data'
    if money:
        return f'{v / 1e6:,.1f} M' if v >= 1e5 else f'{v / 1e3:,.0f} k' if v >= 500 else '0'
    return f'{v:,.0f}'


def case_table(case: dict, events: pd.DataFrame):
    top = 3
    lines = ['| Scenario | Event | Dates | Flooded days | Zone (km²) | People | Loss (US$) | Loss shared out |',
             '|---|---|---|---|---|---|---|---|']
    t = events[events['case'] == case['id']].copy()
    # no person counted, and districts absent from the population file: not known, rather than zero
    t.loc[(t['population'] == 0) & (t['no_population_data'] > 0.1), 'population'] = np.nan
    names = {**{k: v[0] for k, v in SHOWN.items()}, 'one_per_country': 'Control'}
    for run, short in names.items():
        s = t[t['run'] == run].sort_values('cell_days', ascending=False)
        keep = min(top, int((s['cell_days'] >= SMALL * s['cell_days'].sum()).sum()))
        for n, (_, e) in enumerate(s.head(keep).iterrows()):
            a, b = pd.Timestamp(e['start']), pd.Timestamp(e['last_day'])
            dates = (f'{a:%-d %b} – {b:%-d %b}' if a != b else f'{a:%-d %b}').replace(' ', '\u00a0')
            name = ' (cyclone)' if e['kind'] == 'tc' else ''
            lines.append(f'| {short if n == 0 else ""} | {n + 1}{name} | {dates} | {e["flooded_days"]} | '
                         f'{e["footprint_km2"]:,.0f} | {number(e["population"])} | {number(e["loss"], True)} | '
                         f'{e["split_loss"]:.0%} |')
        rest = s.iloc[keep:]
        if len(rest):
            lines.append(f'| | {len(rest)} other{"s" if len(rest) > 1 else ""} | | | {rest["footprint_km2"].max():,.0f} max | '
                         f'{number(rest["population"].max())}{" max" if rest["population"].notna().any() else ""} | '
                         f'{number(rest["loss"].max(), True)}{" max" if rest["loss"].notna().any() else ""} | |')
    with open(os.path.join(TABLES, f'{case["id"]}.md'), 'w') as f:
        f.write('\n'.join(lines) + '\n')


ORDER = ['A_L4', 'A_L5', 'A_L6', 'B_0.1', 'B_0.25', 'B_0.5', 'C_L4', 'C_L5', 'C_L6', 'one_per_country']
LABEL = {'A_L4': 'A, level 4', 'A_L5': 'A, level 5', 'A_L6': 'A, level 6', 'B_0.1': 'B, 0.1°', 'B_0.25': 'B, 0.25°',
         'B_0.5': 'B, 0.5°', 'C_L4': 'C, level 4', 'C_L5': 'C, level 5', 'C_L6': 'C, level 6',
         'one_per_country': 'Control: one per country'}


def score_chart(runs: pd.DataFrame):
    """River floods only: the only category where the choice changes the result."""
    m = runs[(runs['report_set'] == 'main') & (runs['category'] == 'river')].groupby('run')
    v = m[['field_f1', 'river_f1']].mean().loc[ORDER[::-1]]
    fig, ax = plt.subplots(figsize=(6.6, 3.0))
    y = np.arange(len(v))
    ax.hlines(y, v.min(axis=1), v.max(axis=1), color=LINE, linewidth=2, zorder=1)
    for col, colour, name, mark in (('field_f1', SERIES[0], 'One disaster as reported', 'o'),
                                    ('river_f1', SERIES[1], 'One event per river system', 'D')):
        ax.scatter(v[col], y, s=42, color=colour, marker=mark, edgecolor='white', linewidth=1.2, zorder=3, label=name)
    for i, (a, b) in enumerate(v.to_numpy()):
        lo, hi = min(a, b), max(a, b)
        ax.text(lo - 0.015, i, f'{lo:.2f}', ha='right', va='center', fontsize=7, color=MUTED)
        ax.text(hi + 0.015, i, f'{hi:.2f}', ha='left', va='center', fontsize=7, color=MUTED)
    ax.set_yticks(y), ax.set_yticklabels([LABEL[k] for k in v.index], color=INK)
    ax.set_xlim(0.4, 1.06), ax.tick_params(length=0), ax.grid(axis='x', color='#ecebe6', linewidth=0.6), ax.set_axisbelow(True)
    for s in ax.spines.values():
        s.set_visible(False)
    ax.set_xlabel('Balance score (1 = same grouping as the reference)')
    ax.legend(loc='lower left', bbox_to_anchor=(0, 1), ncol=2, frameon=False, fontsize=7.5, handletextpad=0.3)
    fig.savefig(os.path.join(OUT, 'scores_river.png'), bbox_inches='tight')
    plt.close(fig)


def joint_chart(case: dict):
    """Flooded cells per day, stacked by event, under A and B."""
    fig, axes = plt.subplots(1, 2, figsize=(7.2, 2.3), sharey=True)
    for ax, run in zip(axes, ('A_L4', 'B_0.25')):
        _, days, _ = events_of(case, run)
        start, end = map(to_date, case['replay'])
        dates = pd.date_range(start, end)
        total = np.zeros(len(dates))
        for n in range(4):
            group = list(days.values())[n:n + 1] if n < 3 else list(days.values())[3:]
            v = np.array([sum(d[t.date()].size for d in group if t.date() in d) for t in dates]) / 1e3
            if v.any():
                ax.bar(dates, v, bottom=total, width=0.86, color=SERIES[n] if n < 3 else REST, edgecolor='white',
                       linewidth=0.3, label=f'Event {n + 1}' if n < 3 else f'{len(group)} others')
            total += v
        ax.set_title(f'{SHOWN[run]}: {len(days)} events', loc='left', fontsize=8.5, pad=18)
        ax.xaxis.set_major_formatter(matplotlib.dates.DateFormatter('%-d %b'))
        ax.xaxis.set_major_locator(matplotlib.dates.DayLocator(interval=10))
        ax.tick_params(length=0), ax.grid(axis='y', color='#ecebe6', linewidth=0.6), ax.set_axisbelow(True)
        for s in ax.spines.values():
            s.set_visible(False)
        ax.legend(frameon=False, fontsize=7, loc='lower left', bbox_to_anchor=(-0.02, 0.98), ncol=4,
                  handlelength=1, handleheight=1, columnspacing=1)
    axes[0].set_ylabel('Flooded cells (thousands)')
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, f'joint_{case["id"]}.png'), bbox_inches='tight')
    plt.close(fig)


def score_tables(runs: pd.DataFrame):
    main = runs[runs['report_set'] == 'main']
    for name, g in (('all', main), *main.groupby('category')):
        m = g.groupby('run').mean(numeric_only=True).loc[ORDER]
        head = '| Rule | Events per case | Count error, as reported | Count error, river systems | Purity | Completeness | Balance, as reported |'
        lines = [head + (' Balance, river systems | Loss shared out |' if name != 'cyclone' else ' Loss shared out |')]
        lines.append('|---' * (lines[0].count('|') - 1) + '|')
        f = lambda x: '–' if pd.isna(x) else f'{x:.2f}'  # noqa: E731
        e = lambda x: '–' if pd.isna(x) else f'{x:.1f}'  # noqa: E731
        for run, s in m.iterrows():
            cells = [LABEL[run], e(s['n_events']), e(s['error_field']), e(s['error_river']), f(s['field_purity']),
                     f(s['field_completeness']), f(s['field_f1'])]
            cells += [f(s['river_f1'])] if name != 'cyclone' else []
            lines.append('| ' + ' | '.join(cells + [f'{s["split_loss"]:.0%}']) + ' |')
        with open(os.path.join(TABLES, f'scores_{name}.md'), 'w') as out:
            out.write('\n'.join(lines) + '\n')


def refresh_report():
    """Replace the content of the '<!-- table:NAME -->' ... '<!-- /table -->' blocks of the report."""
    def table(m):
        with open(os.path.join(TABLES, f'{m.group(1)}.md')) as f:
            return f'<!-- table:{m.group(1)} -->\n\n{f.read()}\n<!-- /table -->'
    with open(REPORT) as f:
        text = f.read()
    with open(REPORT, 'w') as f:
        f.write(re.sub(r'<!-- table:(\w+) -->.*?<!-- /table -->', table, text, flags=re.S))


def main():
    os.makedirs(TABLES, exist_ok=True)
    runs = pd.read_csv(os.path.join(RESULTS, 'runs.csv'))
    events = pd.read_csv(os.path.join(RESULTS, 'events.csv'))
    cases = {c['id']: c for c in load_cases()}
    for cid, case in cases.items():
        if len(sys.argv) > 1 and cid not in sys.argv[1:]:
            continue
        print(cid, flush=True)
        case_maps(case)
        case_table(case, events)
    joint_chart(cases['south_moz_2026'])
    score_chart(runs)
    score_tables(runs)
    refresh_report()


if __name__ == '__main__':
    main()
