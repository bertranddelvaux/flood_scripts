"""
Build docs/new_flood_event_definition.pdf (figures in docs/figures/).

    python docs/build_event_definition_pdf.py

Figures are produced by running the actual code of the events/ package (synthetic examples) and with real
data (country shapefiles, HydroBASINS, IBTrACS, CHIRPS v3), so they stay consistent with the implementation.
Requires matplotlib and reportlab (dev dependencies).
"""
import datetime as dt
import os
import sys

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
from matplotlib.colors import ListedColormap  # noqa: E402
from matplotlib.patches import FancyBboxPatch, Patch  # noqa: E402
from rasterio.transform import from_origin  # noqa: E402

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, ROOT)
os.chdir(ROOT)

from events import spatial  # noqa: E402
from events.basins import BasinRaster  # noqa: E402
from events.config import EventDefinitionConfig  # noqa: E402
from events.grid import CountryGrid  # noqa: E402
from events.tracker import EventTracker  # noqa: E402

FIG = os.path.join('docs', 'figures')
OUT = os.path.join('docs', 'new_flood_event_definition.pdf')
os.makedirs(FIG, exist_ok=True)

# reference categorical palette (fixed order) + text/surface tokens
SERIES = ['#2a78d6', '#eb6834', '#1baf7a', '#eda100', '#e87ba4', '#008300', '#6250d6', '#e34948']
INK, INK2, MUTED, SURFACE, GRID = '#0b0b0b', '#52514e', '#8a8984', '#fcfcfb', '#e4e3df'
plt.rcParams.update({'font.size': 9, 'axes.edgecolor': MUTED, 'axes.labelcolor': INK2, 'xtick.color': INK2,
                     'ytick.color': INK2, 'axes.spines.top': False, 'axes.spines.right': False,
                     'figure.facecolor': 'white', 'savefig.dpi': 200})

RES = 0.01


def synthetic_grid(width=3.0, height=2.0):
    shape = (int(height / RES), int(width / RES))
    return CountryGrid(iso='xxx', transform=from_origin(0, height, RES, RES), shape=shape,
                       country_mask=np.ones(shape, bool), res=RES)


def blob(grid, lon, lat, rx=0.06, ry=0.05):
    rows, cols = np.mgrid[0:grid.shape[0], 0:grid.shape[1]]
    x, y = grid.cell_centers(rows, cols)
    return ((x - lon) / rx) ** 2 + ((y - lat) / ry) ** 2 <= 1


def label_cmap(n):
    return ListedColormap(['#ffffff00'] + [SERIES[i % len(SERIES)] for i in range(n)])


# ----------------------------------------------------------------------------------------- figure 1: decision tree
def fig_decision_tree(path):
    fig, ax = plt.subplots(figsize=(7.2, 8.6))
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 118)
    ax.axis('off')

    def box(x, y, w, h, text, fc='#ffffff', ec=MUTED, bold=False, size=8.2):
        ax.add_patch(FancyBboxPatch((x - w / 2, y - h / 2), w, h, boxstyle='round,pad=0.4,rounding_size=1.5',
                                    fc=fc, ec=ec, lw=1.2))
        ax.text(x, y, text, ha='center', va='center', fontsize=size, color=INK, wrap=True,
                fontweight='bold' if bold else 'normal', linespacing=1.35)

    def diamond(x, y, w, h, text):
        ax.fill([x - w / 2, x, x + w / 2, x], [y, y + h / 2, y, y - h / 2], fc='#fff7e6', ec='#c98500', lw=1.2)
        ax.text(x, y, text, ha='center', va='center', fontsize=8, color=INK, linespacing=1.3)

    def arrow(x0, y0, x1, y1, text=None, side='right'):
        ax.annotate('', xy=(x1, y1), xytext=(x0, y0), arrowprops=dict(arrowstyle='-|>', color=INK2, lw=1.1))
        if text:
            ax.text((x0 + x1) / 2 + (1.5 if side == 'right' else -1.5), (y0 + y1) / 2, text, fontsize=8,
                    color=INK2, ha='left' if side == 'right' else 'right', va='center', fontweight='bold')

    box(50, 113, 62, 6, 'Every day t: JBA day-0 depth map (ensemble-agreed, ~30 m)\naggregated on a 0.01° grid', bold=True)
    arrow(50, 110, 50, 105.5)
    box(50, 102, 70, 6.5, '① COUNTRY SPLIT (mandatory) — clip to each country.\n'
        'Insurance pays per country: one event stream per country.', fc='#eef4fc', ec=SERIES[0], bold=True)
    arrow(50, 98.7, 50, 94.5)
    box(50, 91.5, 56, 5.5, 'Flooded cells = any non-null pixel (depth band ≥ 1)')
    arrow(50, 88.7, 50, 84.5)
    box(50, 81.5, 50, 5, '② Close open events not seen for > max_gap_days (1)')
    arrow(50, 79, 50, 75)
    diamond(50, 68, 64, 13, 'Tropical cyclone track within d_TC (0.25°)\nof flooded cells during the last n days (3)?')
    arrow(82, 68, 88, 68)
    ax.text(85, 70, 'yes', fontsize=8, color=INK2, ha='center', fontweight='bold')
    box(88.5, 45.5, 21, 34, 'TROPICAL\nCYCLONE CASE\n\nevent mask =\naccumulated\nswath (R34 wind\nradius, 150 km\nfallback; phase 2:\n+ rain profile)\n\n'
        'flooded cells in\nthe swath →\n<iso>_TC_<NAME>\n_<YYYYMMDD>', fc='#fdf0ea', ec=SERIES[1], size=7.0)
    ax.annotate('', xy=(88.5, 62.6), xytext=(88.5, 68), arrowprops=dict(arrowstyle='-|>', color=INK2, lw=1.1))
    arrow(50, 61.5, 50, 56.5, 'no / remaining cells', 'right')
    box(42, 49, 62, 13, '③ RAINFALL CASE — cluster the day\'s flooded cells\n'
        'A  same HydroBASINS basin (level 6, configurable)\n'
        'B  single linkage, gap ≤ 0.25°\n'
        'C  basin first, then 0.25° inside each basin  (default)\n'
        'D  same rain cell (CHIRPS) or ≤ 0.25°  (phase 2)', fc='#eafaf3', ec=SERIES[2], size=7.8)
    arrow(42, 42.5, 42, 37.5)
    diamond(42, 31, 66, 12.5, '④ Temporal continuity: cluster linked (same rule\nas the scenario) to an open event\'s footprint\nof the last max_gap_days + 1 days (t-1, t-2)?')
    arrow(42, 24.75, 42, 18.5, 'yes', 'right')
    arrow(9, 31, 9, 18.5)
    ax.plot([9, 9.1], [31, 31], color=INK2)
    ax.plot([9, 18.0], [31, 31], color=INK2, lw=1.1)
    ax.text(10.5, 33, 'no', fontsize=8, color=INK2, fontweight='bold')
    box(42, 13, 36, 10, 'CONTINUE the event\n(linked to several events → merge:\nTC event first, else the oldest ID)', size=7.8)
    box(9.5, 13, 17, 10, 'NEW event\n<iso>_<MAIN_BAS>\n_<YYYYMMDD>', size=7.8)
    ax.annotate('', xy=(60, 13), xytext=(88, 28.3), arrowprops=dict(arrowstyle='-|>', color=MUTED, lw=1, ls='--',
                                                                  connectionstyle='arc3,rad=-0.25'))
    ax.text(80, 22, 'TC events also\ncontinue / close\nwith rule ④', fontsize=7.2, color=INK2, ha='center')
    ax.text(50, 3, 'Daily outputs: event-label GeoTIFF (propagation), TC swath GeoTIFF, event JSON '
            '(MAIN_BAS, HYBAS_IDs, ADM1/ADM2, dates).', ha='center', fontsize=7.6, color=INK2)
    fig.savefig(path, bbox_inches='tight')
    plt.close(fig)


# ----------------------------------------------------------------------------------------- figure 2: scenarios
def scenario_example():
    g = synthetic_grid()
    rows, cols = np.mgrid[0:g.shape[0], 0:g.shape[1]]
    x, y = g.cell_centers(rows, cols)
    divide1 = 1.15 + 0.08 * np.sin(y * 4)               # wavy divide between basin 0 and 1
    idx = np.where(x < divide1, 0, np.where(y > 0.9 + 0.15 * np.sin(x * 2), 1, 2)).astype(np.int32)
    basins = BasinRaster(idx=idx, hybas_id=np.array([101, 102, 103]), main_bas=np.array([101, 102, 103]))
    flood = (blob(g, 0.98, 1.35) | blob(g, 1.30, 1.38)       # two floods 0.2° apart across the divide
             | blob(g, 2.05, 1.55) | blob(g, 2.75, 1.45)      # same basin, ~0.55° apart (sub-case)
             | blob(g, 0.45, 0.45, 0.08, 0.06)                 # isolated flood, basin 0
             | blob(g, 2.2, 0.45) | blob(g, 2.62, 0.35))      # basin 2, 0.3° apart
    rain = np.zeros(g.shape, np.int32)
    rain[(x > 1.8) & (y > 1.2)] = 1                           # one rain cell over the two NE floods
    rain[(x > 2.0) & (y < 0.7)] = 2
    rain[(x < 0.8) & (y < 0.8)] = 3
    return g, basins, flood, rain, x, y


def fig_scenarios(path):
    g, basins, flood, rain, x, y = scenario_example()
    sep = 0.25 / RES
    panels = [('Input: flooded cells + basins', None),
              ('A  basin', spatial.cluster(flood, 'A', sep, basins.idx)),
              ('B  0.25° separation', spatial.cluster(flood, 'B', sep)),
              ('C  basin, then 0.25°', spatial.cluster(flood, 'C', sep, basins.idx)),
              ('D  rain cell or 0.25° (phase 2)', spatial.cluster(flood, 'D', sep, rain_labels=rain))]
    fig, axes = plt.subplots(2, 3, figsize=(7.4, 3.9))
    extent = [0, 3, 0, 2]
    basin_bg = ListedColormap(['#f2f1ee', '#e7e6e1', '#dcdbd5'])
    for ax, (title, lab) in zip(axes.ravel(), panels):
        ax.imshow(basins.idx, cmap=basin_bg, extent=extent, interpolation='nearest')
        ax.contour(x, y, basins.idx, levels=[0.5, 1.5], colors=MUTED, linewidths=0.8, extent=extent, origin='upper')
        if lab is None:
            ax.imshow(np.where(flood, 1, 0), cmap=ListedColormap(['#ffffff00', INK]), extent=extent,
                      interpolation='nearest')
            if 'Input' in title:
                ax.contour(x, y, rain, levels=[0.5, 1.5, 2.5], colors=SERIES[0], linewidths=0.8, linestyles='--',
                           origin='upper')
            for t, (tx, ty) in {'basin 101': (0.25, 1.85), 'basin 102': (2.55, 1.85), 'basin 103': (2.55, 0.08)}.items():
                ax.text(tx, ty, t, fontsize=6.5, color=INK2)
            ax.text(1.55, 1.05, 'rain cells (D)', fontsize=6.3, color=SERIES[0])
        else:
            ax.imshow(lab, cmap=label_cmap(int(lab.max())), extent=extent, interpolation='nearest',
                      vmin=0, vmax=int(lab.max()))
            title += f' → {int(lab.max())} events'
        ax.set_title(title, fontsize=8, color=INK, loc='left')
        ax.set_xticks([]), ax.set_yticks([])
    ax = axes.ravel()[-1]
    ax.axis('off')
    ax.text(0, 0.98, 'Reading the panels\n\n'
            '• NW pair (0.2° apart, across a divide):\n   A, C split it; B, D keep it whole.\n'
            '• NE pair (same basin, 0.55° apart):\n   A, D keep it whole; B, C split it\n   (the "same river" sub-case).\n'
            '• SE pair (same basin, 0.3° apart):\n   A, D one event; B, C two.\n'
            '• A also merges the SW flood with the\n   NW-left one (same basin 101, 1° apart).\n'
            '• Colours = events (identity only).', va='top', fontsize=7.2, color=INK2, linespacing=1.35)
    fig.tight_layout()
    fig.savefig(path, bbox_inches='tight')
    plt.close(fig)


# ----------------------------------------------------------------------------------------- figure 3: temporal rule
def fig_temporal(path):
    g = synthetic_grid(1.6, 0.6)
    empty = np.zeros(g.shape, bool)
    a = blob(g, 0.4, 0.3, 0.08, 0.08)
    cases = [
        ('1-day gap → same event', [a, empty, a, a, empty]),
        ('2-day gap → closed, new event', [a, empty, empty, a, a]),
        ('migrating flood → same event', [blob(g, 0.25 + 0.2 * k, 0.3, 0.08, 0.08) for k in range(5)]),
        ('two floods grow and merge\n(keeps the oldest ID)',
         [blob(g, 0.3, 0.3, 0.07, 0.07), blob(g, 0.3, 0.3, 0.07, 0.07) | blob(g, 1.3, 0.3, 0.07, 0.07),
          blob(g, 0.4, 0.3, 0.18, 0.1) | blob(g, 1.2, 0.3, 0.18, 0.1),
          blob(g, 0.5, 0.3, 0.28, 0.12) | blob(g, 1.1, 0.3, 0.28, 0.12),
          blob(g, 0.8, 0.3, 0.55, 0.14)]),
    ]
    fig, axes = plt.subplots(len(cases), 5, figsize=(7.4, 3.4))
    d0 = dt.date(2025, 1, 1)
    for r, (title, masks) in enumerate(cases):
        tr = EventTracker(g, EventDefinitionConfig(scenario='B', tc_enabled=False))
        for k, m in enumerate(masks):
            out = tr.update(d0 + dt.timedelta(days=k), m)
            lab = out['labels']
            ax = axes[r, k]
            ax.set_facecolor('#f2f1ee')
            ax.imshow(lab, cmap=label_cmap(8), vmin=0, vmax=8, extent=[0, 1.6, 0, 0.6], interpolation='nearest')
            ax.set_xticks([]), ax.set_yticks([])
            for s in ax.spines.values():
                s.set_visible(True)
                s.set_color(GRID)
            names = ', '.join(e.split('_')[-1] if '_' in e else e for e in sorted({tr.resolve(i) for i in out['events']}))
            if not m.any():
                ax.text(0.8, 0.3, 'dry', ha='center', va='center', fontsize=7, color=MUTED)
            if r == 0:
                ax.set_title(f'day t{"+" + str(k) if k else ""}', fontsize=8, color=INK)
            if k == 0:
                ax.set_ylabel(title, fontsize=7.2, color=INK, rotation=0, ha='right', va='center', labelpad=4)
        n = len(tr.final_events())
        axes[r, 4].text(1.05, 0.5, f'{n} event{"s" if n > 1 else ""}', transform=axes[r, 4].transAxes, fontsize=8,
                        color=INK, va='center', fontweight='bold')
    fig.text(0.5, -0.01, 'Scenario B, max_gap_days = 1. Colours = event identity (output of events.tracker).',
             ha='center', fontsize=7.4, color=INK2)
    fig.tight_layout()
    fig.savefig(path, bbox_inches='tight')
    plt.close(fig)


# ----------------------------------------------------------------------------------------- figures 4-5: Freddy (real data)
def freddy_data():
    import geopandas as gpd
    from events.runner import get_grid, get_storms
    from events import tc as tcmod
    grids = {iso: get_grid(iso, RES) for iso in ('mwi', 'moz')}
    storm = next(s for s in get_storms('moz', dt.date(2023, 2, 1), dt.date(2023, 3, 31), RES) if s.name == 'FREDDY')
    gdfs = {iso: gpd.read_file(f'countries/{iso}_adm_shapefile.zip') for iso in grids}
    swaths = {}
    for iso, g in grids.items():
        radii = tcmod.storm_radii(storm, np.ones(len(storm.lat), bool), 150.0)
        swaths[iso] = tcmod.swath_mask(g, storm.lat, storm.lon, radii)
    return grids, storm, gdfs, swaths


def extent_of(g):
    minx, miny, maxx, maxy = g.bounds
    return [minx, maxx, miny, maxy]


def fig_freddy_split(path, data):
    grids, storm, gdfs, swaths = data
    reported = ['Balaka', 'Blantyre', 'Chikwawa', 'Chiradzulu', 'Machinga', 'Mangochi', 'Mulanje', 'Mwanza', 'Neno',
                'Nsanje', 'Phalombe', 'Thyolo', 'Zomba']
    fig, ax = plt.subplots(figsize=(8.6, 6.4))
    for i, iso in enumerate(('moz', 'mwi')):
        ax.imshow(np.where(swaths[iso], 1, 0), cmap=ListedColormap(['#ffffff00', SERIES[1] if iso == 'moz' else SERIES[0]]),
                  extent=extent_of(grids[iso]), alpha=0.35, interpolation='nearest', zorder=1)
    for iso, gdf in gdfs.items():
        gdf.boundary.plot(ax=ax, color='#bdbcb6', lw=0.3, zorder=2)
        gdf.dissolve().boundary.plot(ax=ax, color=INK2, lw=0.9, zorder=3)
    gdfs['mwi'][gdfs['mwi'].ADM2_NAME.isin(reported)].dissolve().boundary.plot(ax=ax, color=SERIES[6], lw=1.6, ls='--', zorder=4)
    # CHIRPS 2-day rain >= 100 mm over Malawi on 13 March 2023 (cached by events.rain)
    try:
        from events.rain import rain_accumulation
        g = grids['mwi']
        acc = rain_accumulation(g, dt.date(2023, 3, 13), 2)
        rows, cols = np.mgrid[0:g.shape[0], 0:g.shape[1]]
        xx, yy = g.cell_centers(rows, cols)
        ax.contour(xx, yy, np.where(g.country_mask, acc, 0), levels=[100], colors=SERIES[2], linewidths=1.3, zorder=5)
        rain_ok = True
    except Exception as e:  # network not available
        print('CHIRPS not available:', e)
        rain_ok = False
    sel = (storm.lon > 30) & (storm.lon < 42) & (storm.lat < -9) & (storm.lat > -27)
    ax.plot(storm.lon[sel], storm.lat[sel], color=INK, lw=1.4, zorder=6)
    for t, lo, la in zip(storm.times[sel], storm.lon[sel], storm.lat[sel]):
        ts = str(t)
        if ts.endswith('00:00:00') and ts[5:10] in ('02-24', '03-01', '03-06', '03-11', '03-13', '03-14'):
            ax.plot(lo, la, 'o', ms=4, color=INK, zorder=7)
            ax.text(lo + 0.15, la, ts[5:10], fontsize=7, color=INK, zorder=7)
    ax.set_xlim(30, 41.5)
    ax.set_ylim(-27, -9.3)
    ax.set_aspect('equal')
    ax.set_xticks([]), ax.set_yticks([])
    handles = [Patch(fc=SERIES[1], alpha=0.35, label='moz_TC_FREDDY_… mask (swath ∩ Mozambique)'),
               Patch(fc=SERIES[0], alpha=0.35, label='mwi_TC_FREDDY_… mask (swath ∩ Malawi): separate event'),
               plt.Line2D([], [], color=INK, lw=1.4, marker='o', ms=3, label='IBTrACS track (dates = 00 UTC)'),
               plt.Line2D([], [], color=SERIES[6], lw=1.6, ls='--', label='Malawi districts reported affected (DoDMA, 13)')]
    if rain_ok:
        handles.append(plt.Line2D([], [], color=SERIES[2], lw=1.3, label='CHIRPS v3 rain ≥ 100 mm, 12–13 Mar'))
    ax.set_xlabel(''), ax.set_ylabel('')
    ax.legend(handles=handles, loc='upper left', bbox_to_anchor=(1.01, 1.0), fontsize=7, frameon=False)
    ax.set_title('Cyclone Freddy (Feb–Mar 2023): one storm, one event per country', fontsize=9, color=INK, loc='left')
    fig.savefig(path, bbox_inches='tight')
    plt.close(fig)


def fig_freddy_time(path, data):
    """Accumulated, time-varying swath: day on which each cell first entered the TC event mask (Mozambique)."""
    from events import tc as tcmod
    grids, storm, gdfs, _ = data
    g = grids['moz']
    first = np.full(g.shape, np.nan)
    days = sorted({str(t)[:10] for t in storm.times})
    day_dates = [dt.date.fromisoformat(d) for d in days]
    for k, d in enumerate(day_dates):
        w = storm.window(d, 0)
        sw = tcmod.swath_mask(g, storm.lat[w], storm.lon[w], tcmod.storm_radii(storm, w, 150.0))
        first[np.isnan(first) & sw] = (d - dt.date(2023, 2, 20)).days
    fig, ax = plt.subplots(figsize=(5.6, 6.2))
    im = ax.imshow(first, cmap='Blues', extent=extent_of(g), interpolation='nearest', vmin=-5, vmax=25)
    gdfs['moz'].dissolve().boundary.plot(ax=ax, color=INK2, lw=0.9)
    gdfs['mwi'].dissolve().boundary.plot(ax=ax, color='#bdbcb6', lw=0.7)
    sel = (storm.lon > 30) & (storm.lon < 42) & (storm.lat < -9) & (storm.lat > -27)
    ax.plot(storm.lon[sel], storm.lat[sel], color=INK, lw=1.2)
    cb = fig.colorbar(im, ax=ax, shrink=0.6)
    ticks = [4, 9, 14, 19, 22]
    cb.set_ticks(ticks)
    cb.set_ticklabels([(dt.date(2023, 2, 20) + dt.timedelta(days=t)).strftime('%d %b') for t in ticks])
    cb.set_label('day the cell entered the TC mask', color=INK2)
    ax.set_xlim(30, 41.5)
    ax.set_ylim(-27, -10)
    ax.set_xticks([]), ax.set_yticks([])
    ax.set_xlabel(''), ax.set_ylabel('')
    ax.set_title('The TC mask grows with the track (Mozambique, 150 km fallback)', fontsize=9, color=INK, loc='left')
    fig.savefig(path, bbox_inches='tight')
    plt.close(fig)


# ----------------------------------------------------------------------------------------- figure 6: TC swath check
def tc_check_rows():
    import yaml
    from scripts.validate_events import tc_swath_check
    cases = yaml.safe_load(open('validation/field_events.yaml'))['cases']
    return [r for c in cases if c['reported'].get('storm') for r in tc_swath_check(c)]


def fig_tc_check(path, rows):
    cases = list(dict.fromkeys(r['case'] for r in rows))
    fbs = [0, 150, 300]
    labels = {0: 'R34 only', 150: 'R34, else 150 km', 300: 'R34, else 300 km'}
    fig, axes = plt.subplots(1, 2, figsize=(7.4, 2.9), sharey=False)
    w = 0.26
    for ax, metric in zip(axes, ('recall', 'precision')):
        for j, fb in enumerate(fbs):
            vals = [next((r[metric] for r in rows if r['case'] == c and r['fallback_km'] == fb), None) or 0 for c in cases]
            ax.bar(np.arange(len(cases)) + (j - 1) * w, vals, width=w - 0.03, color=SERIES[j], label=labels[fb])
        ax.set_xticks(np.arange(len(cases)))
        ax.set_xticklabels([c.replace('_', '\n') for c in cases], fontsize=7)
        ax.set_ylim(0, 1.05)
        ax.set_title(f'Area {metric} vs field reports', fontsize=8.5, color=INK, loc='left')
        ax.yaxis.grid(True, color=GRID, lw=0.6)
        ax.set_axisbelow(True)
    h, l = axes[0].get_legend_handles_labels()
    fig.legend(h, l, fontsize=7.5, frameon=False, loc='upper center', ncol=3, bbox_to_anchor=(0.5, 1.07))
    fig.text(0.5, -0.04, 'Swath of the whole storm life vs reported admin units (unit covered if ≥ 25 % of its cells in the swath). '
             'Precision is a lower bound where the field list is partial (freddy_moz, dikeledi_moz).',
             ha='center', fontsize=6.8, color=INK2, wrap=True)
    fig.tight_layout()
    fig.savefig(path, bbox_inches='tight')
    plt.close(fig)


# ----------------------------------------------------------------------------------------- PDF
def build_pdf(figs, tc_rows):
    from reportlab.lib import colors
    from reportlab.lib.enums import TA_LEFT
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.lib.units import cm
    from reportlab.pdfbase import pdfmetrics
    from reportlab.pdfbase.ttfonts import TTFont
    from reportlab.platypus import (Image, KeepTogether, PageBreak, Paragraph, SimpleDocTemplate, Spacer, Table,
                                    TableStyle)

    font_dir = os.path.join(matplotlib.get_data_path(), 'fonts', 'ttf')
    pdfmetrics.registerFont(TTFont('DejaVu', os.path.join(font_dir, 'DejaVuSans.ttf')))
    pdfmetrics.registerFont(TTFont('DejaVu-Bold', os.path.join(font_dir, 'DejaVuSans-Bold.ttf')))
    pdfmetrics.registerFont(TTFont('DejaVu-Oblique', os.path.join(font_dir, 'DejaVuSans-Oblique.ttf')))
    from reportlab.pdfbase.pdfmetrics import registerFontFamily
    registerFontFamily('DejaVu', normal='DejaVu', bold='DejaVu-Bold', italic='DejaVu-Oblique', boldItalic='DejaVu-Bold')

    ss = getSampleStyleSheet()
    body = ParagraphStyle('body', parent=ss['Normal'], fontName='DejaVu', fontSize=9, leading=12.6,
                          textColor=colors.HexColor(INK), alignment=TA_LEFT, spaceAfter=5)
    small = ParagraphStyle('small', parent=body, fontSize=7.6, leading=10, textColor=colors.HexColor(INK2))
    h1 = ParagraphStyle('h1', parent=body, fontName='DejaVu-Bold', fontSize=13.5, leading=17, spaceBefore=8, spaceAfter=6)
    h2 = ParagraphStyle('h2', parent=body, fontName='DejaVu-Bold', fontSize=10.5, leading=14, spaceBefore=8, spaceAfter=4)
    title = ParagraphStyle('title', parent=body, fontName='DejaVu-Bold', fontSize=19, leading=23, spaceAfter=4)
    cell = ParagraphStyle('cell', parent=body, fontSize=7.6, leading=9.6, spaceAfter=0)
    cellb = ParagraphStyle('cellb', parent=cell, fontName='DejaVu-Bold')

    def P(t, s=body):
        return Paragraph(t, s)

    def table(rows, widths, header=True):
        data = [[P(str(c), cellb if (header and i == 0) else cell) for c in r] for i, r in enumerate(rows)]
        t = Table(data, colWidths=[w * cm for w in widths], repeatRows=1 if header else 0)
        style = [('VALIGN', (0, 0), (-1, -1), 'TOP'), ('LINEBELOW', (0, 0), (-1, 0), 0.8, colors.HexColor(INK2)),
                 ('LINEBELOW', (0, 1), (-1, -1), 0.3, colors.HexColor(GRID)),
                 ('TOPPADDING', (0, 0), (-1, -1), 3), ('BOTTOMPADDING', (0, 0), (-1, -1), 3)]
        if header:
            style.append(('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#f2f1ee')))
        t.setStyle(TableStyle(style))
        return t

    def img(path, width_cm):
        from PIL import Image as PILImage
        w, h = PILImage.open(path).size
        return Image(path, width=width_cm * cm, height=width_cm * cm * h / w)

    def footer(canvas, doc):
        canvas.saveState()
        canvas.setFont('DejaVu', 7)
        canvas.setFillColor(colors.HexColor(MUTED))
        canvas.drawString(2 * cm, 1.2 * cm, 'ARC Flood Explorer — new flood event definition (draft for discussion)')
        canvas.drawRightString(19 * cm, 1.2 * cm, f'{doc.page}')
        canvas.restoreState()

    s = []
    s += [P('New flood event definition', title),
          P(f'ARC Flood Explorer · branch <i>feature/flood-event-definition</i> · {dt.date.today():%d %B %Y}', small),
          Spacer(1, 8)]
    s += [P('Why', h2),
          P('Today a flood event is <b>one per country</b>. It opens as soon as a single 30 m pixel anywhere in the country reaches '
            '0.20 m on the JBA nowcast, and closes after 4 consecutive dry days (see <i>docs/current_flood_event_definition.md</i>). '
            'Two unrelated floods at opposite ends of Mozambique are therefore one event, and a rainy season can become one long event. '
            'JBA groups floods through the lens of return periods. ARC goes its own way: an event should match <b>what people '
            'experienced on the ground</b>.'),
          P('The principles', h2),
          table([['#', 'Rule', 'Default'],
                 ['1', '<b>Country split first (mandatory)</b>. The insurance pays per country, so a flood in a basin shared by '
                       'Mozambique and Malawi gives one event in each country.', 'always'],
                 ['2', '<b>Trigger</b>: any non-null pixel (depth band ≥ 1) after ensemble agreement.', 'band ≥ 1'],
                 ['3', '<b>Tropical-cyclone case</b> (evaluated first): if a TC track passed near the flooded pixels in the last n days, '
                       'the flood belongs to the TC event, whose mask is the accumulated swath. It crosses basins.',
                  'd = 0.25°, n = 3 d'],
                 ['4', '<b>Rainfall case</b>: the remaining flooded pixels are grouped by a switchable scenario '
                       '(A basin / B 0.25° / C basin then 0.25° / D rain cell).', 'C'],
                 ['5', '<b>Temporal continuity</b>: at most a 1-day gap. A cluster continues an event if it is linked (same rule as the '
                       'scenario) to that event\'s footprint of day t-1 or t-2. Otherwise a new event opens.', 'max_gap_days = 1'],
                 ['6', '<b>Naming</b>: <font face="DejaVu">&lt;country&gt;_&lt;MAIN_BAS&gt;_&lt;YYYYMMDD&gt;</font> or '
                       '<font face="DejaVu">&lt;country&gt;_TC_&lt;NAME&gt;_&lt;YYYYMMDD&gt;</font>. The JSON also lists HYBAS_IDs and ADM1/ADM2.',
                  'e.g. moz_1060012690_20260112'],
                 ], [0.7, 12.3, 3.8]),
          Spacer(1, 6),
          P('A, B, C (and D in phase 2) run side by side with the legacy logic '
            '(<i>--event_definition</i> flag, output in <i>data_events_v2/</i>). They are then <b>A/B/C tested</b> against field '
            'reports of recent events (section 6) to pick the definition closest to reality.'),
          PageBreak()]
    s += [P('1. Decision tree', h1), img(figs['tree'], 15.2),
          P('Order of evaluation for each country and each day. The legacy pipeline is untouched; the new logic reads the same '
            'day-0 depth map.', small), PageBreak()]
    s += [P('2. Spatial rules — the four scenarios', h1),
          P('The same flood map is grouped in four ways. These panels are produced by running <i>events/spatial.py</i> on a '
            'synthetic example with three basins. Basins are HydroBASINS polygons (level 6 by default, configurable 1–12). '
            '0.25° is applied as <b>single linkage</b>: two flooded cells are in the same cluster if a chain of flooded cells with '
            'gaps ≤ 0.25° connects them.'),
          img(figs['scen'], 16.5),
          P('<b>Sub-case from the email</b> ("pixels further apart than 0.25° but in the same river/basin"): '
            'under C they stay separate events, and under A or D they are merged. This is exactly what the field validation decides. If '
            'C is too fragmenting, the options are a larger separation inside a basin, or D (same rain).', body),
          table([['Scenario', 'Same day: two flooded cells are in the same event if…', 'Next days: a cluster continues an event if…'],
                 ['A basin', 'they are in the same HydroBASINS polygon', 'it is in a basin the event occupied on t-1 or t-2'],
                 ['B 0.25°', 'a chain of gaps ≤ 0.25° links them', 'it lies ≤ 0.25° from the event footprint of t-1 or t-2'],
                 ['C basin + 0.25°', 'same basin AND chain of gaps ≤ 0.25° within that basin', 'same basin AND ≤ 0.25°'],
                 ['D rain (phase 2)', 'same contiguous rain cell (CHIRPS, ≥ 20 mm over 2 days) OR ≤ 0.25°', 'same rain cell OR ≤ 0.25°']],
                [3.0, 7.0, 6.8]),
          PageBreak()]
    s += [P('3. Temporal continuity', h1),
          P('"No more than 1 day gap, unless spatially connected" is implemented at <b>event level</b>. On day t a cluster '
            'continues an open event if it is linked to the event\'s footprint of day t-1 or t-2, so one dry day is bridged. An '
            'event not seen for 2 consecutive days is closed. Missing data days count as dry days. A cluster linked to '
            'several open events merges them: the TC event wins, otherwise the oldest ID. The merge is logged in the JSON.'),
          img(figs['time'], 16.5),
          P('Compared with legacy: legacy bridges up to 3 dry days for the whole country, with a 0.20 m trigger. The new rule '
            'bridges 1 dry day per event, with an any-pixel trigger.', small),
          PageBreak()]
    s += [P('4. Country split and the tropical-cyclone case', h1),
          P('Cyclone Freddy is the reference cross-border case. The storm made landfall in Mozambique on 24 February and again on '
            '11 March 2023, and its remnants flooded southern Malawi from 12 March. The track and the swath below are real '
            'IBTrACS data. The swath is the track buffered by the R34 wind radius, or 150 km where R34 is missing (over land). '
            'The swath is clipped per country, giving <b>moz_TC_FREDDY_…</b> and <b>mwi_TC_FREDDY_…</b>.'),
          img(figs['freddy'], 14.5), PageBreak(),
          P('The TC mask varies with time: each day the swath of the last n days is added to the event mask. Flooded cells '
            'inside the accumulated mask stay in the TC event after the storm has gone, as long as the event is not closed by the '
            'gap rule.'),
          img(figs['freddy_t'], 11.0),
          PageBreak()]
    s += [P('5. Outputs and visualisation', h1),
          table([['Output', 'Content', 'Use'],
                 ['data_events_v2/{A|B|C|D}/{iso}/{iso}_events.json', 'all events: id, kind (rain/tc), start, last_seen, end, '
                  'flooded days, storm, main_bas, hybas_ids (cell-days), ADM1/ADM2 (cell-days), peak, merges', 'Flood Explorer, validation'],
                 ['labels/{iso}_{YYYYMMDD}_labels.tif', 'event label of every flooded cell that day', 'flood propagation (time slider)'],
                 ['tc_swath/{iso}_{YYYYMMDD}_tc_swath.tif', 'accumulated TC masks', 'mask display'],
                 ['{event_id}/{event_id}_max_band.tif', 'max depth band over the event (0.01° grid)', 'event map'],
                 ['{event_id}/masks/{YYYYMMDD}.npy', 'daily cells of the event', 'reload, re-analysis']],
                [5.6, 7.2, 4.0]),
          Spacer(1, 6),
          P('<b>Propagation in the front end.</b> This is mostly a matter of displaying GeoTIFFs with a time dimension. The daily '
            'label rasters (and TC masks) can be published as a GeoServer <i>ImageMosaic</i> with a TIME dimension and a '
            'categorical style. The existing <i>GeoServerClient</i> handles uploads. The front end then animates with a date '
            'slider, colouring each event consistently (pixel value = event label, listed in the JSON).'),
          P('Parameters', h2),
          table([['Parameter', 'Default', 'Meaning'],
                 ['scenario', 'C', 'A / B / C / D'],
                 ['separation_deg', '0.25', 'max gap between flooded cells of one event (B, C, D)'],
                 ['hybas_level', '6', 'HydroBASINS level for A and C (moz: 211 basins / 53 MAIN_BAS at level 6)'],
                 ['max_gap_days', '1', 'dry days bridged by an event'],
                 ['trigger_band', '1', 'any non-null JBA pixel'],
                 ['work_res_deg', '0.01', 'working grid (~1.1 km); a cell is flooded if any 30 m pixel is'],
                 ['tc_distance_deg / tc_lookback_days', '0.25 / 3', 'TC "near" test'],
                 ['tc_fallback_radius_km', '150', 'swath radius when IBTrACS has no R34'],
                 ['rain_threshold_mm / rain_window_days', '20 / 2', 'rain cell definition (D)'],
                 ['min_event_cells', '0', 'optional noise filter (any-pixel trigger)']],
                [5.4, 2.4, 9.0]),
          PageBreak()]
    s += [P('6. Validation against the field (A/B/C testing)', h1),
          P('<i>validation/field_events.yaml</i> lists 12 recent events with their dates and the affected admin units as reported by '
            'OCHA/ReliefWeb, national disaster agencies (INGD, DoDMA, NADMO, BNGRC) and the media. '
            '<i>scripts/validate_events.py</i> replays each window under every scenario and scores it as follows:'),
          P('• the number of events matched vs reported (count error)<br/>'
            '• temporal IoU<br/>'
            '• admin-area recall and precision<br/>'
            '• for TC cases, whether the TC event carries the storm name<br/>'
            '• the number of unrelated "noise" events'),
          table([['Case', 'Country', 'Reported', 'What it tests'],
                 ['Freddy', 'MWI, MOZ', '24 Feb & 11 Mar 2023 landfalls; 13 southern MWI districts', 'TC override, cross-border split, 2 landfalls = 1 or 2 events?'],
                 ['Gamane', 'MDG', '27 Mar 2024; Sava, Diana, Analanjirofo, Sofia', 'TC over many small coastal basins'],
                 ['Chido / Dikeledi / Jude', 'MOZ', '15 Dec 2024 / 13 Jan 2025 / 10 Mar 2025', '3 distinct TC events on overlapping areas'],
                 ['Akosombo spillage', 'GHA', '15 Sep – 30 Oct 2023; Lower Volta districts', 'long single-basin event must not fragment'],
                 ['Southern MOZ floods', 'MOZ', 'Jan 2026; Limpopo, Incomati, Umbeluzi, Save, Buzi', 'key A vs B case: one disaster over many basins'],
                 ['Lomé', 'TGO', '22 & 25 May 2024', 'gap rule: 2 rain spikes 3 days apart, 1 episode in the field'],
                 ['Abidjan', 'CIV', 'June 2024 and late June 2026', 'small urban events: detected at all?'],
                 ['Ghana June 2026', 'GHA', 'Central Region 19–23 June, Accra 29 June', 'two nearby coastal episodes; same system as Abidjan']],
                [3.2, 1.7, 6.0, 5.9]),
          Spacer(1, 6)]
    if tc_rows:
        s += [P('First results, independent of the JBA rasters: does the TC mask cover the reported areas?', h2),
              img(figs['tc'], 16.5),
              P('<b>Reading.</b> Wind radii alone (R34) work for coastal landfalls (Chido, Dikeledi). They miss inland impacts '
                '(Freddy in Malawi: recall 0.15; Jude: 0.57), because R34 is not reported once the storm decays over land. A '
                '150 km fallback is the best compromise here (Gamane 1.0/1.0; Freddy-Malawi 0.77/0.77), while 300 km '
                'over-covers. CHIRPS rain over Malawi on 12–13 March 2023 (≥ 100 mm, figure in section 4) falls on 9 of the 13 '
                'districts reported by DoDMA. This supports building the TC mask from the <b>rain profile</b> as well '
                '(phase 2), as suggested in the email.', body)]
    s += [KeepTogether([P('Status', h2),
          P('The JBA-based scoring needs the historical day-0 rasters. Run <i>python scripts/validate_events.py --download</i> with '
            'the JBA SFTP credentials (JBA_USERNAME / JBA_PASSWORD) set. It writes <i>validation/results/validation_*.md</i>, with '
            'one row per case and scenario plus a per-scenario summary.', body)]),
          PageBreak()]
    s += [P('7. Open questions', h1),
          table([['Question', 'Proposal / how it is decided'],
                 ['Value of d_TC (0.125° / 0.25° …) and n (0–7 days)', 'Configurable. Tune on the TC cases. 0.25° is strict because flooding '
                  'is often far from the eye (Malawi/Freddy), so the swath, not the track, should carry the event.'],
                 ['Is one TC with two landfalls (Freddy, 24 Feb and 11 Mar) one event?', 'Currently 2 events if the gap > 1 day between '
                  'flooded days in the country; 1 if flooding persisted. To be checked with the JBA data; an option is "same storm ⇒ same event".'],
                 ['Same river but > 0.25° apart', 'A/D merge, C splits. Decided by validation (Akosombo, southern MOZ 2026).'],
                 ['HydroBASINS level', 'Default 6; validation can sweep 4–7.'],
                 ['Gap of 1 day vs urban pluvial episodes (Lomé: spikes 3 days apart)', 'Test max_gap_days = 1, 2, 3 per scenario.'],
                 ['Noise from the any-pixel trigger', 'Measure noise events; min_event_cells filter available if needed.'],
                 ['Rain data', 'CHIRPS v3 (implemented, ~3 weeks latency) for validation/historic; IMERG Early (≈4 h latency) for live runs.'],
                 ['Event "inverted date"', 'Implemented as YYYYMMDD of the start date in the country.']],
                [6.0, 10.8]),
          Spacer(1, 8),
          P('Sources for the validation cases are listed per case in <i>validation/field_events.yaml</i>. Data: HydroBASINS v1c '
            '(Lehner & Grill 2013), IBTrACS v04r01 (NOAA NCEI), CHIRPS v3.0 (UCSB CHC), JBA Flood Foresight.', small)]
    doc = SimpleDocTemplate(OUT, pagesize=A4, leftMargin=2 * cm, rightMargin=2 * cm, topMargin=1.8 * cm,
                            bottomMargin=1.8 * cm, title='New flood event definition', author='ARC')
    doc.build(s, onFirstPage=footer, onLaterPages=footer)
    return OUT


def main():
    figs = {k: os.path.join(FIG, f'{k}.png') for k in ('tree', 'scen', 'time', 'freddy', 'freddy_t', 'tc')}
    fig_decision_tree(figs['tree'])
    fig_scenarios(figs['scen'])
    fig_temporal(figs['time'])
    tc_rows = []
    try:
        data = freddy_data()
        fig_freddy_split(figs['freddy'], data)
        fig_freddy_time(figs['freddy_t'], data)
        tc_rows = tc_check_rows()
        fig_tc_check(figs['tc'], tc_rows)
    except Exception as e:
        print('Real-data figures skipped:', type(e).__name__, e)
        raise
    print('PDF:', build_pdf(figs, tc_rows))


if __name__ == '__main__':
    main()
