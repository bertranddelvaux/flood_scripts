"""
Maps of the HydroBASINS levels 3 to 6 in Mozambique and Madagascar, to choose the basin level of the event definition.

Each basin is coloured by its place in the river system (from NEXT_DOWN): uphill, middle, downhill or independent.
Writes docs/figures/basins/*.png. Run from the repository root: python docs/build_basin_level_figures.py [view ...]
"""
import os
import sys

import geopandas as gpd
import matplotlib
matplotlib.use('Agg')
import matplotlib.patheffects as pe
import matplotlib.pyplot as plt
import numpy as np
from matplotlib.lines import Line2D
from matplotlib.patches import Patch
from shapely.geometry import Point

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from events.basins import hydrobasins_path  # noqa: E402

OUT = os.path.join('docs', 'figures', 'basins')
LEVELS = (3, 4, 5, 6)
INK, MUTED = '#191919', '#666666'
FILL = {'uphill': '#b6d5f8', 'middle': '#519ced', 'downhill': '#0f4a96', 'single': '#f6d9a8', 'coast': '#ecebe6'}
NAMES = {'uphill': 'Uphill: sends water to another basin, receives none',
         'middle': 'Middle: receives water and sends it on',
         'downhill': 'Downhill: receives water, then reaches the sea',
         'single': 'Independent: one whole river, no link',
         'coast': 'Independent: several small coastal rivers put together'}
# title, (west, south, east, north), rivers (a point inside the basin)
VIEWS = {
    'moz': ('moz', 'Mozambique', (29.2, -27.2, 41.2, -10.2),
            {'Zambezi': (33.3, -15.7), 'Limpopo': (32.3, -23.6), 'Save': (32.6, -21.2), 'Rovuma': (37.4, -12.2),
             'Lúrio': (38.2, -13.9), 'Incomati': (32.3, -25.2), 'Licungo': (36.9, -16.4), 'Buzi': (33.4, -20.0)}),
    'mdg': ('mdg', 'Madagascar', (42.9, -25.9, 50.8, -11.7),
            {'Betsiboka': (46.9, -17.6), 'Mangoky': (45.6, -21.7), 'Tsiribihina': (46.2, -19.8), 'Sofia': (48.2, -15.6),
             'Onilahy': (45.2, -23.5), 'Mangoro': (48.1, -19.6)}),
    'moz_south': ('moz', 'Southern Mozambique', (29.8, -27.0, 36.0, -19.0),
                  {'Limpopo': (32.3, -23.6), 'Save': (32.6, -21.2), 'Incomati': (32.3, -25.2), 'Buzi': (33.4, -20.0),
                   'Maputo': (31.9, -26.7)}),
    'moz_email': ('moz', 'Mozambique', (29.2, -27.2, 41.2, -10.2),
                  {'Zambezi': (33.3, -15.7), 'Limpopo': (32.3, -23.6), 'Save': (32.6, -21.2),
                   'Rovuma': (37.4, -12.2), 'Incomati': (32.3, -25.2)}),
}
SIMPLE = ('moz_email',)     # for emails: levels 4 to 6, only the links of the country's own basins, shorter text
plt.rcParams.update({'font.family': ['Helvetica Neue', 'Arial', 'DejaVu Sans'], 'font.size': 9, 'text.color': INK})


def load(level: int) -> gpd.GeoDataFrame:
    """Basins of Africa with their position; links are read on the whole continent, so a border never hides one."""
    g = gpd.read_file(hydrobasins_path(level)).set_index('HYBAS_ID', drop=False)
    sends, receives = g['NEXT_DOWN'] != 0, g['HYBAS_ID'].isin(g['NEXT_DOWN'])
    g['position'] = np.select([sends & ~receives, sends & receives, receives, g['COAST'] == 1],
                              ['uphill', 'middle', 'downhill', 'coast'], 'single')
    return g


def draw(name: str, basins: dict):
    iso, title, (west, south, east, north), rivers = VIEWS[name]
    country = gpd.read_file(f'countries/{iso}_adm_shapefile.zip').to_crs('EPSG:4326').dissolve()
    area = country.to_crs('ESRI:102022').geometry.iloc[0]
    aspect = 1 / np.cos(np.radians((north + south) / 2))
    w = 4.1
    simple = name in SIMPLE
    levels = LEVELS[1:] if simple else LEVELS
    n_col = len(levels)
    fig, axes = plt.subplots(1, n_col, figsize=(n_col * w, w * (north - south) / (east - west) * aspect + 1.5))
    for ax, level in zip(axes, levels):
        g = basins[level]
        v = g.cx[west:east, south:north]
        for pos, d in v.groupby('position'):
            d.plot(ax=ax, color=FILL[pos], edgecolor='white', linewidth=0.7, zorder=1)
            if pos == 'coast':
                d.plot(ax=ax, facecolor='none', edgecolor='#bdbcb6', hatch='///', linewidth=0, zorder=1.1)
        v.dissolve('MAIN_BAS').boundary.plot(ax=ax, color=INK, linewidth=1.1, zorder=3)
        country.boundary.plot(ax=ax, color='#ec4647', linewidth=1.3, zorder=4)
        # basins that really cover the country: more than 100 km2 inside it
        inside = v.to_crs('ESRI:102022')
        inside = v[(inside.geometry.intersection(area).area / 1e6 > 100).to_numpy()]
        senders = inside if simple else v
        for _, b in senders[senders['NEXT_DOWN'] != 0].iterrows():
            p, q = b.geometry.representative_point(), g.loc[b['NEXT_DOWN']].geometry.representative_point()
            ax.annotate('', (q.x, q.y), (p.x, p.y), zorder=5, annotation_clip=False,
                        arrowprops=dict(arrowstyle='-|>', mutation_scale=7, color=INK, lw=0.8, shrinkA=0, shrinkB=1,
                                        clip_on=True, clip_box=ax.bbox,
                                        path_effects=[pe.withStroke(linewidth=2.2, foreground='white')]))
        for river, (x, y) in rivers.items():
            ax.text(x, y, river, fontsize=11 if simple else 8, fontweight='bold', ha='center', va='center', zorder=7,
                    path_effects=[pe.withStroke(linewidth=2.6, foreground='white')])
        n = inside['position'].value_counts()
        linked = int(n.reindex(['uphill', 'middle', 'downhill']).sum())
        ax.set_title(f'Level {level}', loc='left', fontsize=13, fontweight='bold', pad=20)
        ax.text(0, 1.008, f'{len(inside)} basins' if simple else f'{len(inside)} basin{"s" if len(inside) > 1 else ""}: {linked} linked, {len(inside) - linked} independent · '
                          f'median {inside["SUB_AREA"].median():,.0f} km²',
                transform=ax.transAxes, fontsize=9, color=MUTED)
        print(name, level, len(inside), n.to_dict(), 'median km2', round(inside['SUB_AREA'].median()),
              'systems', inside['MAIN_BAS'].nunique(),
              {r: (g[g.contains(Point(p))].iloc[0][['position', 'SUB_AREA']].tolist()
                   + [int((inside['MAIN_BAS'] == g[g.contains(Point(p))].iloc[0]['MAIN_BAS']).sum())])
               for r, p in rivers.items()})
        ax.set_xlim(west, east), ax.set_ylim(south, north), ax.set_aspect(aspect)
        ax.set_xticks([]), ax.set_yticks([])
        for s in ax.spines.values():
            s.set_color('#d9d8d3')
    keys = [Patch(facecolor=FILL[k], edgecolor='#bdbcb6', hatch='///' if k == 'coast' else None, label=t)
            for k, t in NAMES.items()]
    keys += [Line2D([], [], color=INK, lw=0.9, marker='>', markersize=5, label='Arrow: where the water goes next'),
             Line2D([], [], color=INK, lw=1.4, label='Black line: limit of a river system'),
             Line2D([], [], color='#ec4647', lw=1.6, label='Red line: country')]
    fig.subplots_adjust(left=0.005, right=0.995, top=0.9, bottom=0.085, wspace=0.03)
    fig.suptitle(f'{title}: river basins at {"three" if simple else "four"} levels of detail ({levels[0]} = largest)', x=0.006, y=0.985, ha='left',
                 fontsize=15, fontweight='bold')
    fig.legend(handles=keys, loc='lower left', bbox_to_anchor=(0.0, 0.0), ncol=n_col, frameon=False,
               fontsize=8.6 if simple else 9.5)
    fig.savefig(os.path.join(OUT, f'levels_{name}.png'), dpi=150, facecolor='white')
    plt.close(fig)


if __name__ == '__main__':
    os.makedirs(OUT, exist_ok=True)
    all_basins = {level: load(level) for level in LEVELS}
    for view in sys.argv[1:] or VIEWS:
        draw(view, all_basins)
