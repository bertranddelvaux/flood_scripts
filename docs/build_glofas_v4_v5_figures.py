"""
Figures of docs/glofas_v4_v5_note_dec2026.typ, from the CSV files of scripts/glofas_v4_v5_compare.py --compare.

Usage: python docs/build_glofas_v4_v5_figures.py && typst compile docs/glofas_v4_v5_note_dec2026.typ
"""
import os

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, 'validation', 'results', 'glofas_v4_v5')
OUT = os.path.join(ROOT, 'docs', 'figures', 'glofas_v5')
WIDTH = 6.7  # inches, the text width of the note
V4, V5, INK = '#a9b4bf', '#1f5f99', '#333333'
COUNTRY = {'moz': 'Mozambique', 'mwi': 'Malawi', 'mdg': 'Madagascar', 'gha': 'Ghana', 'civ': "Côte d'Ivoire", 'tgo': 'Togo'}
# flooded area (km2) of the JBA maps near the Save, event moz 2026_12_24: share of the pixels north of 23°S
JBA_SAVE = {'2026-12-24': 0, '2026-12-25': 40, '2026-12-26': 33, '2026-12-27': 0}
plt.rcParams.update({'font.family': 'Charter', 'font.size': 8.5, 'svg.fonttype': 'path', 'text.color': INK,
                     'xtick.color': INK, 'ytick.color': INK})


def bare(ax):
    for s in ax.spines.values():
        s.set_visible(False)
    ax.tick_params(length=0)


def rivers():
    df = pd.read_csv(os.path.join(DATA, 'compare_rivers.csv')).groupby('river')[['v4', 'v5']].mean()
    df = df.sort_values('v4')
    fig, ax = plt.subplots(figsize=(WIDTH, 2.6))
    for y, (name, r) in enumerate(df.iterrows()):
        ax.plot([r.v4, r.v5], [y, y], color='#d5d9dd', lw=2.2, zorder=1, solid_capstyle='round')
        for v, c in ((r.v4, V4), (r.v5, V5)):
            ax.scatter(v, y, s=34, color=c, zorder=2, lw=0)
        ax.text(9000, y, f'× {r.v5 / r.v4:.1f}' if r.v5 >= r.v4 else f'÷ {r.v4 / r.v5:.1f}', va='center', ha='right')
    ax.set_yticks(range(len(df)), [f'{n[:-6]}, {COUNTRY[n[-4:-1]]}' for n in df.index])
    ax.set_xscale('log')
    ax.set_xlim(.8, 9500)
    ax.set_xticks([1, 10, 100, 1000], ['1', '10', '100', '1,000 m³/s'])
    ax.minorticks_off()
    ax.grid(axis='x', color='#e8e8e6', lw=.6)
    ax.set_axisbelow(True)
    bare(ax)
    fig.legend([plt.Line2D([], [], marker='o', ls='', color=c, ms=5.5) for c in (V4, V5)], ['GloFAS v4', 'GloFAS v5'],
               loc='upper left', ncol=2, frameon=False, handletextpad=.2, columnspacing=1.2)
    fig.tight_layout(pad=.2, rect=(0, 0, 1, .9))
    fig.savefig(os.path.join(OUT, 'rivers.svg'))


def save_tributary():
    df = pd.read_csv(os.path.join(DATA, 'compare_points.csv'))
    df = df[(df.point == 'Save tributary') & df.date.isin(JBA_SAVE)]
    fig, axes = plt.subplots(1, 2, figsize=(WIDTH, 1.35))
    x = range(len(df))
    axes[0].bar([i - .19 for i in x], df.v4, .36, color=V4, label='v4')
    axes[0].bar([i + .19 for i in x], df.v5, .36, color=V5, label='v5')
    axes[0].set_title('River flow in GloFAS, m³/s', fontsize=8.5, loc='left')
    axes[0].legend(frameon=False, loc='upper right', handlelength=1, handletextpad=.5)
    axes[1].bar(x, list(JBA_SAVE.values()), .5, color='#c9713c')
    axes[1].set_title('Flooded area on the JBA map, km²', fontsize=8.5, loc='left')
    for ax, vals, off in ((axes[0], df.v5, .19), (axes[1], JBA_SAVE.values(), 0)):
        for i, v in enumerate(vals):
            ax.text(i + off, v, f' {v:.0f}', ha='center', va='bottom', fontsize=8)
        ax.set_xticks(list(x), [f'{d[8:]} Dec' for d in df.date])
        ax.set_yticks([])
        ax.set_ylim(0, 56)
        bare(ax)
    fig.tight_layout(pad=.2, w_pad=2)
    fig.savefig(os.path.join(OUT, 'save_tributary.svg'))


if __name__ == '__main__':
    os.makedirs(OUT, exist_ok=True)
    rivers()
    save_tributary()
