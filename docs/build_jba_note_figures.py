"""
Figures of the two-page note docs/jba_missing_data_note_dec2026.typ, drawn at their printed size.

Usage: python docs/build_jba_note_figures.py && typst compile docs/jba_missing_data_note_dec2026.typ
"""
import os

from build_jba_missing_data_figures import NAMES, OUT, load, mdates, pd, plt
from matplotlib.patches import Patch

plt.rcParams.update({'font.family': 'Charter', 'font.size': 8.5, 'svg.fonttype': 'path'})
WIDTH = 6.7  # inches, the text width of the note
STATUS = {'flood': ('#1f3f66', 'flood'), 'dry': ('#a9c1da', 'no flood'), 'ff': ('#4f8f5b', 'deleted, copy recovered'),
          'gone': ('#d9804f', 'deleted in 2026, no copy yet'), 'none': ('#ececea', 'already absent in January 2026')}


def bare(ax):
    for s in ax.spines.values():
        s.set_visible(False)
    ax.tick_params(length=0, colors='#333333')


def timeline(df):
    fig, ax = plt.subplots(figsize=(WIDTH, 2.45))
    for y, iso in enumerate(reversed(NAMES)):
        g = df[df.country == iso].sort_values('date')
        for _, r in g.groupby((g.status != g.status.shift()).cumsum()):
            ax.broken_barh([(mdates.date2num(r.date.iloc[0]), len(r))], (y - .37, .74), lw=0,
                           facecolors=STATUS[r.status.iloc[0]][0])
    ax.set_yticks(range(len(NAMES)), [NAMES[i] for i in reversed(NAMES)])
    ax.set_xlim(mdates.date2num(df.date.min()), mdates.date2num(df.date.max()) + 1)
    ax.set_ylim(-.5, 5.5)
    years = pd.to_datetime([f'{y}-01-01' for y in range(2022, 2027)])
    ax.set_xticks(mdates.date2num(years), [str(d.year) for d in years], ha='left')
    bare(ax)
    ax.tick_params(axis='x', pad=1)
    fig.legend([Patch(color=c) for c, _ in STATUS.values()], [t for _, t in STATUS.values()], loc='lower center', ncol=5,
               frameon=False, fontsize=7.8, handlelength=1, handletextpad=.5, columnspacing=1.3)
    fig.tight_layout(pad=.2, rect=(0, .12, 1, 1))
    fig.savefig(os.path.join(OUT, 'note_timeline.svg'))


def area(df):
    fig, axes = plt.subplots(2, 1, figsize=(WIDTH, 2.3), sharex=True)
    for ax, iso, top in zip(axes, ('moz', 'mwi'), (25000, 2000)):
        g = df[(df.country == iso) & df.day0 & (df.date >= '2025-10-01')]
        ax.bar(g.date, g.area_km2.fillna(0), width=1, color=STATUS['flood'][0], lw=0)
        ax.set_ylim(0, top)
        ax.set_yticks([0, top // 2, top], ['0', f'{top // 2:,}', f'{top:,} km²'])
        ax.grid(axis='y', color='#e2e2e0', lw=.5)
        ax.set_axisbelow(True)
        ax.text(.005, .97, NAMES[iso], transform=ax.transAxes, va='top')
        bare(ax)
    axes[1].annotate('94 days in a row,\nMay to August', (pd.Timestamp('2026-06-25'), 400), xytext=(0, 9),
                     textcoords='offset points', ha='center', fontsize=8, color='#333333')
    axes[1].set_xlim(pd.Timestamp('2025-10-01'), pd.Timestamp('2026-12-23'))
    axes[1].xaxis.set_major_locator(mdates.MonthLocator(bymonth=[1, 4, 7, 10]))
    axes[1].xaxis.set_major_formatter(mdates.DateFormatter('%b %Y'))
    fig.tight_layout(pad=.2, h_pad=.8, rect=(0, 0, 1, .97))
    fig.savefig(os.path.join(OUT, 'note_area.svg'))


if __name__ == '__main__':
    data = load()
    timeline(data)
    area(data)
