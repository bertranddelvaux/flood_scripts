"""
Figures and tables for docs/jba_missing_data_dec2026.md: what the JBA server holds, what it has deleted, what ARC has
saved, and how many of the day-0 rasters contain a flood.

Inputs (validation/results/): jba_inventory.csv (scripts/jba_inventory.py), jba_inventory_2026-12-14.csv (the same, nine
days earlier), jba_missing_days_2026-01-12.json (generate_json_missing_data of utils/sftp.py, run on 12 Jan 2026) and
jba_day0_stats.csv (scripts/jba_day0_stats.py).
Outputs: docs/figures/jba_missing/*.png, and jba_missing_tables.md and jba_day_by_day.csv in validation/results/

Usage: python docs/build_jba_missing_data_figures.py
"""
import json
import os

import matplotlib
matplotlib.use('Agg')
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import Patch  # noqa: E402
import pandas as pd  # noqa: E402

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
RES = os.path.join(ROOT, 'validation', 'results')
OUT = os.path.join(ROOT, 'docs', 'figures', 'jba_missing')
NAMES = {'civ': "Côte d'Ivoire", 'gha': 'Ghana', 'mdg': 'Madagascar', 'moz': 'Mozambique', 'mwi': 'Malawi',
         'tgo': 'Togo'}
SNAPSHOT = pd.Timestamp('2026-01-12')
FLOOD, DRY, FF, GONE, NONE = '#184f95', '#9ec5f4', '#1baf7a', '#eb6834', '#efefef'
INK, INK2 = '#191919', '#666666'
STATUS = {'flood': (FLOOD, 'On JBA: flood'), 'dry': (DRY, 'On JBA: no flooded pixel'),
          'ff': (FF, 'No longer on JBA, copy saved'), 'gone': (GONE, 'Deleted by JBA in 2026, copy to be found'),
          'none': (NONE, 'No raster on JBA in Jan 2026 or later')}


def load() -> pd.DataFrame:
    inv = pd.read_csv(os.path.join(RES, 'jba_inventory.csv'), parse_dates=['date'])
    old = pd.read_csv(os.path.join(RES, 'jba_inventory_2026-12-14.csv'), parse_dates=['date'])
    stats = pd.read_csv(os.path.join(RES, 'jba_day0_stats.csv'), parse_dates=['date'])
    df = inv.merge(old[['country', 'date', 'raster_files', 'day0']], on=['country', 'date'], how='left',
                   suffixes=('', '_14dec'))
    df = df.merge(stats.drop(columns=['bytes', 'width', 'height', 'file']), on=['country', 'date'], how='left')
    with open(os.path.join(RES, 'jba_missing_days_2026-01-12.json')) as f:
        snap = json.load(f)['countries']
    df['folder_jan26'] = False
    for iso, rep in snap.items():
        missing = {pd.Timestamp(f'{y}-{m}-{d}') for y, v in rep['years'].items()
                   for m, w in v['months'].items() for d in w['days']}
        # the report starts at the first day on the server, which it does not record: only the days from its first
        # gap on are certain, and today's inventory covers the few before it
        k = (df.country == iso) & (df.date >= min(missing)) & (df.date < SNAPSHOT)
        df.loc[k, 'folder_jan26'] = ~df.loc[k, 'date'].isin(missing)
    df['deleted'] = (df.raster_files == 0) & (df.folder_jan26 | (df.raster_files_14dec > 0))
    df['flood'] = df.pixels.fillna(0) > 0
    df['status'] = 'none'
    df.loc[df.deleted, 'status'] = 'gone'
    df.loc[~df.day0 & df.source.notna(), 'status'] = 'ff'
    df.loc[df.day0, 'status'] = 'dry'
    df.loc[df.day0 & df.flood, 'status'] = 'flood'
    return df


def style(ax):
    for s in ax.spines.values():
        s.set_visible(False)
    ax.tick_params(length=0, colors=INK2, labelsize=8)


def fig_timeline(df):
    fig, ax = plt.subplots(figsize=(11, 4.3), dpi=180)
    for y, iso in enumerate(reversed(NAMES)):
        g = df[df.country == iso].sort_values('date')
        run = (g.status != g.status.shift()).cumsum()
        for _, r in g.groupby(run):
            ax.broken_barh([(mdates.date2num(r.date.iloc[0]), len(r))], (y - .36, .72), lw=0,
                           facecolors=STATUS[r.status.iloc[0]][0])
    ax.set_yticks(range(len(NAMES)), [NAMES[i] for i in reversed(NAMES)])
    ax.set_xlim(mdates.date2num(df.date.min()), mdates.date2num(df.date.max()) + 1)
    ax.xaxis.set_major_locator(mdates.MonthLocator(bymonth=[1, 7]))
    ax.xaxis.set_major_formatter(mdates.DateFormatter('%b %Y'))
    style(ax)
    ax.tick_params(axis='y', labelsize=9, colors=INK)
    ax.legend([Patch(color=c) for c, _ in STATUS.values()], [t for _, t in STATUS.values()], loc='upper center',
              bbox_to_anchor=(.5, -.09), ncol=3, frameon=False, fontsize=8, labelcolor=INK2)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, 'timeline.png'), facecolor='white')
    plt.close(fig)


def fig_monthly(df):
    w = df[df.day0 & (df.date >= '2025-01-01')].copy()
    w['month'] = w.date.dt.to_period('M').dt.to_timestamp()
    fig, axes = plt.subplots(2, 3, figsize=(11, 4.6), dpi=180, sharex=True, sharey=True)
    for ax, iso in zip(axes.flat, NAMES):
        g = w[w.country == iso].groupby('month').flood.agg(['sum', 'size'])
        x = mdates.date2num(g.index)
        ax.bar(x + 15, g['size'], width=24, color=DRY)
        ax.bar(x + 15, g['sum'], width=24, color=FLOOD)
        ax.set_title(f"{NAMES[iso]}: {g['sum'].sum()} flood days of {g['size'].sum()}", fontsize=9, color=INK, loc='left')
        ax.xaxis.set_major_locator(mdates.MonthLocator(bymonth=[1, 7]))
        ax.xaxis.set_major_formatter(mdates.DateFormatter('%b %y'))
        style(ax)
    axes[0, 0].set_ylabel('days', fontsize=8, color=INK2)
    axes[1, 0].set_ylabel('days', fontsize=8, color=INK2)
    fig.legend([Patch(color=FLOOD), Patch(color=DRY)], ['Raster with a flood', 'Raster without a flooded pixel'],
               loc='lower center', ncol=2, frameon=False, fontsize=8, labelcolor=INK2)
    fig.tight_layout(rect=(0, .05, 1, 1))
    fig.savefig(os.path.join(OUT, 'monthly.png'), facecolor='white')
    plt.close(fig)


def fig_area(df):
    w = df[df.day0 & df.flood & (df.date >= '2024-12-14')]
    fig, axes = plt.subplots(6, 1, figsize=(11, 6.4), dpi=180, sharex=True, sharey=True)
    for ax, iso in zip(axes, NAMES):
        g = w[w.country == iso]
        ax.vlines(g.date, .5, g.area_km2.clip(lower=.5), color=FLOOD, lw=1)
        ax.set_yscale('log')
        ax.set_ylim(.5, 5e4)
        ax.set_yticks([1, 100, 10000], ['1', '100', '10,000'])
        ax.minorticks_off()
        ax.grid(axis='y', color='#e6e6e6', lw=.6)
        ax.set_axisbelow(True)
        ax.set_title(NAMES[iso], fontsize=8.5, color=INK, loc='left', pad=2)
        style(ax)
    axes[0].set_xlim(pd.Timestamp('2024-12-14'), df.date.max())
    axes[-1].xaxis.set_major_locator(mdates.MonthLocator(bymonth=[1, 4, 7, 10]))
    axes[-1].xaxis.set_major_formatter(mdates.DateFormatter('%b %Y'))
    fig.supylabel('flooded area on day 0, km² (log scale)', fontsize=8, color=INK2)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, 'area.png'), facecolor='white')
    plt.close(fig)


def md(df: pd.DataFrame) -> str:
    head = '| ' + ' | '.join(df.columns) + ' |\n|' + '---|' * len(df.columns) + '\n'
    return head + ''.join('| ' + ' | '.join(str(v) for v in r) + ' |\n' for r in df.itertuples(index=False))


def tables(df) -> str:
    out = []
    df = df.assign(year=df.date.dt.year)
    rows = []
    for iso, n in NAMES.items():
        g = df[df.country == iso]
        rows.append({'Country': n, **{str(y): f'{int(h.day0.sum())} / {len(h)}' for y, h in g.groupby('year')},
                     'Total': int(g.day0.sum())})
    out += ['## Day-0 rasters on JBA per year', md(pd.DataFrame(rows))]
    rows = []
    for iso, n in [*NAMES.items(), (None, '**All**')]:
        g = df if iso is None else df[df.country == iso]
        s = g[g.day0]
        f = s[s.flood]
        rows.append({'Country': n, 'Rasters read': int(s.source.eq('jba').sum()), 'No flood': len(s) - len(f),
                     'Flood': len(f), 'Flood %': f'{100 * len(f) / len(s):.0f} %',
                     'Flood >= 0.2 m': int((f.pixels_20cm > 0).sum()), 'Median km2': f'{f.area_km2.median():,.1f}',
                     'Max km2': f'{f.area_km2.max():,.0f}', 'Day of max': f'{f.loc[f.area_km2.idxmax(), "date"]:%d %b %Y}',
                     'MB': f'{s.day0_bytes.sum() / 1e6:,.0f}'})
    out += ['## Null and non-null day-0 rasters', md(pd.DataFrame(rows))]
    rows = []
    for iso, n in [*NAMES.items(), (None, '**All**')]:
        g = df if iso is None else df[df.country == iso]
        gone = g[g.deleted]
        rows.append({'Country': n, 'Deleted days': len(gone), 'First': f'{gone.date.min():%d %b %Y}',
                     'Last': f'{gone.date.max():%d %b %Y}', 'saved from ff': int(gone.source.eq('ff').sum()),
                     'saved from jba': int(gone.source.eq('jba').sum()), 'no copy': int(gone.source.isna().sum()),
                     'ff copies, all periods': int((~g.day0 & g.source.eq('ff')).sum()),
                     'ever known': int((g.day0 | g.deleted | g.source.notna()).sum())})
    out += ['## Deleted since 12 Jan 2026', md(pd.DataFrame(rows))]
    s = df[df.day0].copy()
    s['Period'] = pd.cut(s.date, [pd.Timestamp('2021-01-01'), pd.Timestamp('2024-12-20'), pd.Timestamp('2025-12-31'),
                                  pd.Timestamp('2027-01-01')], labels=['before 21 Dec 2024', '21 Dec 2024 to 2025', '2026'])
    p = s.pivot_table(index='country', columns='Period', values='flood', aggfunc=['sum', 'size'], observed=False)
    out += ['## Flood days by period', p.to_string()]
    top = df[df.day0 & df.flood].sort_values('area_km2', ascending=False)
    top = pd.concat([top[top.country == i].head(3) for i in NAMES])
    out += ['## Largest days', md(top[['country', 'date', 'area_km2', 'pixels', 'max_depth_m']])]
    out += ['## Status counts', pd.crosstab(df.country, df.status).to_string()]
    chk = df[df.day0]
    out += ['## Checks', f'on JBA but not read locally: {int(chk.source.isna().sum())}',
            f'size says null but pixels: {int(((chk.day0_bytes < 3000) & chk.flood).sum())}, '
            f'size says flood but null: {int(((chk.day0_bytes >= 3000) & ~chk.flood).sum())}']
    imp = df[(df.impacts_files > 0)]
    out += ['## Impacts', pd.DataFrame({'impact days': imp.groupby('country').size(),
                                        'without raster folder': imp[imp.raster_files == 0].groupby('country').size(),
                                        'day0 without impacts': df[df.day0 & (df.impacts_files == 0)].groupby('country').size(),
                                        }).fillna(0).astype(int).to_string()]
    n = df[~df.day0 & (df.raster_files > 0)]
    out += ['## Day-0 missing but forecast folder there', n.groupby('date').country.agg(', '.join).to_string()]
    return '\n\n'.join(out)


def main():
    os.makedirs(OUT, exist_ok=True)
    df = load()
    fig_timeline(df)
    fig_monthly(df)
    fig_area(df)
    with open(os.path.join(RES, 'jba_missing_tables.md'), 'w') as f:
        f.write(tables(df))
    df[['country', 'date', 'status', 'deleted', 'day0', 'source', 'raster_files', 'leads_full', 'impacts_files', 'pixels',
        'pixels_20cm', 'area_km2', 'max_depth_m']].to_csv(os.path.join(RES, 'jba_day_by_day.csv'), index=False)
    print(f'Written {OUT}, {RES}/jba_missing_tables.md and jba_day_by_day.csv')


if __name__ == '__main__':
    main()
