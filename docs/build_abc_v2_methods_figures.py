"""
Sketches for the A/B/C v2 methods note (rules agreed on 17 Dec 2026).

Writes docs/figures/abc_v2_methods/rules.png and dry_middle.png.
Usage: .venv/bin/python docs/build_abc_v2_methods_figures.py
"""
import os

import matplotlib

matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, Rectangle

OUT = os.path.join(os.path.dirname(__file__), 'figures', 'abc_v2_methods')
COLORS = ['#2a6fdb', '#e07b39', '#3aa76d', '#b04ac9']
GREY = '#9aa0a6'

# toy river: three basins one above the other, uphill (0) -> downhill (2), plus basin 3 on another river
BASINS = {0: (0, 4, 4, 2), 1: (0, 2, 4, 2), 2: (0, 0, 4, 2), 3: (4, 0, 3, 6)}
FLOW = [(0, 1), (1, 2)]
# flooded patches: (x, y, w, h, basin)
PATCHES = [(0.6, 4.6, 1.0, 0.8, 0), (2.4, 2.5, 1.0, 0.9, 1), (3.3, 0.6, 0.7, 0.8, 2), (4.0, 0.7, 0.8, 0.7, 3)]


def draw_basins(ax, flooded_basins=None):
    for b, (x, y, w, h) in BASINS.items():
        face = '#f3f6fb' if flooded_basins is None or b in flooded_basins else '#fbfbfb'
        ax.add_patch(Rectangle((x, y), w, h, facecolor=face, edgecolor='#4a4a4a', lw=1.2))
        ax.text(x + 0.55, y + h - 0.3, f'basin {b + 1}', fontsize=7, color='#4a4a4a')
    for a, b in FLOW:
        xa, ya, _, _ = BASINS[a]
        ax.add_patch(FancyArrowPatch((xa + 0.3, ya + 0.35), (xa + 0.3, ya - 0.35), arrowstyle='-|>',
                                     mutation_scale=10, color='#4a4a4a'))
    ax.set_xlim(-0.2, 7.2)
    ax.set_ylim(-0.2, 6.4)
    ax.set_aspect('equal')
    ax.axis('off')


def draw_patches(ax, labels, patches=PATCHES):
    for (x, y, w, h, _), lab in zip(patches, labels):
        ax.add_patch(Rectangle((x, y), w, h, facecolor=COLORS[lab] if lab >= 0 else GREY, edgecolor='none', alpha=0.9))


def rules():
    # event label per patch under each rule (worked out by hand from the rule text)
    panels = [
        ('A, basins: same or directly linked\nflooded basins (cells may be far apart)', [0, 0, 0, 1]),
        ('A, cells: as A, basins, and the\nflooded cells must also touch', [0, 1, 2, 3]),
        ('B: closer than the maximum\ndistance, whatever the basin', [0, 1, 1, 1]),
        ('C: linked basins AND closer\nthan the maximum distance', [0, 1, 1, 2]),
    ]
    fig, axes = plt.subplots(1, 4, figsize=(12, 3.6))
    for ax, (title, labels) in zip(axes, panels):
        draw_basins(ax)
        draw_patches(ax, labels)
        ax.set_title(title, fontsize=8.5)
        if title.startswith(('B', 'C')):
            ax.plot([4.6, 5.8], [4.6, 4.6], color='black', lw=2)
            ax.text(5.2, 4.75, 'max. distance', ha='center', fontsize=7)
    fig.text(0.5, 0.02, 'Same colour = same event. Arrows: water flows from basin 1 to 2 to 3. Basin 4 is another river. '
             'Patches 3 and 4 touch across a basin limit; patches 2 and 3 are closer than the maximum distance.', ha='center', fontsize=8)
    fig.tight_layout(rect=(0, 0.05, 1, 1))
    fig.savefig(os.path.join(OUT, 'rules.png'), dpi=180)
    plt.close(fig)


def dry_middle():
    patches = [PATCHES[0], PATCHES[2]]
    fig, axes = plt.subplots(1, 2, figsize=(6.5, 3.6))
    draw_basins(axes[0], flooded_basins={0, 2})
    draw_patches(axes[0], [0, 1], patches)
    axes[0].set_title('Basin 2 dry: two events', fontsize=9)
    draw_basins(axes[1])
    draw_patches(axes[1], [0, 0, 0], [PATCHES[0], PATCHES[1], PATCHES[2]])
    axes[1].set_title('Basin 2 floods while both are open:\nthey merge into one event', fontsize=9)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, 'dry_middle.png'), dpi=180)
    plt.close(fig)


if __name__ == '__main__':
    os.makedirs(OUT, exist_ok=True)
    rules()
    dry_middle()
    print('written to', OUT)
