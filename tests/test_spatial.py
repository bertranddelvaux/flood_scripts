import numpy as np

from conftest import blob, two_basins
from events import spatial

SEP = 0.25 / 0.01   # 25 cells


def n_clusters(lab):
    return int(lab.max())


def gap_blobs(grid, gap_deg, half=0.02):
    """Two blobs whose closest cells are `gap_deg` apart (edge to edge)."""
    lon1 = 31.0
    lon2 = lon1 + 2 * half + gap_deg
    return blob(grid, lon1, -15.0, half) | blob(grid, lon2, -15.0, half)


# --------------------------------------------------------------------------- scenario B (distance)
def test_distance_close_blobs_merge(grid):
    assert n_clusters(spatial.cluster_by_distance(gap_blobs(grid, 0.20), SEP)) == 1


def test_distance_far_blobs_split(grid):
    assert n_clusters(spatial.cluster_by_distance(gap_blobs(grid, 0.30), SEP)) == 2


def test_distance_single_linkage_chain(grid):
    # three blobs 0.2 deg apart: A-B and B-C linked, A-C are 0.48 deg apart -> one cluster
    m = blob(grid, 31.0, -15.0) | blob(grid, 31.24, -15.0) | blob(grid, 31.48, -15.0)
    assert n_clusters(spatial.cluster_by_distance(m, SEP)) == 1


def test_distance_empty(grid):
    assert n_clusters(spatial.cluster_by_distance(np.zeros(grid.shape, bool), SEP)) == 0


# --------------------------------------------------------------------------- scenario A (basin)
def test_basin_split_across_divide_even_if_adjacent(grid):
    basins = two_basins(grid, 31.0)
    m = blob(grid, 30.97, -15.0) | blob(grid, 31.03, -15.0)   # touching each other across the divide
    assert n_clusters(spatial.cluster_by_basin(m, basins.idx)) == 2
    assert n_clusters(spatial.cluster_by_distance(m, SEP)) == 1


def test_basin_merges_far_blobs_in_same_basin(grid):
    basins = two_basins(grid, 32.5)
    m = blob(grid, 30.3, -15.0) | blob(grid, 32.2, -15.0)    # 1.9 deg apart, same basin
    assert n_clusters(spatial.cluster_by_basin(m, basins.idx)) == 1


# --------------------------------------------------------------------------- scenario C
def test_basin_then_distance(grid):
    basins = two_basins(grid, 31.0)
    # west basin: two blobs 0.5 deg apart -> 2 ; east basin: one blob touching the divide -> 1
    m = blob(grid, 30.2, -15.0) | blob(grid, 30.75, -15.0) | blob(grid, 31.03, -15.0)
    lab = spatial.cluster_basin_then_distance(m, basins.idx, SEP)
    assert n_clusters(lab) == 3
    # sub-case "same basin, > 0.25 deg": C keeps them separate (documented behaviour)
    r, c = grid.lonlat_to_rowcol([30.2, 30.75], [-15.0, -15.0])
    assert lab[r[0], c[0]] != lab[r[1], c[1]]


def test_min_cells_filter(grid):
    m = blob(grid, 31.0, -15.0, 0.02) | blob(grid, 32.0, -15.0, 0.0)  # second blob = 1 cell
    lab = spatial.cluster(m, 'B', SEP, min_cells=4)
    assert n_clusters(lab) == 1


# --------------------------------------------------------------------------- scenario D (rain)
def test_rain_links_far_blobs(grid):
    m = blob(grid, 30.5, -15.0) | blob(grid, 31.5, -15.0)          # 1 deg apart
    rain = np.zeros(grid.shape, np.int32)
    r0, c0 = grid.lonlat_to_rowcol(30.3, -14.8)
    r1, c1 = grid.lonlat_to_rowcol(31.7, -15.2)
    rain[r0:r1, c0:c1] = 7                                           # one rain cell over both
    assert n_clusters(spatial.cluster(m, 'B', SEP)) == 2
    assert n_clusters(spatial.cluster(m, 'D', SEP, rain_labels=rain)) == 1
    assert n_clusters(spatial.cluster(m, 'D', SEP, rain_labels=np.zeros_like(rain))) == 2
