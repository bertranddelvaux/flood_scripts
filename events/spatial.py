"""
Spatial grouping of the flooded cells of ONE country on ONE day.

All functions return an int32 label array: 0 = not flooded, 1..n = cluster id (consecutive).
Distances are expressed in grid cells (separation_deg / work_res_deg).
"""
import numpy as np
from scipy import ndimage

EIGHT = np.ones((3, 3), dtype=bool)


def relabel(labels: np.ndarray) -> np.ndarray:
    """Make labels consecutive (0 stays 0)."""
    out = np.zeros(labels.shape, dtype=np.int32)
    nz = labels != 0
    if nz.any():
        _, inv = np.unique(labels[nz], return_inverse=True)
        out[nz] = inv.astype(np.int32) + 1
    return out


def components(mask: np.ndarray) -> np.ndarray:
    """8-connected components."""
    lab, _ = ndimage.label(mask, structure=EIGHT)
    return lab.astype(np.int32)


def cluster_by_distance(mask: np.ndarray, sep_cells: float) -> np.ndarray:
    """
    Scenario B: single-linkage clustering. Two flooded cells belong to the same cluster if they are
    connected by a chain of flooded cells whose successive gaps are <= sep_cells.
    Implementation: grow every flooded cell by a disk of radius sep_cells/2 (Euclidean distance
    transform), label the grown zone, read the label back on the flooded cells.
    """
    if not mask.any():
        return np.zeros(mask.shape, dtype=np.int32)
    zone = ndimage.distance_transform_edt(~mask) <= sep_cells / 2.0
    lab, _ = ndimage.label(zone, structure=EIGHT)
    return relabel(np.where(mask, lab, 0))


def cluster_by_basin(mask: np.ndarray, basin_idx: np.ndarray) -> np.ndarray:
    """
    Scenario A: one cluster per basin. Flooded cells outside any basin polygon (coast, lakes) form
    their own 8-connected clusters.
    """
    out = np.zeros(mask.shape, dtype=np.int64)
    in_basin = mask & (basin_idx >= 0)
    out[in_basin] = basin_idx[in_basin].astype(np.int64) + 1
    orphan = components(mask & (basin_idx < 0))
    out[orphan > 0] = orphan[orphan > 0].astype(np.int64) + (int(basin_idx.max()) + 2)
    return relabel(out)


def cluster_basin_then_distance(mask: np.ndarray, basin_idx: np.ndarray, sep_cells: float) -> np.ndarray:
    """Scenario C: split by basin, then single-linkage within sep_cells inside each basin."""
    out = np.zeros(mask.shape, dtype=np.int64)
    pad = int(np.ceil(sep_cells)) + 2
    offset = 0
    for b in np.unique(basin_idx[mask]):
        sub = mask & (basin_idx == b)
        rows, cols = np.nonzero(sub)
        r0, r1 = max(rows.min() - pad, 0), min(rows.max() + pad + 1, mask.shape[0])
        c0, c1 = max(cols.min() - pad, 0), min(cols.max() + pad + 1, mask.shape[1])
        # cells outside any basin (b = -1) are grouped by distance only
        lab = cluster_by_distance(sub[r0:r1, c0:c1], sep_cells)
        view = out[r0:r1, c0:c1]
        view[lab > 0] = lab[lab > 0] + offset
        offset += int(lab.max())
    return relabel(out)


def cluster_by_rain(mask: np.ndarray, rain_labels: np.ndarray, sep_cells: float) -> np.ndarray:
    """
    Scenario D (phase 2): distance clusters (as B) are merged when they are covered by the same
    contiguous rain cell ("lit by the same rain").
    """
    lab = cluster_by_distance(mask, sep_cells)
    if rain_labels is None or lab.max() == 0:
        return lab
    parent = list(range(int(lab.max()) + 1))

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    both = (lab > 0) & (rain_labels > 0)
    pairs = np.unique(np.stack([rain_labels[both], lab[both]], axis=1), axis=0) if both.any() else []
    first_by_rain = {}
    for rain, comp in pairs:
        if rain in first_by_rain:
            a, b = find(first_by_rain[rain]), find(comp)
            if a != b:
                parent[b] = a
        else:
            first_by_rain[rain] = comp
    roots = np.array([find(i) for i in range(len(parent))], dtype=np.int32)
    return relabel(roots[lab])


def cluster(mask: np.ndarray, scenario: str, sep_cells: float, basin_idx: np.ndarray = None,
            rain_labels: np.ndarray = None, min_cells: int = 0) -> np.ndarray:
    """Dispatch to the scenario, then drop clusters smaller than min_cells."""
    if scenario in ('A', 'C') and basin_idx is None:
        raise ValueError(f'Scenario {scenario} needs a basin raster')
    if scenario == 'A':
        lab = cluster_by_basin(mask, basin_idx)
    elif scenario == 'B':
        lab = cluster_by_distance(mask, sep_cells)
    elif scenario == 'C':
        lab = cluster_basin_then_distance(mask, basin_idx, sep_cells)
    elif scenario == 'D':
        lab = cluster_by_rain(mask, rain_labels, sep_cells)
    else:
        raise ValueError(scenario)
    if min_cells > 1 and lab.max() > 0:
        sizes = np.bincount(lab.ravel())
        small = sizes < min_cells
        small[0] = False
        lab = relabel(np.where(small[lab], 0, lab))
    return lab
