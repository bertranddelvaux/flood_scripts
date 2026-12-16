"""
Two-sided scores of an event definition against a reference grouping of the same flooded cells.

B-cubed scores, weighted by flooded cell-days:
    purity        for an average flooded cell, share of its event that belongs to the same real flood
                  (falls when distinct floods are merged)
    completeness  for an average flooded cell, share of its real flood that is in the same event
                  (falls when one flood is split)
The event count alone rewards merging: one event per country would be perfect whenever one disaster is reported.
"""
import datetime as dt

import numpy as np

OTHER = -1   # flooded, but not part of a flood described by the field


def flatten(event_days: dict) -> tuple:
    """(event number, date ordinal, cell index), one entry per flooded cell-day."""
    ev, day, idx = [], [], []
    for k, days in enumerate(event_days.values()):
        for d, i in days.items():
            ev.append(np.full(i.size, k)), day.append(np.full(i.size, d.toordinal())), idx.append(i)
    if not ev:
        return tuple(np.zeros(0, np.int64) for _ in range(3))
    return tuple(np.concatenate(x) for x in (ev, day, idx))


def bcubed(event: np.ndarray, truth: np.ndarray, other_is_wrong: bool = True) -> dict:
    """
    :param truth: real flood of each cell-day, OTHER when the field describes none
    :param other_is_wrong: OTHER cells in an event lower its purity. False when the reported areas are incomplete
    """
    known = truth != OTHER
    if not known.any():
        return {'purity': np.nan, 'completeness': np.nan, 'f1': np.nan}
    if not other_is_wrong:
        event, truth, known = event[known], truth[known], known[known]
    _, e = np.unique(event, return_inverse=True)
    _, t = np.unique(truth[known], return_inverse=True)
    size_event = np.bincount(e)
    pairs, n = np.unique(np.stack([e[known], t]), axis=1, return_counts=True)
    size_truth = np.bincount(t)
    total = known.sum()
    purity = float((n * n / size_event[pairs[0]]).sum() / total)
    completeness = float((n * n / size_truth[pairs[1]]).sum() / total)
    return {'purity': purity, 'completeness': completeness, 'f1': 2 * purity * completeness / (purity + completeness)}


def field_truth(day: np.ndarray, idx: np.ndarray, episodes: list, area_idx: np.ndarray, names: list,
                tolerance_days: int = 3) -> np.ndarray:
    """
    Real flood of each cell-day: the reported episode whose areas and dates (+/- tolerance) contain it. When two
    episodes both fit, the one closest in time wins.
    """
    truth = np.full(day.size, OTHER)
    best = np.full(day.size, np.inf)
    cell_area = area_idx.ravel()[idx]
    for k, ep in enumerate(episodes):
        wanted = np.array([i for i, n in enumerate(names) if n in set(ep['areas'])])
        a, b = (dt.date.fromisoformat(str(ep[x])).toordinal() for x in ('start', 'end'))
        away = np.maximum(np.maximum(a - day, day - b), 0)
        ok = np.isin(cell_area, wanted) & (away <= tolerance_days) & (away < best)
        truth[ok], best[ok] = k, away[ok]
    return truth


def lump(event_days: dict, max_gap_days: int = 1) -> dict:
    """Control: one event per country, cut only when nothing floods for more than max_gap_days days."""
    days = {}
    for v in event_days.values():
        for d, i in v.items():
            days[d] = np.union1d(days[d], i) if d in days else i
    out, last = {}, None
    for d in sorted(days):
        if last is None or (d - last).days > max_gap_days + 1:
            key = f'country_{d:%Y%m%d}'
        out.setdefault(key, {})[d] = days[d]
        last = d
    return out
