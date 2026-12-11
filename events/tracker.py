"""
EventTracker: day-by-day event bookkeeping for ONE country and ONE scenario.

Daily update (`EventTracker.update(date, mask)`):
    0. close open events that have not been seen for more than `max_gap_days` days
    1. TC case: a storm whose track passed within `tc_distance_deg` of a flooded cell during the last
       `tc_lookback_days` days opens (or feeds) the event `<iso>_TC_<NAME>_<YYYYMMDD>`. Its swath is
       accumulated; every flooded cell inside the accumulated swath belongs to the TC event.
    2. Rainfall case: the remaining flooded cells are clustered with the scenario (A/B/C/D).
    3. Temporal continuity: a cluster continues an open event if it is linked (same rule as the scenario)
       to the event's footprint of the last `max_gap_days + 1` days. A cluster linked to several events
       merges them (TC event first, then the oldest). Unlinked clusters open `<iso>_<MAIN_BAS>_<YYYYMMDD>`.
"""
import datetime as dt
import json
import os
from dataclasses import dataclass, field

import numpy as np
from scipy.spatial import cKDTree

from events import spatial
from events import tc as tcmod
from events.config import EventDefinitionConfig


def to_date(value) -> dt.date:
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    s = str(value).replace('-', '').replace('_', '')
    return dt.datetime.strptime(s, '%Y%m%d').date()


def _add_counts(target: dict, source: dict):
    for k, v in source.items():
        target[k] = target.get(k, 0) + v


@dataclass
class Event:
    id: str
    label: int
    kind: str                      # 'rain' | 'tc'
    start: dt.date
    last_seen: dt.date
    status: str = 'open'           # 'open' | 'closed' | 'merged'
    end: dt.date = None
    merged_into: str = None
    merged_from: list = field(default_factory=list)
    storm_sid: str = None
    storm_name: str = None
    daily_cells: dict = field(default_factory=dict)      # 'YYYYMMDD' -> n cells
    hybas: dict = field(default_factory=dict)            # HYBAS_ID -> cell-days
    main_bas: dict = field(default_factory=dict)         # MAIN_BAS -> cell-days
    adm1: dict = field(default_factory=dict)             # name -> cell-days
    adm2: dict = field(default_factory=dict)
    # arrays (flat indices on the country grid)
    history: dict = field(default_factory=dict)          # date -> idx (recent days only in memory)
    footprint: np.ndarray = field(default_factory=lambda: np.zeros(0, np.int64))
    swath: np.ndarray = field(default_factory=lambda: np.zeros(0, np.int64))
    maxband_idx: np.ndarray = field(default_factory=lambda: np.zeros(0, np.int64))
    maxband_val: np.ndarray = field(default_factory=lambda: np.zeros(0, np.uint8))

    @property
    def n_days(self) -> int:
        return len(self.daily_cells)

    @property
    def dominant_main_bas(self):
        return max(self.main_bas, key=self.main_bas.get) if self.main_bas else None

    def recent(self, date: dt.date, window: int) -> np.ndarray:
        parts = [idx for d, idx in self.history.items() if 0 < (date - d).days <= window]
        return np.unique(np.concatenate(parts)) if parts else np.zeros(0, np.int64)

    def summary(self) -> dict:
        peak_day = max(self.daily_cells, key=self.daily_cells.get) if self.daily_cells else None
        return {
            'id': self.id, 'label': self.label, 'kind': self.kind, 'status': self.status,
            'start': f'{self.start:%Y-%m-%d}', 'last_seen': f'{self.last_seen:%Y-%m-%d}',
            'end': f'{self.end:%Y-%m-%d}' if self.end else None,
            'duration_days': (self.last_seen - self.start).days + 1, 'flooded_days': self.n_days,
            'storm': {'sid': self.storm_sid, 'name': self.storm_name} if self.kind == 'tc' else None,
            'main_bas': self.dominant_main_bas,
            'main_bas_cells': {str(k): v for k, v in sorted(self.main_bas.items(), key=lambda x: -x[1])},
            'hybas_ids': {str(k): v for k, v in sorted(self.hybas.items(), key=lambda x: -x[1])},
            'adm1': dict(sorted(self.adm1.items(), key=lambda x: -x[1])),
            'adm2': dict(sorted(self.adm2.items(), key=lambda x: -x[1])),
            'footprint_cells': int(self.footprint.size),
            'peak_cells': self.daily_cells.get(peak_day, 0), 'peak_date': peak_day,
            'daily_cells': self.daily_cells,
            'merged_into': self.merged_into, 'merged_from': self.merged_from,
        }


class EventTracker:
    def __init__(self, grid, cfg: EventDefinitionConfig = None, basins=None, storms: list = None,
                 out_dir: str = None, write_rasters: bool = True, verbose: bool = False):
        self.grid = grid
        self.cfg = cfg or EventDefinitionConfig()
        self.basins = basins
        self.storms = storms or []
        self.out_dir = out_dir
        self.write_rasters = write_rasters
        self.verbose = verbose
        self.events: dict[str, Event] = {}
        self.alias: dict[str, str] = {}
        self.last_date: dt.date = None
        self.next_label = 1
        self.log: list[str] = []
        if self.cfg.uses_basins and basins is None:
            raise ValueError(f'Scenario {self.cfg.scenario} needs basins')

    # ------------------------------------------------------------------ queries
    @property
    def window(self) -> int:
        return self.cfg.max_gap_days + 1

    def open_events(self) -> list[Event]:
        return sorted([e for e in self.events.values() if e.status == 'open'], key=lambda e: (e.start, e.label))

    def final_events(self) -> list[Event]:
        """Events that were not merged into another one."""
        return sorted([e for e in self.events.values() if e.status != 'merged'], key=lambda e: (e.start, e.label))

    def resolve(self, eid: str) -> str:
        while eid in self.alias:
            eid = self.alias[eid]
        return eid

    def _say(self, msg: str):
        self.log.append(msg)
        if self.verbose:
            print(f'\t\t\t{msg}')

    # ------------------------------------------------------------------ event creation / merge / close
    def _new_event(self, kind: str, date: dt.date, idx: np.ndarray = None, storm=None) -> Event:
        iso = self.grid.iso
        if kind == 'tc':
            base = f'{iso}_TC_{storm.name}_{date:%Y%m%d}'
        else:
            token = 'NA'
            if self.basins is not None and idx is not None and idx.size:
                m = np.zeros(self.grid.shape[0] * self.grid.shape[1], bool)
                m[idx] = True
                main = self.basins.dominant_main_bas(m.reshape(self.grid.shape))
                token = str(main) if main is not None else 'NA'
            base = f'{iso}_{token}_{date:%Y%m%d}'
        eid, k = base, 2
        while eid in self.events:
            eid, k = f'{base}_{k}', k + 1
        ev = Event(id=eid, label=self.next_label, kind=kind, start=date, last_seen=date,
                   storm_sid=storm.sid if storm else None, storm_name=storm.name if storm else None)
        self.next_label += 1
        self.events[eid] = ev
        self._say(f'{date} open  {eid}')
        return ev

    def _merge(self, source: Event, target: Event, date: dt.date):
        if source.id == target.id:
            return
        for d, idx in source.history.items():
            target.history[d] = np.union1d(target.history.get(d, np.zeros(0, np.int64)), idx)
        for d, n in source.daily_cells.items():
            target.daily_cells[d] = target.daily_cells.get(d, 0) + n
        for name in ('hybas', 'main_bas', 'adm1', 'adm2'):
            _add_counts(getattr(target, name), getattr(source, name))
        target.footprint = np.union1d(target.footprint, source.footprint)
        target.swath = np.union1d(target.swath, source.swath)
        self._merge_maxband(target, source.maxband_idx, source.maxband_val)
        target.start = min(target.start, source.start)
        target.last_seen = max(target.last_seen, source.last_seen)
        target.merged_from.append(source.id)
        source.status, source.merged_into = 'merged', target.id
        self.alias[source.id] = target.id
        self._say(f'{date} merge {source.id} -> {target.id}')

    def _close(self, ev: Event):
        ev.status, ev.end = 'closed', ev.last_seen
        ev.history = {}
        self._say(f'close {ev.id} (last seen {ev.last_seen})')

    @staticmethod
    def _merge_maxband(ev: Event, idx: np.ndarray, val: np.ndarray):
        if idx.size == 0:
            return
        all_idx = np.concatenate([ev.maxband_idx, idx])
        all_val = np.concatenate([ev.maxband_val, val])
        order = np.lexsort((-all_val.astype(int), all_idx))
        all_idx, all_val = all_idx[order], all_val[order]
        keep = np.ones(all_idx.size, bool)
        keep[1:] = all_idx[1:] != all_idx[:-1]
        ev.maxband_idx, ev.maxband_val = all_idx[keep], all_val[keep]

    def _add_day(self, ev: Event, date: dt.date, idx: np.ndarray, band_max: np.ndarray = None):
        key = f'{date:%Y%m%d}'
        ev.history[date] = np.union1d(ev.history.get(date, np.zeros(0, np.int64)), idx)
        ev.daily_cells[key] = int(ev.history[date].size)
        ev.footprint = np.union1d(ev.footprint, idx)
        ev.last_seen = max(ev.last_seen, date)
        if self.basins is not None:
            b = self.basins.idx.ravel()[idx]
            b = b[b >= 0]
            v, c = np.unique(b, return_counts=True)
            _add_counts(ev.hybas, {int(self.basins.hybas_id[i]): int(n) for i, n in zip(v, c)})
            for i, n in zip(v, c):
                _add_counts(ev.main_bas, {int(self.basins.main_bas[i]): int(n)})
        for level, target in (('ADM1', ev.adm1), ('ADM2', ev.adm2)):
            if level in self.grid.admin:
                a_idx, names = self.grid.admin[level]
                a = a_idx.ravel()[idx]
                v, c = np.unique(a[a >= 0], return_counts=True)
                _add_counts(target, {names[i]: int(n) for i, n in zip(v, c)})
        if band_max is not None:
            self._merge_maxband(ev, idx, band_max.ravel()[idx].astype(np.uint8))
        if self.out_dir:
            p = os.path.join(self.out_dir, ev.id, 'masks')
            os.makedirs(p, exist_ok=True)
            np.save(os.path.join(p, f'{key}.npy'), ev.history[date])

    # ------------------------------------------------------------------ linkage (temporal continuity)
    def _coords(self, idx: np.ndarray) -> np.ndarray:
        r, c = np.unravel_index(idx, self.grid.shape)
        return np.column_stack([r, c]).astype(float)

    def _within(self, comp_idx: np.ndarray, ref_idx: np.ndarray, cache: dict = None, key=None) -> bool:
        if ref_idx.size == 0:
            return False
        sep = self.cfg.separation_cells()
        a, b = self._coords(comp_idx), None
        if cache is not None and key in cache:
            b, tree = cache[key]
        else:
            b = self._coords(ref_idx)
            tree = cKDTree(b)
            if cache is not None:
                cache[key] = (b, tree)
        # bbox pre-filter
        if (a[:, 0].min() > b[:, 0].max() + sep or a[:, 0].max() < b[:, 0].min() - sep or
                a[:, 1].min() > b[:, 1].max() + sep or a[:, 1].max() < b[:, 1].min() - sep):
            return False
        d, _ = tree.query(a, k=1, distance_upper_bound=sep + 1e-6)
        return bool(np.isfinite(d).any())

    def _linked(self, comp_idx: np.ndarray, ev: Event, recent: np.ndarray, rain_labels, cache: dict) -> bool:
        if recent.size == 0:
            return False
        scen = self.cfg.scenario
        if ev.kind == 'tc':   # TC events cross basins: distance only
            return self._within(comp_idx, recent, cache, (ev.id, 'all'))
        if scen == 'B':
            return self._within(comp_idx, recent, cache, (ev.id, 'all'))
        if scen == 'D':
            if self._within(comp_idx, recent, cache, (ev.id, 'all')):
                return True
            if rain_labels is not None:
                r_comp = np.unique(rain_labels.ravel()[comp_idx])
                r_ev = np.unique(rain_labels.ravel()[recent])
                return bool(np.intersect1d(r_comp[r_comp > 0], r_ev[r_ev > 0]).size)
            return False
        # A and C: basin-aware
        bidx = self.basins.idx.ravel()
        comp_b = np.unique(bidx[comp_idx])
        if scen == 'A':
            shared = np.intersect1d(comp_b[comp_b >= 0], np.unique(bidx[recent]))
            if shared.size:
                return True
            if (comp_b < 0).all():   # orphan cluster outside any basin: distance rule
                return self._within(comp_idx, recent[bidx[recent] < 0], cache, (ev.id, -1))
            return False
        # C: same basin AND within separation (cluster is within one basin by construction)
        for b in comp_b:
            ref = recent[bidx[recent] == b]
            if self._within(comp_idx[bidx[comp_idx] == b], ref, cache, (ev.id, int(b))):
                return True
        return False

    # ------------------------------------------------------------------ daily update
    def update(self, date, mask: np.ndarray, band_max: np.ndarray = None, rain_labels: np.ndarray = None) -> dict:
        """
        Process one day.
        :param mask: bool flooded mask on the country grid (cells with band >= trigger_band)
        :param band_max: optional max depth band per cell (for the event max-depth raster)
        :param rain_labels: optional rain-cell labels on the grid (scenario D)
        :return: {'labels': int32 grid of event labels for that day, 'events': [ids touched]}
        """
        date = to_date(date)
        if self.last_date is not None and date <= self.last_date:
            raise ValueError(f'Dates must be increasing ({date} <= {self.last_date})')
        mask = mask.astype(bool) & self.grid.country_mask
        size = mask.size

        # 0. close stale events
        for ev in self.open_events():
            if (date - ev.last_seen).days > self.window:
                self._close(ev)
        candidates = self.open_events()
        recent = {ev.id: ev.recent(date, self.window) for ev in candidates}

        today: dict[str, list] = {}
        remaining = mask.ravel().copy()

        # 1. tropical cyclones
        if self.cfg.tc_enabled and self.storms:
            for storm in self.storms:
                w = storm.window(date, self.cfg.tc_lookback_days)
                if not w.any():
                    continue
                ev = next((e for e in self.open_events() if e.kind == 'tc' and e.storm_sid == storm.sid), None)
                if ev is None:
                    if not tcmod.track_near_mask(self.grid, mask, storm.lat[w], storm.lon[w], self.cfg.tc_distance_deg):
                        continue
                    ev = self._new_event('tc', date, storm=storm)
                sw = tcmod.swath_mask(self.grid, storm.lat[w], storm.lon[w],
                                      tcmod.storm_radii(storm, w, self.cfg.tc_fallback_radius_km))
                ev.swath = np.union1d(ev.swath, np.flatnonzero(sw))
            for ev in [e for e in self.open_events() if e.kind == 'tc']:
                in_swath = np.zeros(size, bool)
                in_swath[ev.swath] = True
                take = np.flatnonzero(remaining & in_swath)
                if take.size:
                    today.setdefault(ev.id, []).append(take)
                    remaining[take] = False

        # 2. rainfall clusters
        labels = spatial.cluster(remaining.reshape(self.grid.shape), self.cfg.scenario,
                                 self.cfg.separation_cells(),
                                 basin_idx=self.basins.idx if self.basins is not None else None,
                                 rain_labels=rain_labels, min_cells=self.cfg.min_event_cells)
        flat = labels.ravel()
        nz = np.flatnonzero(flat)
        order = nz[np.argsort(flat[nz], kind='stable')]
        bounds = np.flatnonzero(np.diff(flat[order])) + 1
        clusters = np.split(order, bounds) if order.size else []

        # 3. temporal continuity
        cache = {}
        for comp in clusters:
            linked = [ev for ev in candidates if self._linked(comp, ev, recent[ev.id], rain_labels, cache)]
            linked = sorted({self.resolve(ev.id) for ev in linked},
                            key=lambda i: (self.events[i].kind != 'tc', self.events[i].start, self.events[i].label))
            if not linked:
                target = self._new_event('rain', date, idx=comp)
            else:
                target = self.events[linked[0]]
                for other in linked[1:]:
                    self._merge(self.events[other], target, date)
            today.setdefault(target.id, []).append(comp)

        # 4. commit
        day_labels = np.zeros(size, np.int32)
        touched = []
        for eid, parts in today.items():
            ev = self.events[self.resolve(eid)]
            idx = np.unique(np.concatenate(parts))
            self._add_day(ev, date, idx, band_max)
            day_labels[idx] = ev.label
            touched.append(ev.id)
        # keep only the recent history in memory
        for ev in self.open_events():
            ev.history = {d: v for d, v in ev.history.items() if (date - d).days <= self.window}
        self.last_date = date
        day_labels = day_labels.reshape(self.grid.shape)

        if self.out_dir and self.write_rasters:
            if day_labels.any():
                self.grid.write_geotiff(day_labels.astype(np.uint16),
                                        os.path.join(self.out_dir, 'labels', f'{self.grid.iso}_{date:%Y%m%d}_labels.tif'))
            tc_open = [e for e in self.open_events() if e.kind == 'tc' and e.swath.size]
            if tc_open:
                sw = np.zeros(size, np.uint16)
                for e in tc_open:
                    sw[e.swath] = e.label
                self.grid.write_geotiff(sw.reshape(self.grid.shape),
                                        os.path.join(self.out_dir, 'tc_swath', f'{self.grid.iso}_{date:%Y%m%d}_tc_swath.tif'))
        return {'labels': day_labels, 'events': sorted(set(touched))}

    def skip_day(self, date):
        """Day without data: counts as a dry day (events may close)."""
        date = to_date(date)
        for ev in self.open_events():
            if (date - ev.last_seen).days > self.window:
                self._close(ev)
        self.last_date = date

    def close_all(self):
        for ev in self.open_events():
            self._close(ev)

    # ------------------------------------------------------------------ persistence
    def save(self) -> str:
        if not self.out_dir:
            raise ValueError('out_dir not set')
        os.makedirs(self.out_dir, exist_ok=True)
        for ev in self.events.values():
            p = os.path.join(self.out_dir, ev.id)
            os.makedirs(p, exist_ok=True)
            np.save(os.path.join(p, 'footprint.npy'), ev.footprint)
            np.save(os.path.join(p, 'swath.npy'), ev.swath)
            np.savez_compressed(os.path.join(p, 'maxband.npz'), idx=ev.maxband_idx, val=ev.maxband_val)
            if self.write_rasters and ev.status != 'merged' and ev.maxband_idx.size:
                arr = np.zeros(self.grid.shape[0] * self.grid.shape[1], np.uint8)
                arr[ev.maxband_idx] = ev.maxband_val
                self.grid.write_geotiff(arr.reshape(self.grid.shape), os.path.join(p, f'{ev.id}_max_band.tif'))
        state = {
            'country': self.grid.iso, 'config': self.cfg.to_dict(),
            'last_date': f'{self.last_date:%Y-%m-%d}' if self.last_date else None,
            'next_label': self.next_label, 'alias': self.alias, 'log': self.log,
            'n_events': len(self.final_events()),
            'events': {eid: ev.summary() for eid, ev in self.events.items()},
        }
        path = os.path.join(self.out_dir, f'{self.grid.iso}_events.json')
        with open(path, 'w') as f:
            json.dump(state, f, indent=2)
        return path

    @classmethod
    def load(cls, out_dir: str, grid, cfg: EventDefinitionConfig = None, basins=None, storms=None, **kw) -> 'EventTracker':
        path = os.path.join(out_dir, f'{grid.iso}_events.json')
        with open(path) as f:
            state = json.load(f)
        cfg = cfg or EventDefinitionConfig(**state['config'])
        tr = cls(grid, cfg, basins=basins, storms=storms, out_dir=out_dir, **kw)
        tr.last_date = to_date(state['last_date']) if state['last_date'] else None
        tr.next_label, tr.alias, tr.log = state['next_label'], state['alias'], state['log']
        for eid, s in state['events'].items():
            p = os.path.join(out_dir, eid)
            ev = Event(id=eid, label=s['label'], kind=s['kind'], start=to_date(s['start']),
                       last_seen=to_date(s['last_seen']), status=s['status'],
                       end=to_date(s['end']) if s['end'] else None, merged_into=s['merged_into'],
                       merged_from=s['merged_from'],
                       storm_sid=(s['storm'] or {}).get('sid'), storm_name=(s['storm'] or {}).get('name'),
                       daily_cells=s['daily_cells'],
                       hybas={int(k): v for k, v in s['hybas_ids'].items()},
                       main_bas={int(k): v for k, v in s['main_bas_cells'].items()},
                       adm1=s['adm1'], adm2=s['adm2'])
            ev.footprint = np.load(os.path.join(p, 'footprint.npy'))
            ev.swath = np.load(os.path.join(p, 'swath.npy'))
            z = np.load(os.path.join(p, 'maxband.npz'))
            ev.maxband_idx, ev.maxband_val = z['idx'], z['val']
            if ev.status == 'open' and tr.last_date:
                for d in range(tr.window + 1):
                    day = tr.last_date - dt.timedelta(days=d)
                    f = os.path.join(p, 'masks', f'{day:%Y%m%d}.npy')
                    if os.path.exists(f):
                        ev.history[day] = np.load(f)
            tr.events[eid] = ev
        return tr
