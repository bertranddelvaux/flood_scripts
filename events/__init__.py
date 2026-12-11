"""
New flood event definition (runs alongside the legacy country-level logic in scripts/pipeline.py).

Order of evaluation for every country and every day:
    1. Country split (mandatory): the day's flood mask is clipped to the country.
    2. Tropical-cyclone case: flooded pixels near/inside the swath of a recent TC belong to the TC event.
    3. Rainfall case: remaining pixels are grouped with the selected scenario
         A = same river basin (HydroBASINS, configurable level)
         B = single-linkage within `separation_deg` (0.25 deg)
         C = basin first, then 0.25 deg inside each basin
         D = (phase 2) connected through the same rain cell, or within 0.25 deg
    4. Temporal continuity: a cluster continues an open event if it is linked to that event's footprint
       of the last `max_gap_days + 1` days (same linkage rule as the scenario). Otherwise a new event opens.
"""
from events.config import EventDefinitionConfig, SCENARIOS
from events.grid import CountryGrid
from events.tracker import EventTracker

__all__ = ['EventDefinitionConfig', 'SCENARIOS', 'CountryGrid', 'EventTracker']
