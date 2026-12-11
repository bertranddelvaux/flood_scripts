---
title: "Flood Event Definition: Architecture Decisions"
subtitle: "How the new definition fits into the existing flood pipeline"
author: "Bertrand Delvaux"
date: "November 2026 (Month 1 of the PACE plan)"
---

# 1. Purpose

This document records the architecture decisions taken in November 2026 for the new flood event definition: what was decided, why, and how it fits into the existing flood pipeline (`flood_scripts`). It goes with `docs/new_flood_event_definition.pdf`, which explains the method in detail, and `docs/current_flood_event_definition.md`, which explains the current (legacy) logic.

# 2. Context

- **Legacy definition.** There is one event per country. An event opens when any pixel in the country reaches 0.20 m on the day-0 nowcast and closes after 4 dry days. There is no spatial grouping, so two floods at opposite ends of a country on the same days count as one event.
- **Discussions with JBA did not give a definition ARC can use.** JBA's view is based on return periods. ARC needs events that match what people experienced on the ground, country by country, because payouts are per country. ARC therefore defines its own events.
- **Constraint: the production pipeline must not break.** It runs every day (download, ensemble agreement, legacy events, GeoServer and SFTP publication) and has been stable. The new definition has to run next to it, not inside it, until it is tested.

# 3. Method: designing on paper before coding

Two of the eight days went into thinking the design through on paper, with a notebook and a pen, before writing any production code. The work covered which objects exist (event, country grid, configuration, storm, basin), what each one knows and owns, how state is saved from one day to the next (JSON), where the new code connects to the existing pipeline, and what can go wrong: cross-border floods, merges, missing days, cyclones with two landfalls.

This step decides whether the code is robust or fragile. A design that is worked out before coding has clear responsibilities, few hidden dependencies and code that can be tested piece by piece. A design that grows while coding tends to mix responsibilities, which causes the bugs that are hard to find later. The existing pipeline was built this way and has run reliably in production; the new definition follows the same approach.

# 4. Decisions

| # | Decision | Why | Alternatives considered |
|---|---|---|---|
| D1 | **Country split first, always.** The flood mask is clipped to each country before anything else. Each country has its own event list. | Payouts are per country. A flood in a shared basin (e.g. Mozambique and Malawi) must give one event per country. | Grouping across borders first and splitting afterwards: harder to explain to countries and to audit. |
| D2 | **Trigger on any non-null pixel** (band 1 and above) instead of the legacy 0.20 m threshold. The threshold stays a parameter. | Small floods count on the ground. Grouping and filtering happen later, in space and time. | Keeping 0.20 m: misses the early days of events. |
| D3 | **Tropical cyclones are handled before rainfall.** If an IBTrACS storm track passed within 0.25° of flooded cells in the last 3 days, the flooded cells inside its swath belong to one cyclone event, `<ISO>_TC_<NAME>_<YYYYMMDD>`. | A cyclone floods many basins at once. People see it as one event (e.g. Freddy, Gamane). | Treating cyclone floods like rainfall: one cyclone would be split into many events. |
| D4 | **Spatial grouping uses switchable scenarios**, set in one configuration object: A (same HydroBASINS basin), B (cells closer than 0.25°), C (basin first, then 0.25°; default), D (same rain cell, phase 2). | The right rule must be chosen with data (comparison with field reports), not guessed. Switching is one parameter, with no code change. | One fixed rule: any later change would mean rewriting code. |
| D5 | **Time continuity at event level.** A new flooded area continues an open event if it is linked to that event's footprint of the last 2 days (1 dry day allowed). Linked to several events: they merge (cyclone event first, then the oldest). | Gives stable events when the nowcast flickers from one day to the next, with clear and testable merge rules. | Pixel-by-pixel continuity: fragile and too sensitive to noise. |
| D6 | **HydroBASINS, with a configurable level** (default 6). The event is named after its main basin: `<ISO>_<MAIN_BAS>_<YYYYMMDD>`. The JSON also stores all HYBAS_IDs touched. | The names are stable and have a hydrological meaning. The level will be chosen from the A/B/C test. | Admin-unit names: these do not follow how water flows. |
| D7 | **A separate package, `events/`**, with small classes that each do one job: `EventDefinitionConfig` (parameters), `CountryGrid` (country grid, admin units), `BasinRaster` (HydroBASINS), `Storm` (IBTrACS), `EventTracker` and `Event` (event life cycle), `spatial.cluster()` (scenarios). | Each piece can be tested on its own. The legacy code is untouched. New rules mean new functions, not edits all over the codebase. | Adding the logic inside `process_pipeline()`: it is already long and mixes several jobs. |
| D8 | **One hook in the pipeline, off by default.** `--event_definition legacy` (the default) changes nothing. `A`, `B`, `C` or `D` also run the new definition on the day-0 map. Any error is caught and logged, so it never stops the legacy run. | No risk to production while the new definition is being tested. Both can run side by side for comparison (Month 3 live test). | Replacing the legacy logic directly: too risky. |
| D9 | **Saved state is JSON plus GeoTIFFs**, under `data_events_v2/<scenario>/<iso>/`. The JSON file holds the configuration used, every event (dates, basins, admin units, peak, merges) and a log. The GeoTIFFs are daily labels, cyclone swaths and the maximum depth for each event. | Each run is reproducible and can be audited: the parameters are saved with the results. The outputs are ready for GeoServer. | A database: not needed at this scale. |
| D10 | **Validation is part of the design.** There is a reference set of 12 floods reported on the ground (`validation/field_events.yaml`), plus tools to replay past dates (`rebuild_events.py`) and score each scenario (`validate_events.py`). | Each choice (scenario, basin level, distances) can be backed by evidence. | Tuning the parameters by eye. |

# 5. Daily decision flow

![Daily decision flow of the new flood event definition (one country, one day)](diagrams/flood_event_definition_flow.png){width=78%}

# 6. Integration with the existing codebase

![How the new definition plugs into the existing pipeline](diagrams/flood_event_definition_integration.png){width=100%}

**Excerpt of the saved state** (`<iso>_events.json`, one event shown):

```json
{
  "country": "mwi",
  "config": {"scenario": "C", "separation_deg": 0.25, "hybas_level": 6,
             "max_gap_days": 1, "trigger_band": 1, "tc_distance_deg": 0.25,
             "tc_lookback_days": 3, "tc_fallback_radius_km": 150.0},
  "events": {
    "mwi_TC_FREDDY_20230312": {
      "kind": "tc", "status": "closed", "start": "2023-03-12", "end": "...",
      "storm": {"sid": "...", "name": "FREDDY"},
      "main_bas": "...", "hybas_ids": {"...": 0}, "adm2": {"Blantyre": 0},
      "peak_date": "...", "merged_from": []
    }
  }
}
```

(The values shown are placeholders that illustrate the structure; the real files come from `scripts/rebuild_events.py`.)

# 7. Open points (Month 2)

- Run the A/B/C test on the 12 field events. This needs the historical JBA flood maps. Then choose the default scenario and the HydroBASINS level (4 to 7).
- Decide whether a cyclone with two landfalls (Freddy) counts as one event or two, and fix the cyclone distance and look-back period. A first check with a 150 km swath covers 77% of the Malawi districts reported for Freddy and 100% for Gamane.
- Rain connectivity (scenario D) stays in phase 2.
