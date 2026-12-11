---
title: "Consultancy Activity Report: November 2026 (Month 1)"
subtitle: "Flood event definition: design of the architecture (8 days)"
author: "Bertrand Delvaux"
date: "November 2026"
---

# Summary

| | |
|---|---|
| Period | November 2026 (Month 1 of the 3-month PACE plan: 8 / 14 / 8 days) |
| Days worked | **8.0 days** |
| Scope | Design of the new flood event definition and of how it fits into the existing flood pipeline. Implementation and the GloFAS v5 work are planned for Month 2. |
| Main outputs | Architecture decision record with diagrams; 10-page design document; review of the current event logic; reference set of 12 field-reported floods; proof of concept with unit tests |

# Breakdown by activity

::: {.breakdown}
| # | Activity (plan ID) | Days | What it involved | Outputs / evidence |
|---|---|---|---|---|
| 1 | **Architecture thinking: fitting the new definition into the existing codebase** (M1-1) | 2.0 | Starting from the rules of ARC's own flood event definition (decided after earlier discussions with JBA, before this period), I worked out on paper, with a notebook and a pen, how the definition fits into the existing code:<br>• defining the objects and what each is responsible for: event, event tracker, country grid, configuration, river basins, storms<br>• designing the daily order of evaluation: country split, then trigger, cyclone case, rainfall grouping, then continuity in time<br>• designing the event life cycle: open, continue, merge (cyclone event first, then the oldest), close after 1 dry day<br>• designing the saved state (JSON with the configuration, events, basins and admin units, plus GeoTIFF outputs ready for GeoServer) so that runs can be reproduced and audited<br>• choosing a single, switched-off-by-default hook into the pipeline, with errors caught so production can never be stopped<br>• working through the difficult cases: cross-border floods (Mozambique and Malawi), merges, missing days, cyclones with two landfalls | `docs/architecture_decisions_flood_event_definition.pdf` (10 decisions, 2 diagrams) |
| 2 | **Review of the current event logic** (M1-2) | 1.0 | Read the existing pipeline code and documented exactly how events are handled today:<br>• input data: JBA depth bands, resolution, forecast day 0 only<br>• ensemble agreement between JBA members, and how historic mode bypasses it<br>• trigger (0.20 m anywhere in the country) and the time rules (closing after 4 dry days), drawn as a state diagram<br>• spatial rules (none today), what an event stores, and all the parameters<br>• 7 issues found in the current code, for example a trigger that can be computed on the wrong ensemble member, and an undefined variable when publishing to GeoServer | `docs/current_flood_event_definition.md` |
| 3 | **Reference set of field-reported floods** (M1-2) | 1.5 | Built a set of real floods to test the new definition against, instead of tuning it by eye:<br>• selecting 12 floods from 2023 to 2026 in ARC countries that stress different parts of the definition (cyclones, cross-border, dam spill, urban floods)<br>• collecting dates and affected districts from humanitarian and national sources (ReliefWeb, OCHA, Copernicus/GloFAS bulletins, press)<br>• matching district names to the country admin shapefiles used by the pipeline<br>• recording, for each case, the expected number of events, whether the area list is complete, and which rule it tests | `validation/field_events.yaml` (12 cases with sources: cyclones Freddy, Gamane, Chido, Dikeledi and Jude; Akosombo dam spill; southern Mozambique 2026; Lomé; Abidjan; Ghana) |
| 4 | **Design document** (M1-3) | 1.5 | Wrote up the method in a 10-page document:<br>• decision tree and the grouping scenarios A/B/C/D, with their parameters<br>• time rules, illustrated day by day<br>• Freddy (2023) as a cross-border example, with maps built from real data: country boundaries, HydroBASINS, IBTrACS cyclone track, CHIRPS rainfall<br>• data sources, open questions and next steps<br>• figures produced by running the code itself, so the document and the code always agree | `docs/new_flood_event_definition.pdf` (10 pages) |
| 5 | **Proof of concept to check the design** (M1-3) | 1.5 | Built a minimal version of the design to check it holds up on real data before the Month 2 implementation:<br>• HydroBASINS data for Africa downloaded and prepared (level 6), with the level configurable<br>• IBTrACS cyclone tracks loaded, with storm swaths from the R34 wind radius or a 150 km fallback<br>• country grid at 0.01°, linked to admin units, to aggregate the 30 m JBA pixels<br>• hook in the pipeline (`--event_definition`, default `legacy`): production unchanged<br>• tools to replay past dates and to score scenarios against the 12 field floods<br>• unit tests (grid, spatial grouping, event tracker, validation)<br>• first cyclone check: a 150 km swath covers 77% of the Malawi districts reported for Freddy and 100% for Gamane | `events/` package, `scripts/rebuild_events.py`, `scripts/validate_events.py`, `tests/`, `validation/results/tc_swath_check.md` |
| 6 | **Planning and project documentation** | 0.5 | Planning and tracking:<br>• mapping the repository (modules and how they connect)<br>• three-month PACE plan with task IDs, sent on 25 November<br>• tracking set up: monthly reports and work logs | PACE plan, code map of the repository, project documentation notes |
| | **Total** | **8.0** | | |
:::

All file paths are in the `flood_scripts` repository, on branch `feature/flood-event-definition` (commit `c8182eb`).

# Why most of the time went into thinking

Two of the eight days went into designing on paper before writing production code. This step decides whether the result is robust. When responsibilities, data flows and failure cases are settled up front, the code is simple to test and safe to run next to production. When they are not, the code becomes fragile and breaks in ways that are hard to trace. The existing flood pipeline was built this way and has run reliably in production. The new definition follows the same approach.

# Repository snapshot (November 2026)

**Version control.** The November work was committed on 11 Dec 2026 as commit `c8182eb` on branch `feature/flood-event-definition` (31 files, about 3,700 lines). The commit date is the date of the commit, not the date the work was done. This report and the architecture decisions document were added in a follow-up commit on the same branch. The only commit made during November itself was `a901425` (23 Nov 2026: repository housekeeping).

| Output | Type | Size |
|---|---|---|
| `events/` (`config.py`, `grid.py`, `basins.py`, `spatial.py`, `tc.py`, `rain.py`, `tracker.py`, `runner.py`, `jba_fetch.py`) | New package: the new definition | 9 modules |
| `scripts/pipeline.py` | Hook to the new definition (`--event_definition`, default `legacy`, no change to production) | +40 / -5 lines |
| `scripts/rebuild_events.py`, `scripts/validate_events.py` | Tools to replay past dates and score the scenarios | 2 scripts |
| `tests/` | Unit tests (grid, spatial grouping, event tracker, validation) | 4 test files |
| `validation/field_events.yaml` | 12 field-reported floods, with sources | 12 cases |
| `docs/current_flood_event_definition.md` | Review of the current logic | 1 document |
| `docs/new_flood_event_definition.pdf` | Design document | 10 pages |
| `docs/architecture_decisions_flood_event_definition.pdf` | Architecture decisions and diagrams | 10 decisions, 2 diagrams |

# Changes from the plan and next steps

- **Ahead of plan:** the proof of concept (activity 5) gives a head start on the Month 2 implementation.
- **Moved to Month 2:** the A/B/C test on the 12 field floods (needs the historical JBA flood maps), the choice of the HydroBASINS level, and the remaining parameters.
- **Month 2:** production implementation and tests, then the GloFAS v5 review and design.
