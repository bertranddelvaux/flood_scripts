---
title: "GloFAS v5: Architecture Decisions"
subtitle: "How the flood pipeline handles the move from GloFAS v4 to v5"
author: "Bertrand Delvaux"
date: "30 December 2026 (Month 2 of the PACE plan, M2-5)"
---

# 1. Purpose

GloFAS v5 replaced v4 on 9 December 2026. This document records how our flood pipeline (`flood_scripts`) will handle the change: what is decided, why, and what stays open. It follows the comparison note of 28 December (`docs/glofas_v4_v5_note_dec2026.pdf`). The code is planned for 5 and 6 January 2027.

# 2. Context

- **GloFAS reaches us through JBA.** JBA compares the GloFAS flow of each small basin with flood levels and picks the matching flood map. A new GloFAS version can change our maps even if JBA changes nothing else.
- **We don't know which version is behind our maps today.** The question was sent to JBA on 28 December. There is no answer yet.
- **The two versions cannot be mixed.** On large rivers, one version is often at least twice the other. With the v4 levels, a 20-year flood in v5 on the Shire at Chikwawa (2,566 m³/s) would not even count as a 5-year flood (2,707 m³/s).
- **v4 has an end date.** In ECMWF's data store (EWDS), the v4 forecasts stay available until 8 September 2027 and the v4 flow history until 10 September. The note of 28 December said October: these dates replace it.

# 3. The v5 flood levels

The levels were missing on 28 December because the ECMWF site was down. They are now downloaded and checked.

**How ECMWF calculates them.** For each river cell, ECMWF takes the highest flow of each year in the GloFAS flow history (driven by ERA5 weather data) and fits a Gumbel law, which has two parameters, `mu` and `sigma`. New in v5: the yearly maxima are first adjusted for their trend, so that they represent the conditions of 2025. v4 did not do this. Part of the change in levels therefore comes from the method, not only from the new river model.

**What was checked** (`scripts/glofas_thresholds.py`):

| Check | Result |
|---|---|
| Same grid as the v5 rivers | Yes, all 6,221,926 land cells |
| Levels calculated from `mu` and `sigma`, against the published 2, 5 and 20-year levels | Equal, to rounding (largest difference 0.00002%) |
| Shire at Chikwawa: 2, 5 and 20-year levels | 1,630, 2,037 and 2,566 m³/s, the values of the note |
| Rivers draining 5,000 km² or more in the six countries (4,199 cells) | No missing or zero level, always increasing with the return period |

This shows that the files are complete and used correctly. It does not show that the levels are right: that needs river gauges or known floods.

# 4. Decisions

| # | Decision | Why | Alternatives considered |
|--|----------------|-------------|-------------|
| G1 | **GloFAS is a check, not a trigger.** Our own reading of GloFAS runs beside the JBA maps. It never opens, changes or closes an event. | It is not yet tested against floods reported on the ground. The event rules arrive on 7 January and must not depend on it. | Second trigger: changes the event definition before any test. Could be decided later, after a back-test. |
| G2 | **The version is stored for each day of an event**: `v4`, `v5` or `unknown`. Records without this field are read as `unknown`. | An event can run across the day of the change. Existing files stay valid. | One version per event: wrong for events that cross the change. |
| G3 | **The version behind the JBA maps comes from one small table** of date ranges. It starts as `unknown` everywhere and is filled in when JBA answers. | One place to correct. No map has to be processed again. | Guessing from the maps: one case suggests v5, which is not proof. |
| G4 | **Flows and levels carry their version, and the code refuses to compare two different versions.** | This mistake gives believable but wrong results, so nobody would notice it. | A rule in the documentation only: easy to forget. |
| G5 | **v5 is downloaded once a day**, for two areas (West Africa, south-east Africa). A failure is logged and never stops the JBA pipeline. | Small files. Same principle as the event definition (decision D8 of November). | Making it a required step: one more reason for the pipeline to stop. |
| G6 | **We keep a local copy of `mu` and `sigma`** and calculate any return period from them. The address, date and checksum of each file are recorded. | Two files of 20 MB instead of 13. If ECMWF changes a file, we can see it. | Downloading the levels at each run: depends on a site that was down on 28 December. |
| G7 | **Each HydroBASINS basin is linked to one GloFAS river cell** by the area drained. The link is used when both agree within 10%. The others are flagged and left out. | 171 of the 230 basins checked agree (74%). A wrong link would give the flow of the river next door. | Using all basins: hides the errors. Correcting them by hand: possible later, for the basins that matter. |
| G8 | **v4 is only used for tests**, on chosen past floods. It is not downloaded every day. | Enough to explain differences with older maps. Nothing to switch off in September 2027. | Both versions every day: twice the requests, for a part that would be removed. |
| G9 | **A separate module in `events/`** does this work. `utils/glofas.py` is replaced. | The present script asks for v4 levels with a product type that EWDS no longer lists. | Repairing the old script: it is a one-off test, not part of the pipeline. |

# 5. How the parts fit together

![GloFAS v5 beside the existing pipeline. The JBA part does not change.](diagrams/glofas_v5_transition.png){width=76%}

**What is stored for each basin and day:** the date, the basin (`HYBAS_ID`), the flow, the return period, the GloFAS version, and whether the link between basin and river is reliable.

# 6. Consequences

- **Nothing changes in production now.** Events, maps and the application stay as they are.
- **Comparing periods needs care.** Until JBA answers, a change in the number or size of events after 9 December may come from GloFAS and not from the weather.
- **A back-test is possible, with a limit.** The v5 flow history starts in 1980, so past floods can be tested. But v5 forecasts only exist since December 2026: the test shows how good the river model is, not how good the forecasts are.
- **The new field must be in the compact event format** designed under M2-1, so that the format changes only once.

# 7. Open points

| Point | Who | Needed for |
|------------------|--------|----------|
| Which version is behind the JBA maps, and since when | JBA (asked on 28 December) | Filling the version table (G3) |
| Access to EWDS from the production server | Blessing | Daily download (G5) |
| A more reliable source than EWDS, which Copernicus says is not meant for urgent operational use | ARC, with ECMWF | Only if GloFAS becomes a trigger |
| First year used for the levels: ECMWF pages say both 1979 and 1980 | Bertrand | Documentation only |
| Quality of v5 in our countries. ERA5 rainfall may be weaker in Central Africa; not confirmed on the ECMWF pages read | Bertrand | Back-test, before any use as a trigger |

# Sources

- ECMWF, [Auxiliary Data](https://confluence.ecmwf.int/display/CEMS/Auxiliary+Data): level files, 1980–2025.
- ECMWF, [Flood threshold generation](https://confluence.ecmwf.int/display/CEMS/GloFAS+flood+threshold+generation) and [Handling of non-stationarity](https://confluence.ecmwf.int/display/CEMS/Handling+of+non-stationarity+in+the+flood+thresholds): method, 1979–2025.
- ECMWF, [GloFAS v5 release on EWDS](https://confluence.ecmwf.int/spaces/CEMS/pages/754237963/GloFAS+v5+release+on+EWDS+What+changes+for+users): end dates of v4, periods available in v5. The [dataset page](https://ewds.climate.copernicus.eu/datasets/cems-glofas-forecast?tab=overview) still says that v4 is produced for ten months after the release.
- Comparison note of 28 December 2026: flows, basins, role of GloFAS at JBA, v4 levels at Chikwawa, EWDS notice on operational use.
