---
title: "Flood event definition: the new A, B and C (methods)"
subtitle: "ARC Flood Explorer · rules agreed on 17 December 2026, before the second simulation"
author: "Bertrand Delvaux"
date: "18 December 2026 (M2-1 of the PACE plan)"
---

::: compact

# 1. Why new rules

The first comparison (`docs/abc_comparison_report_dec2026.pdf`, 16 Dec) treated each HydroBASINS polygon as a closed box. This cut single river floods into pieces. The Limpopo flood of January 2026, for example, was split between sub-basins that flow into each other. On 17 December the rules were redefined so that **the grouping follows the water**. The new rules were sent to Blessing and Biniam the same evening.

This note sets out those rules and how they will be tested. It contains no results.

# 2. Order of the steps

Every run applies the same three steps, in this order:

1. **Country first, always.** Insurance pays per country, so a flood that crosses a border gives one event per country, even when it is the same flood.
2. **Cyclone next.** A flooded cell inside a storm's gale-force wind radius belongs to that storm's event (section 4).
3. **Then A, B or C** groups the remaining flooded cells (section 3).

A cell is flooded when its JBA depth is not null; the old 0.2 m threshold is no longer used. Flash floods are not covered by this definition.

# 3. The rules A, B and C

| Rule | Two flooded areas are the same event if... | Settings to test |
|---|---|---|
| **A, basins** | their basins are the same, or directly linked uphill/downhill, and all flooded. Cells may be far apart | HydroBASINS levels 4, 5, 6 |
| **A, cells** | as A, basins, and the flooded cells also touch (1 km grid) | levels 4, 5, 6 |
| **B** | they are closer than the maximum distance, whatever the basin | 0.25°, 20 km, 10 km |
| **C** | same or directly linked basins, **and** closer than the maximum distance | 3 levels × 3 distances |

"Directly linked" means that one basin drains straight into the other (HydroBASINS `NEXT_DOWN`). "A, cells" is also C with a distance of zero, so the rules form one scale: A, basins (loosest along the river) → C → A, cells (strictest).

![The four rules on a toy river. Basins 1 → 2 → 3 are one river; basin 4 is another.](figures/abc_v2_methods/rules.png)

**Details agreed on 17 December:**

- **Dry basin in between.** If the basin between two flooded basins is dry, they make two events. They merge if the middle basin floods while both events are still open.

  ![Dry middle basin: two events, merged once it floods.](figures/abc_v2_methods/dry_middle.png){width=60%}

- **Two uphill basins meeting in a third.** They are one event only if the downhill basin is flooded too.
- **Over time.** The same link applies to the event's last 2 days (a 1-day gap is allowed). Uphill flooded yesterday and downhill today is one event.
- **Coastal basins.** HydroBASINS puts several unconnected coastal rivers into one "coastal" basin. These are split into real rivers with the finer level 7 (river system = `MAIN_BAS`). What is still coastal at level 7 is small (median about 900 km²) and stays as it is.

# 4. Cyclones

- A storm is linked to a flood when a flooded cell lies **inside its gale-force (34 kt) wind radius** (IBTrACS R34), instead of a fixed distance from its track.
- Missing radii are interpolated between the known ones. Where there is none to interpolate, the radius is **1°**. This replaces the 150 km fallback.
- Storms that never have a gale-force radius are ignored.
- The same radius defines the storm's swath.

Checked in IBTrACS: Honde passed about 100 km from Madagascar with radii of 155–334 km, so its radius reaches land; the first test missed it. Ewetse (85 km from Mozambique, January 2026) has no radius and is ignored.

![HydroBASINS levels 4 to 6 in Mozambique, with uphill/downhill links (the map sent on 17 Dec).](figures/basins/levels_moz_email.png){width=85%}

# 5. How the runs will be tested

- **18 runs:**
  - A, basins and A, cells at three levels each (6).
  - B at three distances (3).
  - C at 3 levels × 3 distances (9).
- **Control:** one event per country, as in the first report.
- **Cases:** the 8 scored field cases of the first report, plus Cyclone Freddy as an example. The flash-flood cases are left out.
- **Scores:** the same two references as in the first report.
  - **Field score:** the disaster as reported (districts and dates from the field reports).
  - **River view:** one event per river system.

  Each score is a balance between keeping one reported flood whole and keeping separate floods apart.
- **Results go to new folders**, so the first results are not overwritten: `validation/results/abc_v2_dec2026/` and `data_events_v2/compare_v2/`.

**Checks on the results:**

- Population and loss totals are the same in every run.
- B at 0.25° gives the same river events as before.
- Honde is linked.
- The Limpopo parts become one event under A, basins.

**Point to watch.** Cyclone Gezani (gale force) passed about 30 km from Mozambique during the January–February 2026 flood. If it links, the cyclone step could take in part of the river flood.

# 6. Known limit

Flooding outside the country is not seen. So when two flooded basins are linked only through a basin that floods abroad, the link is cut.

# 7. Suggestion sent on 17 December

C, to be confirmed by the test. In the first test, B at 0.25° matched the reported disasters best, and C did not come first. The second report will compare the 18 runs and support the choice.

:::
