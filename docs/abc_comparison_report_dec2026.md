---
title: "Flood event definition: comparing scenarios A, B and C"
subtitle: "ARC Flood Explorer · test on 10 floods reported in the field, plus Cyclone Freddy"
author: "Bertrand Delvaux"
date: "December 2026 (M2-1 of the PACE plan)"
---

::: compact

# 1. Summary

A flood event can be built in three ways from the daily flood maps. **A** groups flooded cells that are in the same river basin. **B** groups cells that are less than 0.25° apart (about 28 km). **C** does both: same basin, then less than 0.25°. Cyclones are handled first, by the same rule in all three.

**Recommendation: use B (0.25°) for every flood category, after the cyclone step.** It holds if ARC wants an event to be *the disaster as people reported it*. If ARC wants *one event per river system*, A with large basins (level 4) is the better choice.

| Category | Cases | Recommended | Why | Confidence |
|---|---|---|---|---|
| Cyclone | 5 + Freddy | Cyclone rule, then B | A, B and C give nearly the same main event. What matters is whether the storm is recognised: Honde was not, because the search distance is too short | High that A/B/C changes little here; low for the new search distance (one case) |
| River flood | 3 | B | Keeps each reported flood whole and still separates distant floods | Medium: the result rests on two large cases |
| Flash flood | 2 | No separate rule yet | JBA shows no flooding in Accra during the June 2026 flood. Grouping rules cannot fix a flood that is not on the map | Not conclusive |

**What changes with the choice.** The January 2026 floods in southern Mozambique are one event of **US$ 161.5 M** under B. Under A, the reported area has 12 events, and the costliest is US$ 50.4 M. Any payout or ranking that looks at the size of one event would change.

**Population and loss are reliable per event only under B.** JBA gives them per district. When several events flood the same district, the figures have to be shared out by estimate. That concerns 24 % of the loss on average under A and C, and 73 % in southern Mozambique. Under B it is close to 0 %.

**Why not a different scenario for each category?** The cases do not support it. Against the reported disasters, B is clearly best for river floods, level with the others for cyclones, and slightly behind on the two flash cases, which are not conclusive, and a single rule is easier to explain and to audit.

## Decisions needed

1. Is an event *the disaster as reported* (B) or *one river system* (A, level 4)?
2. Can the cyclone search distance go from 0.25° to 1.0°? This links Honde and barely changes the other cases (section 5).
3. Should flash floods stay out of this definition until another data source is available?

# 2. Method

## The cases

The set has five cyclones and five other floods, all from the period when the JBA archive is complete (since 14 December 2024). Four cases were added to the earlier list. They were chosen before looking at any result: the largest population impact in the JBA data among events with a dated field report.

| Case | Category | Country | Period replayed | Days with a map |
|---|---|---|---|---|
| Chido | Cyclone | Mozambique | 14 – 31 Dec 2024 | 18 / 18 |
| Dikeledi | Cyclone | Mozambique | 6 – 31 Jan 2025 | 26 / 26 |
| Honde (new) | Cyclone | Madagascar | 20 Feb – 12 Mar 2025 | 20 / 21 |
| Jude | Cyclone | Mozambique | 3 – 31 Mar 2025 | 28 / 29 |
| Fytia (new) | Cyclone | Madagascar | 25 Jan – 12 Feb 2026 | 19 / 19 |
| Southern Mozambique | River | Mozambique | 5 Jan – 15 Feb 2026 | 42 / 42 |
| Malawi (new) | River | Malawi | 5 Mar – 20 Apr 2026 | 46 / 47 |
| Kara region (new) | River | Togo | 26 Sep – 14 Oct 2026 | 19 / 19 |
| Central Region and Accra | Flash | Ghana | 12 Jun – 8 Jul 2026 | 27 / 27 |
| Abidjan | Flash | Côte d'Ivoire | 15 Jun – 8 Jul 2026 | 24 / 24 |
| *Freddy (example, not scored)* | Cyclone | Mozambique | 15 Feb – 10 Apr 2023 | 53 / 55 |

Northern Ghana in September 2025 had a larger modelled impact than the Kara region, but no dated field report was found for it. Cyclone Gezani (February 2026) was left out because its flooding in Mozambique is mixed with the January floods still draining.

## Two references

There is no single correct number of events, so each scenario is compared with two references:

- **One disaster as reported:** the areas and dates given by humanitarian and national sources.
- **One event per river system:** cells draining to the same outlet, according to HydroBASINS. This reference uses the same basin data as A, so it favours A by construction.

## The scores

- **Count error:** difference between the events found in the reported area and the number expected. Used alone, it rewards merging, because most cases expect one event.
- **Purity** falls when distinct floods are merged into one event.
- **Completeness** falls when one flood is split between several events.
- **Balance** combines purity and completeness. 1 means the same grouping as the reference.
- **Control:** one event per country, similar to the current production rule. A scenario must do better than this to be useful.

## People and loss

They come from the JBA impact files: people in flooded areas and economic loss, per district and day. The tables give the value on the worst day of each event, as in production. When several events flood a district on the same day, its figures are shared in proportion to flooded cells. Country totals stay the same in all scenarios and match production (for example, US$ 57.5 M for Jude and 161.5 M for southern Mozambique).

"Zone" is the area of all 1 km cells with any flooding. It is larger than the water surface itself.

# 3. Results over all cases

Average of the 10 scored cases. Levels 4 to 6 are HydroBASINS levels: level 4 has the largest basins.

<!-- table:scores_all -->

| Rule | Events per case | Count error, as reported | Count error, river systems | Purity | Completeness | Balance, as reported | Balance, river systems | Loss shared out |
|---|---|---|---|---|---|---|---|---|
| A, level 4 | 8.3 | 2.3 | 1.8 | 0.85 | 0.86 | 0.83 | 0.94 | 24% |
| A, level 5 | 10.2 | 3.4 | 2.9 | 0.88 | 0.81 | 0.83 | 0.82 | 28% |
| A, level 6 | 17.0 | 7.8 | 7.3 | 0.89 | 0.71 | 0.73 | 0.75 | 36% |
| B, 0.1° | 5.9 | 1.9 | 1.8 | 0.88 | 0.91 | 0.86 | 0.82 | 4% |
| B, 0.25° | 3.8 | 0.6 | 0.7 | 0.87 | 0.95 | 0.88 | 0.78 | 0% |
| B, 0.5° | 3.6 | 0.5 | 0.6 | 0.83 | 0.95 | 0.85 | 0.84 | 0% |
| C, level 4 | 9.4 | 3.1 | 2.6 | 0.88 | 0.86 | 0.86 | 0.87 | 24% |
| C, level 5 | 11.1 | 4.1 | 3.6 | 0.89 | 0.81 | 0.83 | 0.82 | 28% |
| C, level 6 | 19.0 | 9.4 | 8.9 | 0.89 | 0.71 | 0.73 | 0.74 | 36% |
| Control: one per country | 1.5 | – | – | 0.82 | 0.96 | 0.85 | 0.82 | 0% |

<!-- /table -->

- **A and C need large basins.** At level 6, the current default, they split a flood into many pieces. Level 4 is clearly better.
- **B changes little between 0.1° and 0.5°.** It does not depend on a finely tuned distance.
- **The control is close behind (0.85 against 0.88 for B).** In most cases there was one main flood in the country at the time, so merging everything costs little. The difference comes from the cases with two separate floods, southern Mozambique and Malawi.

## River floods: where the choice matters

![River floods (3 cases): balance score of each rule against the two references](figures/abc/scores_river.png){width=80%}

<!-- table:scores_river -->

| Rule | Events per case | Count error, as reported | Count error, river systems | Purity | Completeness | Balance, as reported | Balance, river systems | Loss shared out |
|---|---|---|---|---|---|---|---|---|
| A, level 4 | 11.7 | 4.7 | 3.0 | 0.76 | 0.83 | 0.74 | 0.96 | 33% |
| A, level 5 | 16.7 | 7.0 | 5.3 | 0.87 | 0.65 | 0.73 | 0.77 | 44% |
| A, level 6 | 32.7 | 16.7 | 15.0 | 0.88 | 0.44 | 0.51 | 0.58 | 59% |
| B, 0.1° | 9.3 | 2.3 | 2.0 | 0.86 | 0.94 | 0.90 | 0.83 | 3% |
| B, 0.25° | 5.7 | 0.7 | 1.0 | 0.86 | 1.00 | 0.92 | 0.84 | 1% |
| B, 0.5° | 5.3 | 0.7 | 1.0 | 0.75 | 1.00 | 0.83 | 0.95 | 0% |
| C, level 4 | 17.0 | 6.7 | 5.0 | 0.86 | 0.83 | 0.83 | 0.85 | 34% |
| C, level 5 | 21.0 | 8.3 | 6.7 | 0.88 | 0.65 | 0.74 | 0.77 | 44% |
| C, level 6 | 39.0 | 19.0 | 17.3 | 0.89 | 0.44 | 0.51 | 0.57 | 59% |
| Control: one per country | 1.3 | – | – | 0.73 | 1.00 | 0.81 | 0.92 | 0% |

<!-- /table -->

Against the reported disasters, B at 0.25° comes first (0.92). Against river systems, A at level 4 comes first (0.96). C is never first.

# 4. River floods

On the maps, each scenario has its own numbering: 1 is the event with the most flooded cells, and grey shows the smaller events. Brown lines are the level 4 basins used by A and C. A and C are shown at level 4, their best setting.

## Kara region, Togo, October 2026

![Kara region: events under A, B and C, and deepest flooding](figures/abc/map_kara_tgo_2026.png)

<!-- table:kara_tgo_2026 -->

| Scenario | Event | Dates | Flooded days | Zone (km²) | People | Loss (US$) | Loss shared out |
|---|---|---|---|---|---|---|---|
| A | 1 | 3 Oct – 8 Oct | 6 | 1,100 | 833 | 0.6 M | 0% |
| B | 1 | 3 Oct – 8 Oct | 6 | 1,100 | 833 | 0.6 M | 0% |
| C | 1 | 3 Oct – 8 Oct | 6 | 1,100 | 833 | 0.6 M | 0% |
| Control | 1 | 3 Oct – 8 Oct | 6 | 1,100 | 833 | 0.6 M | 0% |

<!-- /table -->

A small flood in one basin: all the rules agree.

## Southern Mozambique, January–February 2026 {.newpage}

![Southern Mozambique: events under A, B and C, and deepest flooding](figures/abc/map_south_moz_2026.png){width=88%}

<!-- table:south_moz_2026 -->

| Scenario | Event | Dates | Flooded days | Zone (km²) | People | Loss (US$) | Loss shared out |
|---|---|---|---|---|---|---|---|
| A | 1 | 11 Jan – 15 Feb | 36 | 40,854 | 59,987 | 22.0 M | 85% |
|  | 2 | 13 Jan – 13 Feb | 32 | 10,240 | 128,975 | 40.0 M | 81% |
|  | 3 | 29 Jan – 15 Feb | 18 | 21,326 | 33,774 | 9.9 M | 29% |
| | 24 others | | | 5,883 max | 127,687 max | 50.4 M max | |
| B | 1 | 11 Jan – 15 Feb | 36 | 72,924 | 326,765 | 161.5 M | 0% |
|  | 2 | 29 Jan – 15 Feb | 18 | 23,941 | 34,626 | 10.1 M | 0% |
| | 10 others | | | 1,668 max | 5,655 max | 0.3 M max | |
| C | 1 | 11 Jan – 15 Feb | 36 | 40,854 | 59,987 | 22.0 M | 85% |
|  | 2 | 13 Jan – 13 Feb | 32 | 10,240 | 128,975 | 40.0 M | 81% |
|  | 3 | 29 Jan – 15 Feb | 18 | 21,326 | 33,774 | 9.9 M | 29% |
| | 35 others | | | 5,883 max | 127,687 max | 50.4 M max | |
| Control | 1 | 5 Jan – 15 Feb | 42 | 103,176 | 329,210 | 161.5 M | 0% |

<!-- /table -->

Two floods happened in this period: the large one in the south from 11 January, and another in the north from 29 January, over 1,000 km away. This is the **joint event** test.

- **B** finds both and keeps each one whole.
- **A and C** also separate north from south, but cut the southern flood along basin limits. The costliest piece (US$ 50.4 M) covers only 4,700 km² and is hidden among the "others".
- **The control** merges north and south. The current production does the same: its event runs for 111 days, from 26 December 2025.

![Southern Mozambique: flooded cells per day, by event](figures/abc/joint_south_moz_2026.png){width=85%}

## Malawi, March 2026 {.newpage}

![Malawi: events under A, B and C, and deepest flooding](figures/abc/map_mar2026_mwi.png)

<!-- table:mar2026_mwi -->

| Scenario | Event | Dates | Flooded days | Zone (km²) | People | Loss (US$) | Loss shared out |
|---|---|---|---|---|---|---|---|
| A | 1 | 16 Mar – 12 Apr | 27 | 19,639 | 141,606 | 36.5 M | 27% |
|  | 2 | 18 Mar – 19 Mar | 2 | 349 | 5,048 | 0.6 M | 69% |
|  | 3 | 17 Mar – 28 Mar | 11 | 72 | 97 | 18 k | 100% |
| | 4 others | | | 207 max | 1,051 max | 0.2 M max | |
| B | 1 | 16 Mar – 28 Mar | 13 | 15,435 | 139,192 | 35.5 M | 1% |
|  | 2 | 16 Mar – 12 Apr | 26 | 4,796 | 9,456 | 2.1 M | 3% |
|  | 3 | 7 Mar | 1 | 208 | 375 | 0.2 M | 0% |
| | 1 other | | | 35 max | 106 max | 0 max | |
| C | 1 | 16 Mar – 23 Mar | 8 | 14,841 | 138,016 | 35.2 M | 34% |
|  | 2 | 16 Mar – 12 Apr | 26 | 4,796 | 9,456 | 2.1 M | 3% |
|  | 3 | 18 Mar – 19 Mar | 2 | 349 | 5,048 | 0.6 M | 69% |
| | 9 others | | | 207 max | 1,051 max | 0.2 M max | |
| Control | 1 | 16 Mar – 12 Apr | 27 | 20,266 | 142,782 | 36.8 M | 0% |
|  | 2 | 7 Mar | 1 | 208 | 375 | 0.2 M | 0% |

<!-- /table -->

- **A** puts nearly everything in one event, because most of the country drains to Lake Malawi and the Shire.
- **B** separates the southern flood, which is the one reported, from a longer and less damaging flood further north.
- **C** gives the same two main events as B, plus several small ones.

B's main event affects 139,000 people. The field count was almost 140,000 on 24 March. One case is not enough to conclude that the figures agree in general.

# 5. Cyclones {.newpage}

When a storm is recognised, all the flooding inside its path goes to one event before A, B or C is applied. The scenarios only decide what happens to the rest. The dashed line is the storm track.

<!-- table:scores_cyclone -->

| Rule | Events per case | Count error, as reported | Count error, river systems | Purity | Completeness | Balance, as reported | Loss shared out |
|---|---|---|---|---|---|---|---|
| A, level 4 | 6.2 | 1.6 | 1.6 | 0.97 | 0.95 | 0.96 | 11% |
| A, level 5 | 7.0 | 2.4 | 2.4 | 0.97 | 0.95 | 0.96 | 12% |
| A, level 6 | 9.4 | 4.8 | 4.8 | 0.97 | 0.95 | 0.96 | 12% |
| B, 0.1° | 3.6 | 2.0 | 2.0 | 0.97 | 0.98 | 0.97 | 0% |
| B, 0.25° | 2.4 | 0.8 | 0.8 | 0.97 | 0.98 | 0.97 | 0% |
| B, 0.5° | 2.2 | 0.6 | 0.6 | 0.97 | 0.98 | 0.97 | 0% |
| C, level 4 | 5.0 | 2.0 | 2.0 | 0.97 | 0.95 | 0.96 | 11% |
| C, level 5 | 6.0 | 3.0 | 3.0 | 0.97 | 0.95 | 0.96 | 12% |
| C, level 6 | 9.4 | 6.4 | 6.4 | 0.97 | 0.95 | 0.96 | 12% |
| Control: one per country | 1.2 | – | – | 0.96 | 1.00 | 0.98 | 0% |

<!-- /table -->

## Fytia, Madagascar, January–February 2026

![Fytia: events under A, B and C, and deepest flooding](figures/abc/map_fytia_mdg.png)

<!-- table:fytia_mdg -->

| Scenario | Event | Dates | Flooded days | Zone (km²) | People | Loss (US$) | Loss shared out |
|---|---|---|---|---|---|---|---|
| A | 1 (cyclone) | 1 Feb – 2 Feb | 2 | 15,099 | 15,932 | 2.1 M | 1% |
|  | 2 | 31 Jan | 1 | 452 | 30 | 0 | 0% |
|  | 3 | 2 Feb | 1 | 114 | 482 | 24 k | 100% |
| B | 1 (cyclone) | 1 Feb – 2 Feb | 2 | 15,099 | 15,932 | 2.1 M | 1% |
|  | 2 | 31 Jan | 1 | 452 | 30 | 0 | 0% |
|  | 3 | 2 Feb | 1 | 114 | 482 | 24 k | 100% |
| C | 1 (cyclone) | 1 Feb – 2 Feb | 2 | 15,099 | 15,932 | 2.1 M | 1% |
|  | 2 | 31 Jan | 1 | 452 | 30 | 0 | 0% |
|  | 3 | 2 Feb | 1 | 114 | 482 | 24 k | 100% |
| Control | 1 | 31 Jan – 2 Feb | 3 | 15,213 | 16,414 | 2.1 M | 0% |

<!-- /table -->

Event 2 is the first day of the same flood, just before the storm is linked. With a search distance of 0.5° or more (see Honde below), it joins the cyclone event.

## Jude, Mozambique, March 2025 {.newpage}

![Jude: events under A, B and C, and deepest flooding](figures/abc/map_jude_moz.png){width=88%}

<!-- table:jude_moz -->

| Scenario | Event | Dates | Flooded days | Zone (km²) | People | Loss (US$) | Loss shared out |
|---|---|---|---|---|---|---|---|
| A | 1 (cyclone) | 11 Mar – 17 Mar | 6 | 122,851 | 127,766 | 57.5 M | 0% |
|  | 2 | 13 Mar – 17 Mar | 5 | 2,062 | 1,424 | 39 k | 54% |
| | 9 others | | | 4 max | no data | no data | |
| B | 1 (cyclone) | 11 Mar – 17 Mar | 6 | 122,864 | 127,766 | 57.5 M | 0% |
|  | 2 | 13 Mar – 17 Mar | 5 | 2,062 | 1,424 | 39 k | 54% |
| C | 1 (cyclone) | 11 Mar – 17 Mar | 6 | 122,851 | 127,766 | 57.5 M | 0% |
|  | 2 | 13 Mar – 17 Mar | 5 | 2,062 | 1,424 | 39 k | 54% |
| | 2 others | | | 7 max | no data | no data | |
| Control | 1 | 11 Mar – 17 Mar | 6 | 124,926 | 127,766 | 57.5 M | 0% |

<!-- /table -->

The cyclone event is the same in the three scenarios: 6 days, 128,000 people, US$ 57.5 M. There is no map for 12 March, between two days of heavy flooding, so the real peak may be missed.

## Honde, Madagascar, February–March 2025 {.newpage}

![Honde: events under A, B and C, and deepest flooding](figures/abc/map_honde_mdg.png)

<!-- table:honde_mdg -->

| Scenario | Event | Dates | Flooded days | Zone (km²) | People | Loss (US$) | Loss shared out |
|---|---|---|---|---|---|---|---|
| A | 1 | 24 Feb – 11 Mar | 16 | 8,339 | 4,313 | 1.9 M | 53% |
|  | 2 | 1 Mar – 10 Mar | 10 | 844 | 450 | 0.1 M | 100% |
|  | 3 | 23 Feb – 27 Feb | 5 | 969 | 67 | 57 k | 0% |
| | 11 others | | | 224 max | 76 max | 58 k max | |
| B | 1 | 24 Feb – 11 Mar | 16 | 9,414 | 4,651 | 2.1 M | 0% |
|  | 2 | 23 Feb – 27 Feb | 5 | 969 | 67 | 57 k | 0% |
| | 2 others | | | 133 max | 10 max | 0 max | |
| C | 1 | 24 Feb – 11 Mar | 16 | 8,339 | 4,313 | 1.9 M | 53% |
|  | 2 | 1 Mar – 10 Mar | 10 | 844 | 450 | 0.1 M | 100% |
|  | 3 | 23 Feb – 27 Feb | 5 | 969 | 67 | 57 k | 0% |
| | 12 others | | | 222 max | 71 max | 57 k max | |
| Control | 1 | 23 Feb – 11 Mar | 17 | 10,528 | 4,663 | 2.1 M | 0% |

<!-- /table -->

**The storm is not recognised here.** Honde passed about 90 km from the coast, and the rule looks for flooding within 0.25° (28 km) of the track. The flood is treated as ordinary rain, and A and C split it.

| Search distance | Honde | Other five cyclones | Southern Mozambique |
|---|---|---|---|
| 0.25° (current) | not linked | linked | no storm linked |
| 0.5° | not linked | linked, one more day for Fytia | no storm linked |
| **1.0° (proposed)** | **linked, 93 % of the flooding** | linked, same main event | no storm linked |
| 1.5° | linked, 94 % of the flooding | linked, same main event | Gezani opens an empty event (no flooded cell) |

The proposal rests on one case, so it should be checked again in the January back-test.

## Dikeledi and Chido, Mozambique {.newpage}

![Dikeledi: events under A, B and C, and deepest flooding](figures/abc/map_dikeledi_moz.png){width=72%}

<!-- table:dikeledi_moz -->

| Scenario | Event | Dates | Flooded days | Zone (km²) | People | Loss (US$) | Loss shared out |
|---|---|---|---|---|---|---|---|
| A | 1 (cyclone) | 14 Jan – 16 Jan | 3 | 5,987 | 7,437 | 5.1 M | 0% |
|  | 2 | 31 Jan | 1 | 247 | 707 | 0.1 M | 0% |
| B | 1 (cyclone) | 14 Jan – 16 Jan | 3 | 5,987 | 7,437 | 5.1 M | 0% |
|  | 2 | 31 Jan | 1 | 247 | 707 | 0.1 M | 0% |
| C | 1 (cyclone) | 14 Jan – 16 Jan | 3 | 5,987 | 7,437 | 5.1 M | 0% |
|  | 2 | 31 Jan | 1 | 247 | 707 | 0.1 M | 0% |
| Control | 1 | 14 Jan – 16 Jan | 3 | 5,987 | 7,437 | 5.1 M | 0% |
|  | 2 | 31 Jan | 1 | 247 | 707 | 0.1 M | 0% |

<!-- /table -->

![Chido: events under A, B and C, and deepest flooding](figures/abc/map_chido_moz.png){width=82%}

<!-- table:chido_moz -->

| Scenario | Event | Dates | Flooded days | Zone (km²) | People | Loss (US$) | Loss shared out |
|---|---|---|---|---|---|---|---|
| A | 1 (cyclone) | 16 Dec | 1 | 144 | 89 | 24 k | 0% |
| B | 1 (cyclone) | 16 Dec | 1 | 144 | 89 | 24 k | 0% |
| C | 1 (cyclone) | 16 Dec | 1 | 144 | 89 | 24 k | 0% |
| Control | 1 | 16 Dec | 1 | 144 | 89 | 24 k | 0% |

<!-- /table -->

All the rules agree. JBA shows very little flooding for Chido (one day, 89 people), although the cyclone was a major disaster, so this case says little about grouping.

## Freddy, Mozambique, February–April 2023 (example) {.newpage}

![Freddy: events under A, B and C, and deepest flooding](figures/abc/map_freddy_moz.png)

<!-- table:freddy_moz -->

| Scenario | Event | Dates | Flooded days | Zone (km²) | People | Loss (US$) | Loss shared out |
|---|---|---|---|---|---|---|---|
| A | 1 (cyclone) | 24 Feb – 28 Mar | 33 | 194,717 | 389,611 | 156.5 M | 0% |
|  | 2 | 30 Mar – 10 Apr | 12 | 54,682 | 32,728 | 2.2 M | 41% |
|  | 3 | 1 Apr – 10 Apr | 10 | 3,838 | 12,359 | 0.1 M | 100% |
| | 15 others | | | 1,667 max | 931 max | 0.6 M max | |
| B | 1 (cyclone) | 25 Feb – 28 Mar | 32 | 194,575 | 389,611 | 156.5 M | 0% |
|  | 2 | 30 Mar – 10 Apr | 12 | 58,529 | 45,093 | 2.3 M | 0% |
| | 13 others | | | 1,588 max | 931 max | 0.8 M max | |
| C | 1 (cyclone) | 25 Feb – 28 Mar | 32 | 194,574 | 389,611 | 156.5 M | 0% |
|  | 2 | 30 Mar – 10 Apr | 12 | 54,682 | 32,728 | 2.2 M | 41% |
|  | 3 | 1 Apr – 10 Apr | 10 | 3,831 | 12,356 | 0.1 M | 100% |
| | 23 others | | | 1,588 max | 931 max | 0.6 M max | |
| Control | 1 | 15 Feb – 10 Apr | 53 | 254,767 | 389,611 | 156.5 M | 0% |

<!-- /table -->

Freddy reached Mozambique twice, on 24 February and 11 March. **All the scenarios give one event covering both landfalls**, as people reported it: 32 to 33 flooded days, 390,000 people and US$ 156.5 M. A flood in the north from 30 March is a separate event. This split may be artificial, because the map of 29 March is missing.

These maps come from the ARC server, because JBA no longer has them. On six days of Cyclone Jude available from both sources, the flooded areas were almost identical (99 % overlap or more). Maps are missing for 23 February and 29 March.

# 6. Flash floods {.newpage}

<!-- table:scores_flash -->

| Rule | Events per case | Count error, as reported | Count error, river systems | Purity | Completeness | Balance, as reported | Balance, river systems | Loss shared out |
|---|---|---|---|---|---|---|---|---|
| A, level 4 | 8.5 | 0.5 | 0.5 | 0.69 | 0.68 | 0.63 | 0.90 | 43% |
| A, level 5 | 8.5 | 0.5 | 0.5 | 0.69 | 0.68 | 0.63 | 0.90 | 43% |
| A, level 6 | 12.5 | 2.0 | 2.0 | 0.69 | 0.53 | 0.49 | 1.00 | 64% |
| B, 0.1° | 6.5 | 1.0 | 1.0 | 0.69 | 0.67 | 0.52 | 0.80 | 16% |
| B, 0.25° | 4.5 | 0.0 | 0.0 | 0.62 | 0.82 | 0.57 | 0.69 | 0% |
| B, 0.5° | 4.5 | 0.0 | 0.0 | 0.62 | 0.82 | 0.57 | 0.69 | 0% |
| C, level 4 | 9.0 | 0.5 | 0.5 | 0.69 | 0.68 | 0.63 | 0.90 | 43% |
| C, level 5 | 9.0 | 0.5 | 0.5 | 0.69 | 0.68 | 0.63 | 0.90 | 43% |
| C, level 6 | 13.0 | 2.5 | 2.5 | 0.69 | 0.53 | 0.49 | 1.00 | 64% |
| Control: one per country | 2.5 | – | – | 0.61 | 0.82 | 0.57 | 0.67 | 0% |

<!-- /table -->

These averages should not be used to choose a rule, for the reasons below.

## Ghana, June 2026

![Ghana: events under A, B and C, and deepest flooding](figures/abc/map_gulf_guinea_gha_2026.png){width=78%}

<!-- table:gulf_guinea_gha_2026 -->

| Scenario | Event | Dates | Flooded days | Zone (km²) | People | Loss (US$) | Loss shared out |
|---|---|---|---|---|---|---|---|
| A | 1 | 23 Jun – 5 Jul | 13 | 5,002 | 70,150 | 13.9 M | 0% |
|  | 2 | 17 Jun – 20 Jun | 4 | 185 | 161 | 45 k | 0% |
|  | 3 | 23 Jun – 27 Jun | 5 | 102 | 232 | 1.0 M | 81% |
| | 5 others | | | 36 max | 13 max | 57 k max | |
| B | 1 | 23 Jun – 5 Jul | 13 | 4,962 | 70,150 | 13.9 M | 0% |
|  | 2 | 17 Jun – 20 Jun | 4 | 185 | 161 | 45 k | 0% |
|  | 3 | 23 Jun – 27 Jun | 5 | 107 | 245 | 1.1 M | 0% |
| | 2 others | | | 42 max | 0 max | 0 max | |
| C | 1 | 23 Jun – 5 Jul | 13 | 4,960 | 70,150 | 13.9 M | 0% |
|  | 2 | 17 Jun – 20 Jun | 4 | 185 | 161 | 45 k | 0% |
|  | 3 | 23 Jun – 27 Jun | 5 | 102 | 232 | 1.0 M | 81% |
| | 6 others | | | 42 max | 13 max | 57 k max | |
| Control | 1 | 23 Jun – 5 Jul | 13 | 5,111 | 70,395 | 15.0 M | 0% |
|  | 2 | 17 Jun – 20 Jun | 4 | 185 | 161 | 45 k | 0% |
| | 1 other | | | 36 max | 0 max | 0 max | |

<!-- /table -->

**JBA shows no flooded cell in Greater Accra on any day of the period**, including 29–30 June, when the city flooded. The first test on 14 December counted two events for two reported floods, which looked like a perfect score. It was a coincidence: one is in the Central and Eastern regions, the other mostly in the Western Region.

## Abidjan, June 2026 {.newpage}

![Côte d’Ivoire: events under A, B and C, and deepest flooding](figures/abc/map_gulf_guinea_civ_2026.png){width=85%}

<!-- table:gulf_guinea_civ_2026 -->

| Scenario | Event | Dates | Flooded days | Zone (km²) | People | Loss (US$) | Loss shared out |
|---|---|---|---|---|---|---|---|
| A | 1 | 23 Jun – 30 Jun | 8 | 1,574 | no data | 14.7 M | 67% |
|  | 2 | 23 Jun – 29 Jun | 7 | 838 | 0 | 7.1 M | 100% |
|  | 3 | 23 Jun – 29 Jun | 7 | 751 | no data | 4.0 M | 98% |
| | 6 others | | | 78 max | no data | 20 k max | |
| B | 1 | 23 Jun – 30 Jun | 8 | 3,167 | no data | 25.9 M | 0% |
|  | 2 | 15 Jun – 18 Jun | 4 | 128 | no data | 0 | 0% |
|  | 3 | 23 Jun – 26 Jun | 4 | 58 | no data | 0 | 0% |
| | 1 other | | | 31 max | no data | 0 max | |
| C | 1 | 23 Jun – 30 Jun | 8 | 1,574 | no data | 14.7 M | 67% |
|  | 2 | 23 Jun – 29 Jun | 7 | 838 | 0 | 7.1 M | 100% |
|  | 3 | 23 Jun – 29 Jun | 7 | 751 | no data | 4.0 M | 98% |
| | 6 others | | | 78 max | no data | 20 k max | |
| Control | 1 | 23 Jun – 30 Jun | 8 | 3,256 | no data | 25.9 M | 0% |
|  | 2 | 15 Jun – 18 Jun | 4 | 128 | no data | 0 | 0% |

<!-- /table -->

The map shows a week of flooding along 200 km of coast, while the reports describe floods in the city. B joins it all; A and C separate Abidjan from its neighbours but split the loss by estimate.

**The population figure is missing, not zero.** The JBA population file has no data for five districts, including Abidjan. The Flood Explorer currently shows 0 people for these events.

## Can flash floods be recognised automatically?

The rule tested was: not a cyclone, 3 flooded days or fewer, and a river basin under 10,000 km² upstream. It does not work on these maps. The main events in Ghana and Côte d'Ivoire last 13 and 8 days, so they are classified as river floods. The events it does select are very small (0.1 % of the flooded cells outside cyclones). Changing the limits (1 to 5 days, 5,000 to 20,000 km²) does not help. The duration is also unknown on the first day, so a live event could only be classified afterwards.

# 7. Limits

- **Few cases.** Ten floods, of which two make most of the difference between the scenarios. The result is an indication, not a statistical proof.
- **The references are partly a judgement.** The affected areas and dates come from reports that do not always agree. The report by OCHA on Fytia could not be opened; its figures come from secondary sources.
- **Modelled and reported impacts can differ widely.** For Honde, the model gives 4,700 people and the field 43,000 to 100,000. This affects all the scenarios in the same way.
- **Missing maps hide impacts.** JBA lists US$ 39.3 M of losses for Mozambique on 12 March 2025 (Jude), but there is no map for that day, so no event receives them. The peak of US$ 57.5 M is on another day.
- **The first-day maps use one model member**, as JBA says all members are the same on that day.

# 8. Proposed next steps

1. Decide on the three questions in section 1.
2. Set the default to B at 0.25° and record the decision (architecture note, 22 December).
3. Keep the list of river basins in each event, which the code already does. Users can then still see the figures by river system.
4. Ask JBA about the missing population data for the five districts in Côte d'Ivoire, and whether its product covers urban flash floods.
5. Check the 1.0° cyclone distance on more storms in the January back-test.

# Annex: sources and reproduction

**New cases, field reports.** Malawi: [Malawi24, 19 March 2026](https://malawi24.com/2026/03/19/heavy-rains-floods-claims-13-lives-affect-9598-households-in-malawi-dodma/), [ACT Alliance, RRF 08/2026](https://actalliance.org/appeals-rapid-response-funds/rrf-08-2026-response-to-malawi-floods/). Honde: [Disasters Charter, activation 952](https://disasterscharter.org/activations/tropical-cyclone-honde-in-madagascar-activation-952-), [GDACS](https://www.gdacs.org/report.aspx?eventtype=TC&eventid=1001152), [UNFPA, March 2025](https://madagascar.unfpa.org/en/publications/situation-report-march-2025). Fytia: [Wikipedia](https://en.wikipedia.org/wiki/Cyclone_Fytia). Togo: [Septentrional, 5 October 2026](https://www.septentrional.tg/2026/10/05/inondations-dans-la-kara-des-sinistres-et-dimportants-degats-materiels/), [République Togolaise](https://www.republicoftogo.com/toutes-les-rubriques/societe/pres-d-une-centaine-de-sinistres-dans-la-binah). The sources of the other cases are in `validation/field_events.yaml`.

**Data.** JBA Flood Foresight, HydroBASINS, IBTrACS, ARC Flood Explorer archive (Freddy).

**Reproduce.** `scripts/save_case_data.py` · `scripts/ff_event_rasters_check.py --cases freddy_moz --download` · `scripts/compare_scenarios.py` · `docs/build_abc_report_figures.py` · `sh docs/build_reports.sh abc_comparison_report_dec2026`

:::
