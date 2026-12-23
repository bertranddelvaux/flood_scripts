---
title: "JBA rasters: what we have, what is missing"
subtitle: "ARC Flood Explorer · state of JBA's SFTP server on 23 December 2026"
---

## Summary

- **JBA deletes its old data, and the limit moves forward every day.** The complete daily record now starts on 21 December 2024. Nine days ago it started on 14 December 2024, and in January 2026 on 12 January 2024: each time about two years back.
- **This is the cause of the large 2024 gap.** Between January and December 2026, JBA removed 1,990 country-days, from 12 January to 20 December 2024. Our report of 14 December suspected a production problem at JBA. That was wrong for 2024.
- **What JBA still has is now saved** (one copy, on Bertrand's computer): all 4,640 day-0 rasters (1.9 GB) and the district impacts of the same days. We also saved 289 rasters that JBA no longer has, found in the event folders of ff.arc.int.
- **One day-0 raster in ten contains a flood:** 460 of 4,640. The other 4,180 have no flooded pixel.
- **Inside the two-year window the record is almost perfect:** 730 of 732 days in each country. The two missing days, 12 March 2025 and 11 April 2026, are the same in all six countries.
- **Still to be found: 1,917 country-days of 2024.** Blessing has pulled JBA's 2023/24 archive, which may contain them.

## 1. Day by day

![Day-0 rasters per country and day, 1 January 2022 to 22 December 2026. The two thin white lines are 12 March 2025 and 11 April 2026.](figures/jba_missing/timeline.png)

"Day 0" is the map of the day itself (forecast date equal to run date). It is the one used to define flood events. JBA delivers it at about 11:30 UTC. The 23 December map was not there yet at the time of the inventory (10:40 UTC), so the count stops at 22 December.

**Days with a day-0 raster on JBA / days in the period**

::: compact

| Country | 2022 | 2023 | 2024 | 2025 | 2026 (to 22 Dec) | Total on JBA | Saved from ff.arc.int |
|---|---|---|---|---|---|---|---|
| Côte d'Ivoire | 48 / 365 | 19 / 365 | 14 / 366 | 364 / 365 | 355 / 356 | 800 | + 42 |
| Ghana | 44 / 365 | 19 / 365 | 16 / 366 | 364 / 365 | 355 / 356 | 798 | + 60 |
| Madagascar | 0 / 365 | 18 / 365 | 18 / 366 | 364 / 365 | 355 / 356 | 755 | + 12 |
| Mozambique | 0 / 365 | 19 / 365 | 25 / 366 | 364 / 365 | 355 / 356 | 763 | + 95 |
| Malawi | 0 / 365 | 19 / 365 | 24 / 366 | 364 / 365 | 355 / 356 | 762 | + 80 |
| Togo | 0 / 365 | 18 / 365 | 25 / 366 | 364 / 365 | 355 / 356 | 762 | 0 |
| **All** | **92** | **112** | **122** | **2,184** | **2,130** | **4,640** | **+ 289** |

:::

For Mozambique we also hold seven days (14–20 December 2024, Cyclone Chido) that were saved from JBA on 14 December, before they were deleted.

## 2. What JBA has deleted

| Date of the check | First day of the complete record | Age |
|---|---|---|
| 12 January 2026 | 12 January 2024 | 731 days |
| 14 December 2026 | 14 December 2024 | 730 days |
| 23 December 2026 | 21 December 2024 | 732 days |

Three checks give the same picture: a day disappears when it is about two years old, rasters and impacts together, in the six countries at once. JBA has not confirmed the rule. JBA also told Blessing in a recent meeting that it wants to remove all files from the server, so the rest could go at any time.

| Country | Deleted in 2026 | Of which saved | Still to be found |
|---|---|---|---|
| Côte d'Ivoire | 334 | 31 | 303 |
| Ghana | 337 | 15 | 322 |
| Madagascar | 335 | 12 | 323 |
| Mozambique | 328 | 10 | 318 |
| Malawi | 328 | 5 | 323 |
| Togo | 328 | 0 | 328 |
| **All** | **1,990** | **73** | **1,917** |

**Before 12 January 2024**, the gaps already existed in January 2026, and we have no older check. But 223 of the rasters saved from ff.arc.int are from that period, for example Cyclone Freddy in February–April 2023. JBA did produce maps for those days, so deletion is the likely cause there too. Some old days are still on the server (June–November 2022, October 2023, late January–February 2024). We don't know why they were kept.

**What the saved copies cover.** ff.arc.int only keeps the days that belonged to a flood event. A day without a copy may have been dry or not: we cannot tell.

## 3. Rasters with and without a flood

Every raster was opened and its pixels counted. When there is no flood, JBA delivers a tiny file of 3 × 3 pixels, all zero.

::: compact

| Country | Rasters read | Without flood | **With a flood** | Share | Median flooded area | Largest flooded area |
|---|---|---|---|---|---|---|
| Côte d'Ivoire | 800 | 742 | **58** | 7 % | 23 km² | 417 km² (21 Aug 2025) |
| Ghana | 798 | 759 | **39** | 5 % | 37 km² | 449 km² (24 Jun 2026) |
| Madagascar | 755 | 712 | **43** | 6 % | 39 km² | 597 km² (2 Feb 2026) |
| Mozambique | 763 | 624 | **139** | 18 % | 1,508 km² | 23,334 km² (21 Jan 2026) |
| Malawi | 762 | 592 | **170** | 22 % | 257 km² | 1,926 km² (19 Mar 2026) |
| Togo | 762 | 751 | **11** | 1 % | 37 km² | 175 km² (21 Aug 2026) |
| **All** | **4,640** | **4,180** | **460** | **10 %** | 215 km² | |

:::

![Days with and without a flood per month, January 2025 to 22 December 2026.](figures/jba_missing/monthly.png)

- **2026 has far more flood days than 2025** in Mozambique (107 against 21) and Malawi (150 against 8).
- **Mozambique has the largest floods by far:** 94 % of all the flooded area, added over the days. It flooded without a break from 29 December 2025 to 10 April 2026 (103 days).
- **The trigger does not change the number of flood days.** The new definition starts from any flooded pixel, the current one from 0.2 m of water. All 460 rasters with a flood reach 0.2 m somewhere.

![Flooded area of each day-0 raster, 21 December 2024 to 22 December 2026.](figures/jba_missing/area.png)

**To check: Malawi, 10 May to 11 August 2026.** The map shows a flood for 94 days in a row, in the dry season, with an area that hardly moves (237 to 376 km² from 22 May to 4 August). It lies at the southern end of Lake Malawi and along the upper Shire. It looks like a high lake draining slowly rather than a flood. As it stands, it makes one very long event.

## 4. Other findings

- **The two missing days in the window have forecasts.** On 12 March 2025 and 11 April 2026, JBA's folders contain the ten forecast days, but not the day itself. The same happens on a few days of October 2023 to February 2024. The forecast made the day before could fill these days.
- **The forecasts are complete.** In the two-year window, every day with a day-0 raster has its ten forecast days with 51 members each. They are not saved: they take about 1 TB, against 1.9 GB for day 0.
- **Impacts without rasters in 2022:** 137 days in Côte d'Ivoire and 182 in Ghana have impact files but no raster. These impacts are now saved. One file is empty (Ghana, population, 13 June 2022).

## 5. Effect on the test cases

Days with a day-0 raster, for the field events used to test the flood event definition.

::: compact

| Case | Period replayed | JBA today | Our copy | Reported flood days covered |
|---|---|---|---|---|
| Freddy, Malawi | 1 Mar – 10 Apr 2023 | 0 / 41 | 23 / 41 | 14 / 20 |
| Freddy, Mozambique | 15 Feb – 10 Apr 2023 | 0 / 55 | 53 / 55 | 35 / 36 |
| **Gamane, Madagascar** | 20 Mar – 15 Apr 2024 | 0 / 27 | 11 / 27 | **10 / 10** |
| Akosombo dam, Ghana | 5 Sep – 15 Nov 2023 | 19 / 72 | 39 / 72 | 26 / 46 |
| Lomé, Togo | 15 May – 5 Jun 2024 | 0 / 22 | 0 / 22 | 0 / 5 |
| Abidjan, Côte d'Ivoire | 1 – 30 Jun 2024 | 0 / 30 | 0 / 30 | 0 / 11 |
| Chido, Mozambique | 14 – 31 Dec 2024 | 11 / 18 | 18 / 18 | 11 / 11 |
| The nine other cases (2025–2026) | | all but 3 days | all but 3 days | all but 1 day |

:::

**Gamane can now be tested**: its ten reported days are all there. Freddy in Malawi and Akosombo can be tested in part. Lomé and Abidjan 2024 depend on Blessing's archive.

## 6. Next steps

1. **Ask Blessing what the archive contains**, first for 11 February to 20 December 2024, then for 2022–2023. The day-0 files are enough, and they are small.
2. **Ask JBA** for its deletion rule, the date of the full clean-up, and whether it keeps a copy of what it removed.
3. **Keep the copy safe and up to date:** put it on ARC's storage (the S3 bucket planned by Blessing) and add each new day automatically. Day 0 took 1.7 GB in the last 12 months, and 0.1 GB in the 12 months before.
4. **Rebuild the event history from our own copy**, not from JBA's server: by mid-January, JBA will no longer have the first days of January 2025.

## Method

The server was listed on 23 December 2026, 10:35–10:47 UTC (`scripts/jba_inventory.py`), and compared with the inventory of 14 December and with the list of missing days produced on 12 January 2026. That list records missing folders, not missing day-0 files. The rasters were downloaded with `scripts/save_case_data.py` and `scripts/ff_event_rasters_check.py --not-on-jba`, and read with `scripts/jba_day0_stats.py`. Areas are measured on the full raster, not cut to the country border. The figures come from `docs/build_jba_missing_data_figures.py`. The day-by-day table is `validation/results/jba_day_by_day.csv` (local, not in the repository).
