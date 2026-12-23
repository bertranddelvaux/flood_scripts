---
title: "JBA Flood Foresight archive: data availability and gaps"
subtitle: "ARC Flood Explorer · flood event definition validation · 14 December 2026"
---

> **Correction, 23 December 2026.** The gap of 11 February – 13 December 2024 does not come from a production problem at JBA. JBA deletes its files when they are about two years old, and these days were still on the server in January 2026. See `jba_missing_data_dec2026.md`, which replaces this report for the state of the archive.

## Summary

- The JBA SFTP archive has a **complete daily record only from 14 December 2024**. Since then, only two days are missing (12 March 2025 and 11 April 2026), on the same dates in all six countries.
- Before that, the archive is almost empty. Madagascar, Mozambique, Malawi and Togo have **no raster before 14 October 2023**. Ghana and Côte d'Ivoire have about 45 scattered days in 2022.
- Missing GloFAS data **cannot explain** the gap. The public GloFAS v4 forecast archive has every day from 26 July 2023. Over the 507 days from 26 July 2023 to 13 December 2024, JBA has a day-0 raster on only 22 to 33 days per country (93–96 % missing). We downloaded GloFAS forecasts for four of these dates, and all four contain real river discharge.
- In 2022, the JBA archive has **impact files without a raster** on 137 days (Côte d'Ivoire) and 182 days (Ghana). This suggests the model ran on those days and only the rasters are missing.
- As a result, only **5 of the 12 field events** used to validate the new flood event definition can be scored, and only 2 of the 6 tropical cyclone cases. Freddy, Gamane, Akosombo, Lomé 2024 and Abidjan 2024 cannot be tested.

## 1. Method

**JBA.** `scripts/jba_inventory.py` lists every `{country}/raster/YYYY/MM/DD` and `{country}/impacts/YYYY/MM/DD` folder on `sftp.floodforesight.com`. For each country and calendar day, it records whether the day-0 `ens00` depth raster (`fe{date}T0000Z_rd{date}`) is there. This is the raster the flood event definition uses. The output is in `validation/results/jba_inventory.csv` (one row per country and day) and `jba_gaps.csv`.

**GloFAS.** `scripts/glofas_availability_check.py` has two checks against the Copernicus Early Warning Data Store (EWDS):

1. **Catalogue:** the forecast days listed per month for GloFAS v4.
2. **Download:** a control forecast at 24 h lead time over a small box, for four dates with no JBA raster in any country. The file is decoded and its river discharge values are read.

## 2. JBA archive, day by day

![Day-0 JBA raster availability per country, against the GloFAS v4 public archive. Black boxes: the replay windows of the 12 validation cases.](figures/jba_availability.png)

| Country | First day-0 raster | 2022 | 2023 | 2024 | 2025 | 2026 (to 14 Dec) |
|---|---|---|---|---|---|---|
| Côte d'Ivoire | 10 Jun 2022 | 48 / 365 | 19 / 365 | 21 / 366 | 364 / 365 | 347 / 348 |
| Ghana | 10 Jun 2022 | 44 / 365 | 19 / 365 | 23 / 366 | 364 / 365 | 347 / 348 |
| Madagascar | 14 Oct 2023 | — | 18 / 365 | 25 / 366 | 364 / 365 | 347 / 348 |
| Mozambique | 14 Oct 2023 | — | 19 / 365 | 32 / 366 | 364 / 365 | 347 / 348 |
| Malawi | 14 Oct 2023 | — | 19 / 365 | 31 / 366 | 364 / 365 | 347 / 348 |
| Togo | 15 Oct 2023 | — | 18 / 365 | 32 / 366 | 364 / 365 | 347 / 348 |

Days with a day-0 raster / days in the year.

**Main gaps (gaps of 3 days or more, from `jba_gaps.csv`):**

| Period | Length | Countries |
|---|---|---|
| 1 Jan – 13 Oct 2023 | 286 days | MDG, MOZ, MWI, TGO (nothing earlier on the server) |
| 12 Nov 2022 – 13 Oct 2023 | 336 days | CIV, GHA |
| 3 Nov 2023 – 25 Jan / 6 Feb 2024 | 84–96 days | all six |
| **11 Feb 2024 – 13 Dec 2024** | **307 days** | **all six** |

Because the gaps start and end on the same or nearly the same days in all six countries, the cause looks like an archive or production problem at JBA, not something local to one country.

## 3. GloFAS over the same period

| Check | Result |
|---|---|
| EWDS catalogue, GloFAS v4 forecasts | every day from **26 Jul 2023** (v4 go-live) to today |
| JBA day-0 rasters, 26 Jul 2023 – 13 Dec 2024 (507 days) | 22 (CIV), 24 (GHA), 25 (MDG), 33 (MOZ), 32 (MWI), 32 (TGO) days |
| GloFAS v4 download, 1 Oct 2023 (Mozambique box) | OK · 1,269 river cells · peak 4,045 m³/s |
| GloFAS v4 download, 28 Mar 2024 (Madagascar box, Gamane) | OK · 9,475 river cells · peak 3,452 m³/s |
| GloFAS v4 download, 15 Jun 2024 (Abidjan box) | OK · 313 river cells · peak 267 m³/s |
| GloFAS v4 download, 15 Sep 2024 (Lomé box) | OK · 286 river cells · peak 5,282 m³/s |

**Limit of this check:** GloFAS v3.1 was the operational version before 26 July 2023, and it is no longer in the public archive. So for January–July 2023, which includes Freddy, this check cannot show whether GloFAS had data. It can only say that the 2023–2024 gap continues well past the date from which GloFAS is provably complete.

**Note for the GloFAS v5 work:** GloFAS v5.0 was released on 9 December 2026. GloFAS v4 forecasts continue as `version_4_0_legacy` for 10 months, and EWDS requests now accept one system version only.

## 4. Impact on the validation of the flood event definition

| Case | Country | Window | JBA days | Scored? |
|---|---|---|---|---|
| Freddy | MWI | 1 Mar – 10 Apr 2023 | 0 / 41 | no |
| Freddy | MOZ | 15 Feb – 10 Apr 2023 | 0 / 55 | no |
| Gamane | MDG | 20 Mar – 15 Apr 2024 | 0 / 27 | no |
| Chido | MOZ | 8 – 31 Dec 2024 | 18 / 24 | no (below 80 %) |
| Dikeledi | MOZ | 6 – 31 Jan 2025 | 26 / 26 | yes |
| Jude | MOZ | 3 – 31 Mar 2025 | 28 / 29 | yes |
| Akosombo / Kpong dam spill | GHA | 5 Sep – 15 Nov 2023 | 19 / 72 | no |
| South Mozambique floods | MOZ | 5 Jan – 15 Feb 2026 | 42 / 42 | yes |
| Lomé floods | TGO | 15 May – 5 Jun 2024 | 0 / 22 | no |
| Abidjan floods | CIV | 1 – 30 Jun 2024 | 0 / 30 | no |
| Central Region and Accra floods | GHA | 12 Jun – 8 Jul 2026 | 27 / 27 | yes |
| Abidjan floods | CIV | 15 Jun – 8 Jul 2026 | 24 / 24 | yes |

**About Freddy:** Freddy also hit Madagascar, Mauritius and Réunion. Adding those countries does not help:

- Madagascar has no JBA raster before October 2023.
- Mauritius and Réunion are not Flood Explorer countries, so JBA produces no rasters for them.
- TCE damage data (KAC) can describe what was affected, but the flood event definition needs JBA flood rasters as input to detect an event at all.

## 5. Request to JBA

1. **Rasters for the validation windows**, at least day-0 `ens00` per day, in this order of priority:
   - **Freddy:** 15 Feb – 10 Apr 2023, MOZ, MWI, MDG
   - **Gamane:** 20 Mar – 15 Apr 2024, MDG
   - **Akosombo:** 5 Sep – 15 Nov 2023, GHA
   - **Abidjan:** 1 – 30 Jun 2024, CIV
   - **Lomé:** 15 May – 5 Jun 2024, TGO
   - **Chido:** 8 – 13 Dec 2024, MOZ
2. **The reason for the gaps**, and whether the rasters still exist on JBA's side, in particular for 3 Nov 2023 – 13 Dec 2024. GloFAS v4 had every day in that period, and in 2022 impact files exist on many days that have no raster.
3. **Whether the two single missing days** (12 Mar 2025, 11 Apr 2026) can be filled.

*Reproduce:* `set -a; . ./.env; set +a; python scripts/jba_inventory.py` · `python docs/build_data_gap_figure.py` · `python scripts/glofas_availability_check.py --catalogue 2023 2024` · `sh docs/build_reports.sh jba_data_availability_dec2026`
