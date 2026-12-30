---
title: "Flood data storage: what takes the space, and a smaller event format"
subtitle: "Part 1: event files. The raster formats follow in January"
author: "Bertrand Delvaux"
date: "30 December 2026 (PACE plan, M2-1)"
---

# Summary

- The flood data of the six countries takes **37.4 GB** on ff.arc.int. **28 GB of it (75%) is one kind of file**: GeoJSON copies of the daily impacts. Neither our pipeline nor the FLE application reads them.
- The event files (JSON) are small on disk, but the application downloads one per country: 10.8 MB for Mozambique. A **compact format brings the six files from 26.7 MB to 1.1 MB**, with nothing lost.
- **Compressing the files on the web server** gives most of this gain for the download (26.7 MB to 1.2 MB), with one server setting and no change to our code.

Nothing has been changed or deleted on the server.

# 1. What takes the space

Sizes in MB, from the server's folder listings on 30 December 2026 (rounded to about 1%).

| | Files | CIV | GHA | MDG | MOZ | MWI | TGO | Total |
|-----------------|----|----|----|----|----|----|----|-----|
| Impact GeoJSON | 1,386 | 540 | 10,793 | 7,864 | 8,346 | 433 | 50 | **28,026** |
| Old test folders of 2023 (`2d`, `3d`, `prod`, `old`) | 4,445 | 48 | 0 | 273 | 3,101 | 381 | 0 | **3,802** |
| Depth maps | 933 | 21 | 28 | 87 | 2,796 | 152 | 7 | **3,090** |
| Impact CSV | 9,400 | 44 | 378 | 146 | 669 | 116 | 17 | **1,370** |
| Other rasters | 399 | 22 | 0 | 148 | 733 | 80 | 0 | **983** |
| Event files (JSON) and others | 589 | 5 | 25 | 14 | 63 | 7 | 1 | **115** |
| **Total** | **17,152** | **680** | **11,223** | **8,532** | **15,707** | **1,170** | **74** | **37,386** |

GeoServer keeps its own copy of the maps. It is not visible from outside and not counted here.

# 2. The GeoJSON copies

For each day of an event, the pipeline writes two GeoJSON files (population and losses) and copies them into the event folder. Each one repeats the full shapes of all the districts. One day takes about 100 MB in Ghana or Madagascar and 43 MB in Mozambique. The figures inside are already in the CSV file next to it.

**Test.** For one recent day in each country, I rebuilt the population GeoJSON from its CSV file and the district shapes in our repository. The districts, figures and shapes are the same as on the server in all six cases.

**One exception.** 161 of the 1,374 GeoJSON files in the event folders (3.7 GB) have no CSV file beside them. Most are the only copy of these figures on the server. They must be converted to CSV first.

**Proposal**

1. Stop copying the GeoJSON files into the event folders.
2. Convert the 161 files without CSV.
3. Then remove the copies. This frees about 27.8 GB.

Before step 3, Blessing and Biniam confirm that nobody at ARC uses these files, for example in QGIS.

# 3. The compact event format

**Why the files are large.** Every district row repeats the names of the country, region and district, for every day. Between 83% and 98% of the daily district rows contain only zeros. Each event is also stored three times: in its own file, in the year file and in the country file.

**What changes.** The names are stored once, at the top of the file. Each table keeps only the rows that are not zero.

```json
{"format": 2,
 "row_sets": [{"columns": ["ADM0_NAME", "ADM1_NAME"],
               "names": [["Mozambique", "Cabo Delgado"], ["Mozambique", "Gaza"], ...]}],
 ...
 "adm1": {"rows": 0, "v": [[1, 880, 634, 156]]}}
```

Here `[1, 880, 634, 156]` is row 1 (Gaza, counting from 0) with its values for the three depth levels. Every row that is not listed is 0. The figures are an example.

**Result** (MB):

| | Today | Today, compressed by the server | Compact | Compact and compressed |
|------------|------|------------|------|------------|
| Côte d'Ivoire | 1.44 | 0.05 | 0.12 | 0.02 |
| Ghana | 8.17 | 0.57 | 0.16 | 0.03 |
| Madagascar | 3.91 | 0.11 | 0.12 | 0.02 |
| Mozambique | 10.84 | 0.37 | 0.42 | 0.09 |
| Malawi | 2.14 | 0.07 | 0.25 | 0.04 |
| Togo | 0.21 | 0.01 | 0.02 | 0.004 |
| **Six country files** | **26.7** | **1.2** | **1.1** | **0.2** |
| Year and event files (121) | 55.4 | 2.5 | 3.2 | 0.6 |

**Nothing is lost.** All 127 files were converted to the compact format and back. The result is identical to the original, down to the order of the rows.

# 4. Decisions

| # | Decision | Why |
|--|-------------------|------------------------|
| S1 | **Same structure, only the tables change.** All other fields keep their name and place. | The application and the pipeline need one conversion function each, not a rewrite. |
| S2 | **Conversion when a file is read or written** (`utils/json.py`). The pipeline keeps working with the full tables. | The event logic does not change, so there is less risk. |
| S3 | **`format: 2` marks a compact file.** A file without it is read as before. | Old and new files can exist together during the change. |
| S4 | **All rows come back when a file is read, including those at 0.** | The report table of the application looks for each region and fails if one is missing. |
| S5 | **Room for the GloFAS version of each day** (`glofas_version`, see the GloFAS v5 decisions, G2). | The format changes only once. |

The conversion code exists and is tested (`utils/event_compact.py`). The pipeline does not use it yet.

# 5. Order of the change

1. **Web server:** switch on compression for JSON files in Apache (Blessing). It can be done at any time and helps at once.
2. **Application:** read both formats, and put it online first. Browsers can keep an old version of the application for some days, and an old version cannot read the new files.
3. **Pipeline:** write the compact format, a few days later.
4. **Existing files:** convert them with a script, after a backup.

# 6. Open points

| Point | Who |
|---------------------------|--------|
| Does anyone at ARC use the GeoJSON files, or the event JSON files outside the application? | Blessing, Biniam |
| Can the test folders of 2023 (3.8 GB) be archived and removed? The application does not read them | Blessing, Biniam |
| Free space on the server, and size of the GeoServer folder | Blessing |
| Raster formats: 4.1 GB of maps | Bertrand, 4 January |

Measured with `scripts/storage_footprint.py`, which can be run again after each step.
