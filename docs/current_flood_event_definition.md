# How a flood event is currently defined (legacy, `main` @ a901425)

> **TL;DR** — A flood event is one per **country**. It opens on the first day-0 nowcast where
> **any single pixel** of the ensemble-agreed JBA depth raster reaches **band 5 (≥ 0.20 m)**. It
> stays open while such days keep coming. It closes on the **4th consecutive day** with no such pixel.
> There is **no spatial grouping**: there are no basins or clusters, and no tropical-cyclone or rainfall logic.
> Two floods at opposite ends of the country on the same days are therefore *one* event.
> The event ID is its start date `YYYY_MM_DD`.

All logic is inline in `process_pipeline()` in `scripts/pipeline.py` (L161–710). Parameters live in `constants/constants.py`.

---

## 1. Input data

| Item | Value | Where |
|---|---|---|
| Hazard | JBA Flood Foresight depth GeoTIFFs, one per country, forecast day and ensemble member (`for_{iso}_ts_fe{YYYYMMDD}T0000Z_rd{YYYYMMDD}T0000Z_ens{NN}.tif`) | `utils/sftp.py::download_pipeline` |
| Pixel values | **Depth bands** 0…211. Band *b* is a 0.05 m depth class, so band 5 = 0.20 m (`constants/range_classes.csv`) | `N_BANDS = 211` |
| Resolution | ~1 arc-second (`TIF_RESOLUTION = 0.000277…°`, ≈30 m), EPSG:4326. Rasters are cropped to the flooded bbox: a 3×3 all-zero tile means "no flood" | constants L60 |
| Countries | `civ, mdg, moz, mwi, tgo, gha` | constants L3 |
| Day used for events | **Only forecast day 0** (the nowcast, `i_day == 0`). Days 1–10 are processed for display only | pipeline L296 |

**Ensemble agreement.** `utils/tif.py::tifs_2_tif_depth` (L551–814) works per pixel:
1. It takes the most frequent **non-zero** band across the ensemble members.
2. It keeps that band only if `count / n_members ≥ AGREEMENT_THRESHOLD` (0.5).

The result is the `*_{n}d_depth.tif` written to `data/{iso}/raster/buffer/`.

If only one member is non-empty, the file is copied as-is with no agreement step. That is always the case in **historic mode**, which downloads `ens00` only (pipeline L786).

---

## 2. Trigger (start of an event)

```python
# scripts/pipeline.py L288
above_threshold = max_band_value >= trigger_band_value      # TRIGGER_BAND_VALUE = 5 (0.20 m)
```

- `max_band_value = np.max(ensemble_agreement)` is taken over the **whole country raster**.
- The trigger is therefore "≥ 1 pixel anywhere in the country with ≥ 0.20 m on day 0".
- If the trigger fires and the country has no event ongoing (`dict_country['ongoing'] is False`), the code creates a new event JSON (`utils/event.py::initialize_event`) and flags country and year as ongoing (L446–509).

---

## 3. Temporal rules

```mermaid
stateDiagram-v2
    [*] --> NoEvent
    NoEvent --> Ongoing: day-0 max band ≥ 5  (create event YYYY_MM_DD)
    Ongoing --> Ongoing: day-0 max band ≥ 5  (append day, update max-depth, reset counter, delete _tmp)
    Ongoing --> Gap: max band < 5  (snapshot _tmp.json, counter=1)
    Gap --> Gap: max band < 5 and counter < 3  (counter += 1)
    Gap --> Ongoing: max band ≥ 5
    Gap --> NoEvent: max band < 5 and counter ≥ 3  (restore _tmp.json, ongoing=False)
```

- **Gap tolerance.** `N_DAYS_SINCE_LAST_THRESHOLD = 3` (CLI `-t`).
  1. On the first dry day, the event JSON is snapshotted to `_tmp.json` and the counter becomes 1.
  2. Dry days 2 and 3 take the counter to 2, then 3.
  3. On dry day 4 the test `counter >= 3` is true, so the event **closes on the 4th consecutive dry day**.
  - Equivalently: **up to 3 dry days are bridged**.
- **On close.** `_tmp.json` overwrites the event JSON (L386–387). This rolls the event back to its state at the last wet day, so gap days leave no trace. `ongoing` is then set to `False` on event, country and year (L395–402).
- **Duration.** `total_days_event` counts wet days only; gap days are excluded.
- **Missing data (historic mode).** Missing days are skipped and do **not** advance the gap counter. The run aborts after `MAX_DAYS_MISSING_DATA = 2` missing days (L782–816).
- **Cross-year events** stay in the start year's JSON (L315–325).
- **Concurrency.** Only **one** ongoing event per country can exist at a time; the gate is the boolean `dict_country['ongoing']`.

---

## 4. Spatial rules

**There are none beyond the country boundary.**
- No connected-component labelling, clustering, buffer distance, basins or admin grouping is used to *define* events.
- ADM0/1/2 aggregation (from JBA impact CSVs joined to `countries/{iso}_adm_shapefile.zip`, `utils/csv2geojson.py`) is for **reporting impacts only**.

Consequences:
- Simultaneous floods in, e.g., Cabo Delgado and Maputo are merged into one event.
- A flood that keeps being re-triggered somewhere in the country (rainy season) can produce one very long event.
- A tiny 30 m patch ≥ 0.20 m anywhere is enough to keep an event alive.

---

## 5. What an event stores

**Event ID.** The start date `YYYY_MM_DD`. The country is implied by the path, so there is no global ID.

| Level | Path | Content |
|---|---|---|
| Country | `data/{iso}/{iso}.json` | totals, `year_by_year`, `ongoing`, `ongoing_event_{year,month,day}`, `ongoing_event` |
| Year | `data/{iso}/events/{YYYY}/{iso}_{YYYY}.json` | `total_events_year`, `total_days_year`, `peak_event`, `event_by_event{start_date: …}` |
| Event | `data/{iso}/events/{YYYY}/{MM}/{DD}/{YYYY}_{MM}_{DD}.json` | `total_days_event`, `number_of_days_since_last_threshold`, `day_by_day[...]` (map, bbox, stats, ADM0/1/2 impacts), `peak_flood`, `peak_population`, `*_max` |
| Rasters | same folder | each wet day's `*_depth.tif`, `{iso}_{Y}_{M}_{D}_max_depth.tif` (pixel-wise max via `utils/tif.py::merge_tifs`) |
| GeoServer | workspace `flood_foresight` | one coverage store per tif, style `flood_depth_jba` |

---

## 6. Parameters (CLI → constant)

| Flag | Constant | Default | Meaning |
|---|---|---|---|
| `-d` | `TRIGGER_BAND_VALUE` | 5 | trigger band (0.20 m) |
| `-t` | `N_DAYS_SINCE_LAST_THRESHOLD` | 3 | dry days bridged before closing |
| `-at` | `AGREEMENT_THRESHOLD` | 0.5 | ensemble agreement |
| `-m` | `MAX_DAYS_MISSING_DATA` | 2 | historic-mode abort threshold |
| `-n` | `N_DAYS` | 11 | forecast days processed (only day 0 drives events) |

---

## 7. Quirks found while reading the code (not fixed in this branch)

1. **`utils/tif.py` L723**: when only one member is non-empty, `max_band_value = np.max(array)` uses the *last array read in the loop*, not necessarily the file that was copied. The trigger can then be evaluated on the wrong member.
2. **`scripts/pipeline.py::clean_buffer_impacts` (L75)** references `geo_client`, which is not a parameter. This raises a `NameError` when `geoserver=True`.
3. **`last_day_above_threshold`** is initialised (L476) but never updated.
4. **`Closing_an_event_once_it_is_over.patch`** (untracked, repo root) is **obsolete**. Its single line (`set_ongoing_event(json_path_event, json_file_event, False)` before closing) is already in commit `4dac52c`, and commit `a717d88` extended it. Do not apply it.
5. **Historic mode uses `ens00` only**, so there is no ensemble agreement in back-filled events.
6. The comment on `N_DAYS_SINCE_LAST_THRESHOLD` says "max number of days between 2 peaks". In practice up to 3 dry days are bridged, so the maximum distance between two wet days in one event is 4 days.
7. `utils/event.py::update_event_to_jsons` already keeps a dict `ongoing_event{start_date: …}`, which anticipates several concurrent events. The pipeline, however, still gates on a single boolean.

---

## 8. Not used today

- River basins (HydroBASINS or similar)
- Tropical-cyclone tracks (IBTrACS)
- Rainfall
- GloFAS: `utils/glofas.py` is a standalone, unreferenced download script that exits early
- Return periods for the hazard: `stochastic/` deals with loss AEP/AAL only

These are the gaps the new definition addresses; see `docs/new_flood_event_definition.pdf`.
