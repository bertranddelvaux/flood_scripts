#set document(title: "GloFAS v5: what changes for ARC", author: "Bertrand Delvaux")
#set page(paper: "a4", margin: (x: 20mm, top: 17mm, bottom: 17mm), numbering: "1", number-align: right)
#set text(font: "Charter", size: 10pt, lang: "en", region: "gb")
#set par(justify: true, leading: 0.6em, spacing: 1em)
#show heading: set text(size: 11.5pt)
#show heading: set block(above: 1.15em, below: 0.6em)
#show figure.caption: set text(size: 8.8pt)
#show figure.caption: set align(left)
#set figure(gap: 0.6em)
#show figure: set block(above: 1.1em, below: 1.1em)
#show link: set text(fill: rgb("#1f5f99"))

#text(size: 18pt, weight: "bold")[GloFAS v5: what changes for ARC]
#v(-0.55em)
Bertrand Delvaux, 28 December 2026

#v(0.4em)

GloFAS is the Copernicus system that forecasts river flow every day for the whole world. JBA uses it to choose the flood maps it sends us. Version 5 replaced version 4 on 9 December 2026. Version 4 is still produced beside it, but only for ten months, so until about October 2027.

I compared the two versions on seven days of December in our six countries. *The rivers are the same, but the amount of water in them is very different.* The flow levels that define a "5-year" or a "20-year" flood have changed too. The new flows must never be used with the old levels.

*The most urgent point is to ask JBA which version is behind our maps today.* One flood of last week suggests that they may already have moved to version 5.

= What is new in version 5

#figure(
  {
    set text(size: 9.2pt)
    table(
      columns: (1.05fr, 1.6fr, 2.6fr),
      align: left,
      stroke: none,
      inset: (x: 5pt, y: 3.2pt),
      table.hline(stroke: 0.8pt),
      [], [Version 4], [Version 5],
      table.hline(stroke: 0.4pt),
      [Grid and rivers], [about 5 km, daily], [the same],
      [Calibration], [about 2,000 gauging stations], [5,379 stations],
      [River model], [], [better flood waves in flat rivers, new reservoir model],
      [Past rainfall], [ERA5], [ERA5 without its false extremes (mainly tropics)],
      [Flood levels], [own set], [new set, to be used only with version 5],
      table.hline(stroke: 0.8pt),
    )
  },
)

= What we see in our countries

#figure(
  image("figures/glofas_v5/rivers.svg", width: 100%),
  caption: [Average river flow on seven days between 10 and 27 December 2026, about 60 km above the mouth. On the right, how many times higher (×) or lower (÷) version 5 is. The scale is logarithmic.],
)

The change goes in both directions. Along the large rivers, one version is at least twice the other in 43% of the places in Ghana and up to 74% in Mozambique. It is the dry season in West Africa, and small flows make such ratios larger. This doesn't tell us which version is right: for that we need river gauges or known floods.

The flood levels moved as well, for example on the Shire at Chikwawa, in Malawi:

#figure(
  {
    set text(size: 9.2pt)
    table(
      columns: (2.2fr, 1fr, 1fr, 1fr, 1.5fr),
      align: (left, right, right, right, right),
      stroke: none,
      inset: (x: 5pt, y: 3.2pt),
      table.hline(stroke: 0.8pt),
      [Flow in m³/s], [2-year flood], [5-year flood], [20-year flood], [Flow on 27 December],
      table.hline(stroke: 0.4pt),
      [Version 4], [2,031], [2,707], [3,583], [1,598],
      [Version 5], [1,630], [2,037], [2,566], [1,415],
      table.hline(stroke: 0.8pt),
    )
  },
)

With the old levels, a 20-year flood in version 5 (2,566) would not even count as a 5-year flood (2,707).

= Step 1: the JBA maps

JBA prepares flood maps in advance for each small basin. Every day, it compares the GloFAS flow with the flood levels of the basin and picks the matching map. So a new GloFAS version can change where and when our maps show a flood, even if JBA changes nothing else. In April 2025, JBA presented its move to version 4 and listed version 5 as a next step.

The current flood in Mozambique gives a first hint. On 25 and 26 December, the JBA map shows water on a small tributary of the Save. Version 5 has a sudden flow there, version 4 almost nothing.

#figure(
  image("figures/glofas_v5/save_tributary.svg", width: 100%),
  caption: [Small tributary of the Save (about 140 km²), near 21.4°S, 33.4°E.],
)

One case is not a proof, and the JBA map comes a day after the flow. But if JBA has changed version, the maps before and after are not directly comparable. This matters for the event history, the new event definition and any payout level based on past maps. *Our questions for JBA:*

+ Which GloFAS version is behind our maps today? If it is version 5, since which day?
+ Did you recalculate the flood levels with version 5?
+ Which version was used for each period of our archive, since 2022?
+ Can you run version 5 on past floods, so that the whole history is on the same basis?

= Step 2: our own trigger

ARC could also read GloFAS directly, as a check on the JBA maps. The data is free. We would need:

- *A daily download.* It works, but Copernicus says that its data store is not meant for urgent operational use. For a trigger, we should ask for a more reliable channel.
- *The version 5 flood levels.* They are published as separate files. The ECMWF website was down today, so I don't have them yet.
- *A link between rivers and basins.* In 74% of the 230 basins I checked, GloFAS and our basin map agree on the area drained, within 10%. The others need a correction.

= Step 3: replacing the JBA maps

GloFAS gives a flow, not a flood map. Copernicus also has free flood depth maps, but they are coarser than JBA's (90 m instead of 30 m), start at the 10-year flood and leave out basins under 500 km², like the tributary above. I would not plan a replacement before testing it on known floods.

= Next steps

+ Send the four questions to JBA (Blessing, could you do it?).
+ Design how our system handles both versions (29 December), and record the version with every map and event.
+ Get the version 5 flood levels, and compare both versions on past floods with field reports.

#pagebreak()

= Annex: technical details

#set text(size: 9.2pt)

*Data.* Early Warning Data Store (EWDS), dataset `cems-glofas-forecast`: control forecast, IFS forcing, 24 h lead time, `version_4_0_legacy` and `version_5_0`, forecasts of 10, 15, 20, 24, 25, 26 and 27 December 2026. Upstream area of both versions. Script: `scripts/glofas_v4_v5_compare.py`.

*Large rivers.* Cells with an upstream area of at least 5,000 km². The factor-of-two shares use the seven-day mean and count a cell when either version has 10 m³/s or more. The ratios use cells with at least 1 m³/s in both.

#figure(
  table(
    columns: (1.4fr, 1fr, 1fr, 1fr, 1fr, 1.3fr),
    align: (left, right, right, right, right, right),
    stroke: none,
    inset: (x: 5pt, y: 3pt),
    table.hline(stroke: 0.8pt),
    [], [Cells compared], [v5 at least 2× higher], [v5 at least 2× lower], [Median v5 / v4], [Basins within 10%],
    table.hline(stroke: 0.4pt),
    [Côte d'Ivoire], [287], [32%], [39%], [0.72], [25 of 32],
    [Ghana], [371], [26%], [17%], [1.34], [29 of 34],
    [Madagascar], [721], [34%], [39%], [0.96], [45 of 54],
    [Mozambique], [1089], [48%], [25%], [1.12], [62 of 89],
    [Malawi], [229], [15%], [31%], [0.87], [7 of 16],
    [Togo], [44], [48%], [0%], [1.59], [3 of 5],
    table.hline(stroke: 0.8pt),
  ),
)

*Forecasts.* Version 5 also has a single forecast driven by ECMWF's AI weather model (AIFS). Not used here.

*River network.* The upstream area is identical in all 6.2 million land cells of the world. I did not compare the drainage direction files.

*Basins.* HydroBASINS level 6, polygons of at least 2,000 km² drained and mostly inside the country, coastal basins left out. `UP_AREA` is compared with the largest GloFAS upstream area inside the polygon. At a confluence, a 5 km cell can belong to the larger river next door, which probably explains the large differences (not checked one by one).

*Our code.* `utils/glofas.py` asks for v4 thresholds with a product type that EWDS no longer lists. It has to be rewritten (planned for 5 January). Since 14 December, EWDS accepts one version per request and the value `operational` is gone.

*Not confirmed today.* The ECMWF documentation site was down. According to a search engine's copy, the v5 levels come from the years 1980 to 2025, with an adjustment for trends, and ERA5 rainfall is less reliable in Central Africa. To check when the site is back.

*Sources*

- Copernicus, _GloFAS v5: the next major release_, April 2026: #link("https://global-flood.emergency.copernicus.eu/media/events/9/grimaldistefania_5thcemsgffm_glofasv5_glofasv5_v3_20042026_qfxnzxv.pdf")[slides]. The number of v4 stations is derived from its "+169%".
- EWDS notices of 14 December 2026 (versions, ten months of v4) and 1 February 2024 (operational use): #link("https://ewds.climate.copernicus.eu/datasets/cems-glofas-forecast")[dataset page].
- Hooker et al. (2023), _Nat. Hazards Earth Syst. Sci._ 23, 2769–2785: #link("https://doi.org/10.5194/nhess-23-2769-2023")[how Flood Foresight uses GloFAS], section 3.2.
- JBA, _Updates from Flood Foresight_, 3 April 2025: #link("https://global-flood.emergency.copernicus.eu/media/events/8/7-griffith_helen_globalflood25_jba_foresight_update.pdf")[slides].
- Flood levels in Malawi: station files of the Netherlands Red Cross (#link("https://github.com/rodekruis/NRW-seed-data")[NRW-seed-data], station G5694), which state that they are the GloFAS thresholds. Not checked against the ECMWF files.
- Copernicus flood hazard maps: #link("https://jeodpp.jrc.ec.europa.eu/ftp/jrc-opendata/CEMS-GLOFAS/flood_hazard/README.txt")[description] by the Joint Research Centre.
