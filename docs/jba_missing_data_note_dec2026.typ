#set document(title: "Missing JBA flood maps", author: "Bertrand Delvaux")
#set page(paper: "a4", margin: (x: 20mm, top: 17mm, bottom: 17mm), numbering: "1", number-align: right)
#set text(font: "Charter", size: 10pt, lang: "en", region: "gb")
#set par(justify: true, leading: 0.6em, spacing: 1em)
#show heading: set text(size: 11.5pt)
#show heading: set block(above: 1.35em, below: 0.7em)
#show figure.caption: set text(size: 8.8pt)
#show figure.caption: set align(left)
#set figure(gap: 0.7em)
#show figure: set block(above: 1.2em, below: 1.2em)

#text(size: 18pt, weight: "bold")[Missing JBA flood maps]
#v(-0.55em)
Bertrand Delvaux, 23 December 2026

#v(0.5em)

This morning I went through everything that is left on JBA's SFTP server for our six countries. I only looked at the map of the day itself ("day 0"), since this is the one we use to define flood events.

JBA still has 4,640 of these maps, and 460 of them show a flood. The last two years are practically complete, but most of 2024 is gone, because JBA deletes its files after about two years. I have downloaded everything that remains. We still need to find up to 1,917 maps from 2024 (all countries together), and Blessing may already have them.

#figure(
  image("figures/jba_missing/note_timeline.svg", width: 100%),
  caption: [Day-0 maps from 1 January 2022 to 22 December 2026, one line per country. The first two colours are the maps still on JBA's server.],
)

= Why 2024 is missing

In my report of 14 December, I thought that JBA had not produced these maps. That was wrong. In January 2026, the continuous record started on 12 January 2024. On 14 December it started on 14 December 2024, and today it starts on 21 December 2024. A week of maps disappeared in nine days, in all six countries at once.

JBA has not confirmed this two-year limit. They did tell Blessing that they want to remove all the files from the server, so what is left could also go soon.

For 2022 and 2023, most maps were already absent in January and I have no older list to compare with. Some of them certainly existed: ff.arc.int still has copies for Cyclone Freddy, for instance. A few weeks from that period are still on the server, I don't know why.

Since 21 December 2024, only two days are missing, 12 March 2025 and 11 April 2026. They are the same in every country. JBA has the forecasts issued on those days, but not the map of the day.

= What we have now

#let g = table.cell.with(colspan: 3, align: center)
#figure(
  {
    set text(size: 9.2pt)
    table(
      columns: (1.5fr, 0.8fr, 1fr, 2.1fr, 0.9fr, 1fr, 1.1fr),
      align: (left, right, right, right, right, right, right),
      stroke: none,
      inset: (x: 5pt, y: 3.2pt),
      table.hline(stroke: 0.8pt),
      [], g[On JBA's server today], g[Deleted during 2026],
      table.hline(start: 1, end: 4, stroke: 0.4pt), table.hline(start: 4, end: 7, stroke: 0.4pt),
      [], [Maps], [With flood], [Largest flood], [Days], [Recovered], [Still missing],
      table.hline(stroke: 0.4pt),
      [Côte d'Ivoire], [800], [58], [417 km², 21 Aug 2025], [334], [31], [303],
      [Ghana], [798], [39], [449 km², 24 Jun 2026], [337], [15], [322],
      [Madagascar], [755], [43], [597 km², 2 Feb 2026], [335], [12], [323],
      [Mozambique], [763], [139], [23,334 km², 21 Jan 2026], [328], [10], [318],
      [Malawi], [762], [170], [1,926 km², 19 Mar 2026], [328], [5], [323],
      [Togo], [762], [11], [175 km², 21 Aug 2026], [328], [0], [328],
      table.hline(stroke: 0.4pt),
      [Total], [4,640], [460], [], [1,990], [73], [1,917],
      table.hline(stroke: 0.8pt),
    )
  },
)

I opened all 4,640 maps to count the flooded pixels. The other 4,180 are empty: when there is no flood, JBA sends a tiny file of 3 × 3 pixels filled with zeros. For the deleted days, my January list only gives the days that had a folder, so a few of them may never have had a map.

I also found 289 maps on ff.arc.int that JBA no longer has, 66 of them among the days deleted this year. Our server only kept the days that were part of a flood event, so for the other days we can't tell whether there was a flood or not.

Two countries stand out in 2026. Mozambique was flooded without interruption from 29 December 2025 to 10 April 2026. Malawi has 94 flood days in a row from 10 May to 11 August, in the middle of the dry season, and the flooded area barely changes from late May to early August. It is located at the southern end of Lake Malawi and along the upper Shire, so I suspect a high lake level rather than a real flood. I need to look into it, because as things stand it would count as one very long event.

#figure(
  image("figures/jba_missing/note_area.svg", width: 100%),
  caption: [Flooded area per day in Mozambique and Malawi since October 2025. The two scales are different.],
)

= What it changes for the test events

With the recovered maps, Cyclone Gamane (Madagascar, March 2024) can now be tested, as we have all ten days on which flooding was reported. Freddy is nearly complete in Mozambique (35 days out of 36) and partial in Malawi (14 out of 20). For the Akosombo dam spill in Ghana we have 26 days out of 46. For Lomé and Abidjan in 2024 we have nothing, so these two depend on Blessing's archive.

= Next steps

+ Check with Blessing whether the 2023/24 archive contains the missing maps, starting with 11 February to 20 December 2024.
+ Ask JBA when they plan to empty the server, and if they keep a copy of what they delete.
+ Move our copy to ARC's storage. For now it is only on my computer. All the day-0 maps still on JBA take 1.9 GB, so space is not an issue.
+ Save the new map every day, so that we no longer depend on what JBA keeps.
