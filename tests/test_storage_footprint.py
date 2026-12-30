from scripts.storage_footprint import kind, parse_listing


def test_parse_listing_reads_files_and_folders():
    html = ('<td><a href="/data/">Parent Directory</a></td><td>&nbsp;</td><td align="right">  - </td>'
            '<td><a href="events/">events/</a></td><td align="right">2026-12-30 00:00  </td><td align="right">  - </td>'
            '<td><a href="moz.json">moz.json</a></td><td align="right">2026-12-30 00:00  </td><td align="right"> 10M</td>')
    assert parse_listing(html) == [('events/', 0), ('moz.json', 10 << 20)]


def test_kind_puts_the_old_folders_apart():
    assert kind('moz/prod/events/2023/a_depth.tif') == 'old test folders'
    assert kind('moz/events/2026/12/24/a__2d_depth.tif') == 'depth maps'
    assert kind('moz/events/2026/12/24/a_economic_impacts.geojson') == 'impact GeoJSON'
