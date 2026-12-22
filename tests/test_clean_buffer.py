"""clean_buffer_impacts must not delete the GeoServer layer of a depth map that an event uses."""
import os

os.environ.setdefault('JBA_USERNAME', 'test')
os.environ.setdefault('JBA_PASSWORD', 'test')

from scripts import pipeline  # noqa: E402


class FakeGeoClient:
    def __init__(self):
        self.deleted = []

    def delete_geotiff(self, filename):
        self.deleted.append(os.path.basename(filename))
        return True


def touch(*parts):
    path = os.path.join(*parts)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    open(path, 'w').close()


def test_event_day_map_layer_is_kept(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    buffer = ('data', 'moz', pipeline.RASTER_FOLDER, pipeline.BUFFER_FOLDER)
    in_event = 'for_moz_ts_fe20261220T0000Z_rd20261220T0000Z__2d_depth.tif'
    no_event = 'for_moz_ts_fe20261219T0000Z_rd20261219T0000Z__2d_depth.tif'
    forecast = 'for_moz_ts_fe20261221T0000Z_rd20261220T0000Z__2d_depth.tif'
    for f in (in_event, no_event, forecast):
        touch(*buffer, f)
    touch('data', 'moz', pipeline.EVENTS_FOLDER, '2026', '12', '20', in_event)
    os.makedirs(os.path.join('data', 'moz', pipeline.IMPACTS_FOLDER))
    geo = FakeGeoClient()

    # run date 2026_12_20 done, the pipeline cleans with the next day and n_days=1
    pipeline.clean_buffer_impacts('2026', '12', '22', list_countries=['moz'], n_days=1,
                                  geoserver=True, geo_client=geo)

    assert os.listdir(os.path.join(*buffer)) == []
    assert sorted(geo.deleted) == sorted([no_event, forecast])
