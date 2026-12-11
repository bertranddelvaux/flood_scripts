"""
Download only the day-0 'ens00' JBA raster of a country/date into the events-v2 cache, without touching the
legacy buffer folders (unlike utils/sftp.py::download_pipeline, which also fetches impacts into data/).
According to JBA, all ensemble members are identical on forecast day 0 (see process_pipeline_historic).
"""
import datetime as dt
import os

from events.runner import DAILY_CACHE


def fetch_day0(iso: str, date: dt.date, cache: str = DAILY_CACHE, sftp=None) -> str | None:
    """Return the local path of the day-0 ens00 tif (downloaded if needed), or None if not on the server."""
    folder = os.path.join(cache, iso)
    os.makedirs(folder, exist_ok=True)
    tag = f'fe{date:%Y%m%d}T0000Z_rd{date:%Y%m%d}'
    local = [f for f in os.listdir(folder) if tag in f and 'ens00' in f]
    if local:
        return os.path.join(folder, local[0])
    own = sftp is None
    if own:
        sftp = connect()
    try:
        remote = f'{iso}/raster/{date:%Y}/{date:%m}/{date:%d}'
        try:
            names = [a.filename for a in sftp.listdir_attr(remote)]
        except FileNotFoundError:
            return None
        names = [n for n in names if tag in n and 'ens00' in n and 'Agreement' not in n]
        if not names:
            return None
        path = os.path.join(folder, names[0])
        sftp.get(f'{remote}/{names[0]}', path)
        return path
    finally:
        if own:
            sftp.close()


def connect():
    import pysftp
    from interface.connection import HOSTNAME, USERNAME, PASSWORD, cnopts
    return pysftp.Connection(host=HOSTNAME, username=USERNAME, password=PASSWORD, cnopts=cnopts)
