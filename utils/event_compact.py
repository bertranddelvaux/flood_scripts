"""
Compact form of the event JSON files (country, year or event file). Not used by the pipeline yet.

The files repeat the names of every district for every day, and most rows are zeros. In the compact form:
    - each list of rows with band_1, band_5 and band_11 becomes {"rows": <n>, "v": [[position, b1, b5, b11], ...]};
    - the names are stored once, in "row_sets": {"columns": [...], "names": [[...], ...]};
    - a row that is not in "v" has 0 in the three bands.
Everything else is unchanged. `expand(compact(d)) == d`, with the rows in the same order. A file without "format" is in
the old form, and `expand` returns it as it is.
"""
FORMAT = 2
BANDS = ['band_1', 'band_5', 'band_11']


def _is_table(value) -> bool:
    if not (isinstance(value, list) and value and all(isinstance(r, dict) for r in value)):
        return False
    keys = list(value[0])
    return keys[-3:] == BANDS and len(keys) > 3 and all(list(r) == keys for r in value)


def compact(data: dict) -> dict:
    """Compact form of an event file. A file already compact is returned as it is."""
    if 'format' in data:
        return data
    sets, index = [], {}

    def walk(value):
        if _is_table(value):
            columns = list(value[0])[:-3]
            names = [[r[c] for c in columns] for r in value]
            key = repr((columns, names))
            if key not in index:
                index[key] = len(sets)
                sets.append({'columns': columns, 'names': names})
            bands = [[r[b] for b in BANDS] for r in value]
            return {'rows': index[key], 'v': [[i, *b] for i, b in enumerate(bands) if any(x != 0 for x in b)]}
        if isinstance(value, dict):
            return {k: walk(v) for k, v in value.items()}
        if isinstance(value, list):
            return [walk(v) for v in value]
        return value

    out = walk(data)
    return {'format': FORMAT, 'row_sets': sets, **out}


def expand(data: dict) -> dict:
    """Old form of an event file, whatever its form."""
    if 'format' not in data:
        return data
    if data['format'] != FORMAT:
        raise ValueError(f'Unknown event file format {data["format"]!r}')
    sets = data['row_sets']

    def walk(value):
        if isinstance(value, dict):
            if set(value) == {'rows', 'v'}:
                s = sets[value['rows']]
                rows = [{**dict(zip(s['columns'], n)), **dict.fromkeys(BANDS, 0)} for n in s['names']]
                for i, *bands in value['v']:
                    rows[i].update(zip(BANDS, bands))
                return rows
            return {k: walk(v) for k, v in value.items()}
        if isinstance(value, list):
            return [walk(v) for v in value]
        return value

    return {k: walk(v) for k, v in data.items() if k not in ('format', 'row_sets')}
