import time

import pandas as pd

from common import RUN_LABEL, get_json, same_as_latest, save_bytes

# Snapshots every tax parcel in New Rochelle and Scarsdale from Westchester
# County's DataHub tax parcel layer: address, owner, mailing address, property
# class, land / total assessed and full market value, year built, living area,
# bedrooms, baths, building style, heat and fuel, lot size, plus a centroid.
# The layer is NYS's statewide parcel file (assessment roll joined to county
# parcel geometry) cut to Westchester. It's replaced in place when NYS
# republishes, about yearly (the May 2026 release holds the 2025 roll), so old
# rolls and owners are lost unless saved.
#
# Checked daily; a file is saved only when its contents differ from the newest
# saved copy, so most runs save nothing (the same approach as zillow-scrape.py).
# That's why there's no `datetime` column: it would make every run's file
# differ. The key's timestamp is when the change was first seen.
#
# ArcGIS REST MapServer, no key. Returns at most 1,000 features per request, so
# ~22 pages, 1 second apart. robots.txt isn't served on giswww.westchestergov.com
# (checked 2026-11-29).

URL = 'https://giswww.westchestergov.com/arcgis/rest/services/DataHub_TaxParcels/MapServer/0/query'
HEADERS = {'User-Agent': 'Mozilla/5.0 (compatible; scheduled-jobs data collector)'}
PREFIX = 'westchester-tax-parcels/westchester-tax-parcels-'

# SWIS codes (NYS municipality codes) to collect, with the fewest parcels each
# should have, so a truncated layer fails instead of being saved.
# To add a municipality, add its SWIS here; the key doesn't change.
TOWNS = {
    '551000': ('New Rochelle', 14_000),  # 15,758 parcels on the 2025 roll
    '555001': ('Scarsdale', 5_300),      # 5,930
}
PAGE_SIZE = 1000


def centroid(geometry):
    """Area-weighted centroid (lon, lat) of a polygon's rings, holes included
    (they wind the other way, so their area is negative). Good enough to place a
    parcel on a map; not exact for multi-part parcels that straddle each other."""
    area = cx = cy = 0.0
    for ring in (geometry or {}).get('rings', []):
        for (x0, y0), (x1, y1) in zip(ring, ring[1:]):
            cross = x0 * y1 - x1 * y0
            area += cross
            cx += (x0 + x1) * cross
            cy += (y0 + y1) * cross
    if area == 0:
        return None, None
    return round(cx / (3 * area), 6), round(cy / (3 * area), 6)


def query(**params):
    params = {'f': 'json', **params}
    data = get_json(URL, params=params, headers=HEADERS, timeout=60, name='Westchester parcels')
    if 'error' in data:  # ArcGIS reports errors with HTTP 200
        raise RuntimeError(f'Westchester parcels query failed: {data["error"]}')
    return data


where = 'SWIS IN ({})'.format(', '.join(f"'{s}'" for s in TOWNS))
expected = query(where=where, returnCountOnly='true')['count']
print(f'{expected:,} parcels in {", ".join(n for n, _ in TOWNS.values())}')

rows = []
for offset in range(0, expected, PAGE_SIZE):
    page = query(
        where=where, outFields='*', orderByFields='OBJECTID',
        resultOffset=offset, resultRecordCount=PAGE_SIZE,
        returnGeometry='true', outSR=4326, geometryPrecision=6,
    )
    for feature in page['features']:
        row = dict(feature['attributes'])
        row['LONGITUDE'], row['LATITUDE'] = centroid(feature.get('geometry'))
        rows.append(row)
    time.sleep(1)

df = pd.DataFrame(rows)
if len(df) != expected or df['OBJECTID'].duplicated().any():
    raise RuntimeError(f'Westchester parcels: got {len(df):,} rows ({df["OBJECTID"].duplicated().sum()} duplicate), expected {expected:,}')
counts = df['SWIS'].value_counts()
for swis, (name, minimum) in TOWNS.items():
    if counts.get(swis, 0) < minimum:
        raise RuntimeError(f'Westchester parcels: only {counts.get(swis, 0):,} parcels for {name}, expected at least {minimum:,}')
    print(f'{name}: {counts[swis]:,} parcels, roll year {sorted(df.loc[df["SWIS"] == swis, "ROLL_YR"].dropna().unique().tolist())}')

# every field the layer has, lower-cased (SHAPE.AREA -> shape_area), plus the centroid
df.columns = [c.lower().replace('.', '_') for c in df.columns]
# stable order, so an unchanged layer gives a byte-identical file
df = df.sort_values(['swis_sbl_id', 'objectid'], kind='mergesort')
body = df.to_csv(index=False)

if same_as_latest(body, PREFIX):
    print('job run: parcels identical to newest saved copy, skipping upload')
    raise SystemExit(0)

save_bytes(body, f'{PREFIX}{RUN_LABEL}.csv', content_type='text/csv', label=f'{len(df):,} rows')
