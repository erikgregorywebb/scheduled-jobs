import json
from datetime import datetime, timezone

import pandas as pd

from common import RUN_DATETIME, RUN_LABEL, get_json, save_csv

# Snapshots Con Edison's outage map (https://outagemap.coned.com/): customers
# out of power, customers served, outage count and estimated restoration time
# for every area it reports on. That's Westchester by municipality (New
# Rochelle, Scarsdale, ...) and NYC by borough and neighborhood. The map only
# shows what's out right now and is overwritten every 15-30 minutes, so these
# snapshots are the history.
#
# The map is a static page that reads JSON files: metadata.json names the
# newest data directory, which holds data.json (system totals) and one
# report_<region>.json per region. No key needed. robots.txt on
# outagemap.coned.com isn't served (checked 2026-11-29); one snapshot is
# 4 small requests.

BASE = 'https://outagemap.coned.com/resources/data/external/interval_generation_data'
HEADERS = {'User-Agent': 'Mozilla/5.0 (compatible; scheduled-jobs data collector)'}
REPORTS = ['westchester', 'nyc']

# sanity checks: areas that must be in each report, so a reorganised or broken
# feed fails instead of saving a partial file
REQUIRED = {
    'westchester': {'WESTCHESTER', 'NEW ROCHELLE CITY', 'SCARSDALE VILLAGE', 'YONKERS CITY'},
    'nyc': {'BRONX', 'BROOKLYN', 'MANHATTAN', 'QUEENS', 'STATEN ISLAND'},
}

COLUMNS = [
    'datetime', 'generated_at', 'data_directory', 'report', 'level', 'county', 'area_name',
    'customers_out', 'customers_served', 'outages', 'etr', 'etr_code', 'vast_majority',
    'etr_masking', 'page_mode', 'pause_publish', 'customers_out_extra',
]


def to_utc(value):
    """Con Ed's timestamps carry an Eastern offset (2026-11-28T23:20:00-0500);
    return them as UTC 'YYYY-mm-dd HH:MM:SS', or None if `value` isn't one."""
    try:
        return datetime.strptime(value, '%Y-%m-%dT%H:%M:%S%z').astimezone(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
    except (TypeError, ValueError):
        return None


def get(path):
    return get_json(f'{BASE}/{path}', headers=HEADERS, timeout=30, delays=(15, 30), name=f'Con Ed {path}')


directory = get('metadata.json')['directory']
summary = get(f'{directory}/data.json')['summaryFileData']
generated_at = to_utc(summary['date_generated'])
page_mode = summary.get('page_mode') or {}
print(f'data directory {directory}, generated {summary["date_generated"]}, mode {page_mode.get("mode")}')


def row(area, report, level, county):
    cust_a = area.get('cust_a') or {}
    etr = area.get('etr')
    extra = {k: v for k, v in cust_a.items() if k != 'val'}
    return {
        'report': report,
        'level': level,
        'county': county,
        'area_name': area.get('area_name'),
        'customers_out': cust_a.get('val'),
        'customers_served': area.get('cust_s'),
        'outages': area.get('total_outages'),
        'etr': to_utc(etr),
        # a code such as ETR-NULL when there's no estimated time
        'etr_code': None if to_utc(etr) else (etr or None),
        'vast_majority': area.get('vast_majority') or None,
        'etr_masking': area.get('etr_masking'),
        'customers_out_extra': json.dumps(extra) if extra else None,
    }


rows = [{
    'report': 'all', 'level': 'system', 'area_name': 'CON EDISON',
    'customers_out': summary['total_cust_a']['val'], 'customers_served': summary['total_cust_s'],
    'outages': summary['total_outages'],
}]

for report in REPORTS:
    areas = get(f'{directory}/report_{report}.json')['file_data']['areas']
    # report -> county (Westchester) or borough (NYC) -> municipality or neighborhood
    for top in areas:
        rows.append(row(top, report, 'report', None))
        for county in top.get('areas', []):
            rows.append(row(county, report, 'county', county.get('area_name')))
            for area in county.get('areas', []):
                rows.append(row(area, report, 'area', county.get('area_name')))
                if area.get('areas'):
                    raise RuntimeError(f'Con Ed {report}: {area.get("area_name")} has sub-areas; the feed has a new level')
    names = {r['area_name'] for r in rows if r['report'] == report}
    missing = REQUIRED[report] - names
    if missing:
        raise RuntimeError(f'Con Ed {report} report is missing {sorted(missing)}; found {len(names)} areas')

df = pd.DataFrame(rows)
df['datetime'] = RUN_DATETIME
df['generated_at'] = generated_at
df['data_directory'] = directory
df['page_mode'] = page_mode.get('mode')
df['pause_publish'] = page_mode.get('pausePublish')
df = df.reindex(columns=COLUMNS)
for col in ['customers_out', 'customers_served', 'outages']:
    df[col] = df[col].astype('Int64')

served = df.loc[df['level'] == 'county', 'customers_served'].sum()
if served < 3_000_000:
    raise RuntimeError(f'Con Ed counties add up to only {served:,} customers served; expected ~3.6 million')

print(df.groupby(['report', 'level']).size().to_string())
print(df.loc[df['level'] != 'area', ['report', 'area_name', 'customers_out', 'customers_served']].to_string(index=False))

save_csv(df, f'coned-outages/coned-outages-{RUN_LABEL}.csv')
