"""One-off backfill of past BYU calendar events, for archive/byu-calendar-events.py.

The daily job snapshots the next 120 days. The API also still serves past
events (from 2017; it returned none for 2016), so this fetches them month by
month, from 2017-01 up to yesterday (Mountain time), and saves one CSV with the
daily job's columns to

    byu/backfill/byu-calendar-events-backfill-<RUN_LABEL>.csv

(outside the daily job's stem, so the freshness check doesn't mistake it for a
daily file). One row per event: the loose date filter returns some events in
more than one month, so each EventId is kept once, from the first month it came
back in, and only events starting before today are kept (later ones are the
daily job's).

robots.txt asks for Crawl-delay: 3600; this makes ~120 requests one minute
apart (--pause), about two hours. Each month's response is cached under
--cache, so a rerun after a failure picks up where it stopped.

    python tools/byu-calendar-backfill.py            # writes to S3
    DRY_RUN=1 python tools/byu-calendar-backfill.py  # writes under out/
"""
import argparse
import importlib.util
import json
import sys
import time
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / 'jobs'))
spec = importlib.util.spec_from_file_location('byu_calendar_events', ROOT / 'archive' / 'byu-calendar-events.py')
job = importlib.util.module_from_spec(spec)
spec.loader.exec_module(job)

from common import RUN_LABEL, RUN_TIME, save_csv  # noqa: E402

KEY = f'byu/backfill/byu-calendar-events-backfill-{RUN_LABEL}.csv'


def months(start, end):
    """(first day, last day) of each month from start's month through end, the
    last one cut off at end."""
    first = start.replace(day=1)
    while first <= end:
        following = (first + timedelta(days=32)).replace(day=1)
        yield first, min(following - timedelta(days=1), end)
        first = following


def main():
    parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    parser.add_argument('--start', default='2017-01-01', help='first month to fetch (yyyy-mm-dd)')
    parser.add_argument('--pause', type=float, default=60, help='seconds between requests')
    parser.add_argument('--cache', type=Path, default=ROOT / 'out' / 'byu-calendar-backfill-cache')
    args = parser.parse_args()
    args.cache.mkdir(parents=True, exist_ok=True)

    today = RUN_TIME.astimezone(job.MOUNTAIN).date()
    seen, events, fetched = set(), [], 0
    for first, last in months(date.fromisoformat(args.start), today - timedelta(days=1)):
        cached = args.cache / f'{first:%Y-%m}.json'
        if cached.exists() and json.loads(cached.read_text())['max_date'] == str(last):
            month = json.loads(cached.read_text())['events']
        else:
            if fetched:
                time.sleep(args.pause)
            month = job.fetch_events(first, last)
            fetched += 1
            cached.write_text(json.dumps({'max_date': str(last), 'events': month}))
        new = [e for e in month if e['EventId'] not in seen]
        seen.update(e['EventId'] for e in new)
        events.extend(new)
        print(f'{first:%Y-%m}: {len(month)} events, {len(new)} new, {len(events)} total')

    df = job.to_frame(events)
    df = df[df['start_mt'] < str(today)]
    if df.empty:
        raise RuntimeError('BYU calendar backfill found no past events; refusing to upload')
    print(f'{len(df)} past events from {df["start_mt"].min()} to {df["start_mt"].max()} (Mountain time); '
          f'{fetched} requests')
    save_csv(df, KEY)


if __name__ == '__main__':
    main()
