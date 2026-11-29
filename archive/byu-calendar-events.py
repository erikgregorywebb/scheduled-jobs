"""Upcoming events on the BYU calendar (calendar.byu.edu), next 120 days.

Paused 2026-11-29, before its first scheduled run: calendar.byu.edu answers
GitHub Actions runners with 403 Forbidden (with a bot or a browser
User-Agent), while serving other hosts. To schedule it again, move it back to
jobs/ and its entry in jobs.yml from `inactive` to `jobs` (stem
byu/byu-calendar-events-, workflow job_3, Daily).

The Events API (https://calendar.byu.edu/events-api) only serves the calendar
as it stands now, so each daily snapshot records events being added, moved,
re-priced or dropped. tools/byu-calendar-backfill.py uses the same functions
for the one-off backfill of past events.

Quirks found exploring the API (2026-11-29), not in its docs:
- A response holds at most 500 events, cut off silently.
- The date filter is loose: events a few days past the max date can come back.
- Times are Mountain local time ("yyyy-mm-dd HH:mm:ss"), not UTC.
- Each event carries ~14 page-styling fields (fonts, colours), dropped here.
- robots.txt asks for Crawl-delay: 3600. A 120-day window is usually one
  request; in the fall semester it passes 500 events and is split in halves,
  10s apart (about 3 requests).
"""
import html
import time
from datetime import timedelta
from zoneinfo import ZoneInfo

import pandas as pd

from common import RUN_DATETIME, RUN_LABEL, RUN_TIME, get_json, save_csv

URL = 'https://calendar.byu.edu/api/Events.json'
HEADERS = {'User-Agent': 'Mozilla/5.0 (compatible; scheduled-jobs data collector)'}
MOUNTAIN = ZoneInfo('America/Denver')
DAYS_AHEAD = 120
MAX_EVENTS = 500  # the API's silent cap on one response
KEY_PREFIX = 'byu/byu-calendar-events-'
SPLIT_PAUSE = 10  # seconds between requests when a window is split

# output column -> API field (and how to clean it)
TEXT = {
    'title': 'Title',
    'short_description': 'ShortDescription',
    'category_name': 'CategoryName',
    'location_name': 'LocationName',
    'price_description': 'PriceDescription',
    'tags_names': 'TagsNames',
    'dept_names': 'DeptNames',
    'img_alt': 'ImgAlt',
}
PLAIN = {
    'event_id': 'EventId',
    'category_id': 'CategoryId',
    'start_mt': 'StartDateTime',
    'end_mt': 'EndDateTime',
    'timezone': 'Timezone',
    'tags_ids': 'TagsIds',
    'dept_ids': 'DeptIds',
    'full_url': 'FullUrl',
    'more_information_url': 'MoreInformationUrl',
    'tickets_url': 'TicketsUrl',
    'img_url': 'ImgUrl',
}
FLAGS = {
    'all_day': 'AllDay',
    'is_free': 'IsFree',
    'tickets_exist': 'TicketsExist',  # " Yes" / " No"
    'is_published_not_main_calendar': 'IsPublishedNotMainCalendar',
}
PRICES = {'low_price': 'LowPrice', 'high_price': 'HighPrice'}
COLUMNS = [
    'event_id', 'title', 'short_description', 'category_id', 'category_name',
    'start_mt', 'end_mt', 'all_day', 'timezone', 'location_name',
    'low_price', 'high_price', 'price_description', 'is_free', 'tickets_exist', 'tickets_url',
    'tags_ids', 'tags_names', 'dept_ids', 'dept_names', 'is_published_not_main_calendar',
    'full_url', 'more_information_url', 'img_url', 'img_alt', 'extracted_at',
]


class TooManyEvents(RuntimeError):
    """A response hit the API's 500-event cap, so it is probably truncated."""


def fetch_window(min_date, max_date):
    """Events the API returns for one min_date..max_date request (dates or
    yyyy-mm-dd). Raises if the response isn't a list of events, and
    TooManyEvents if it hit the cap."""
    params = {'categories': 'all', 'event[min][date]': str(min_date), 'event[max][date]': str(max_date)}
    events = get_json(URL, params=params, headers=HEADERS, timeout=120, name=f'BYU calendar {min_date}..{max_date}')
    if not isinstance(events, list):
        raise RuntimeError(f'BYU calendar returned {type(events).__name__}, not a list of events')
    if len(events) >= MAX_EVENTS:
        raise TooManyEvents(f'BYU calendar returned {len(events)} events for {min_date}..{max_date}, the API cap')
    for event in events:
        if not isinstance(event, dict) or not event.get('EventId') or not event.get('StartDateTime'):
            raise RuntimeError(f'BYU calendar event is missing EventId or StartDateTime: {str(event)[:200]}')
    return events


def fetch_events(min_date, max_date):
    """Every event for min_date..max_date (dates), splitting the window in
    halves while a response hits the cap. The date filter is loose, so split
    windows overlap; events are kept once, by EventId, in the order returned."""
    try:
        return fetch_window(min_date, max_date)
    except TooManyEvents:
        if min_date >= max_date:
            raise
    middle = min_date + (max_date - min_date) // 2
    print(f'{min_date}..{max_date} hit the {MAX_EVENTS}-event cap; splitting at {middle}')
    first = fetch_events(min_date, middle)
    time.sleep(SPLIT_PAUSE)
    second = fetch_events(middle + timedelta(days=1), max_date)
    seen, events = set(), []
    for event in first + second:
        if event['EventId'] not in seen:
            seen.add(event['EventId'])
            events.append(event)
    return events


def clean(value):
    return value.strip() if isinstance(value, str) else value


def flag(value):
    value = clean(value)
    if value in (None, ''):
        return None
    lowered = str(value).lower()
    if lowered in ('true', 'yes'):
        return True
    if lowered in ('false', 'no'):
        return False
    raise RuntimeError(f'BYU calendar returned an unexpected true/false value: {value!r}')


def to_frame(events):
    """One row per event, in COLUMNS order (extracted_at = RUN_DATETIME)."""
    rows = []
    for event in events:
        row = {col: clean(event.get(field)) or None for col, field in PLAIN.items()}
        row.update({col: html.unescape(clean(event.get(field)) or '') or None for col, field in TEXT.items()})
        row.update({col: flag(event.get(field)) for col, field in FLAGS.items()})
        row.update({col: pd.to_numeric(clean(event.get(field)) or None) for col, field in PRICES.items()})
        rows.append(row)
    df = pd.DataFrame(rows, columns=COLUMNS)
    df['extracted_at'] = RUN_DATETIME
    # fail on a format change rather than save unparseable times
    for col in ('start_mt', 'end_mt'):
        pd.to_datetime(df[col], format='%Y-%m-%d %H:%M:%S')
    return df


if __name__ == '__main__':
    today = RUN_TIME.astimezone(MOUNTAIN).date()
    events = fetch_events(today, today + timedelta(days=DAYS_AHEAD))
    # BYU always has something on in the next four months; none means a broken API
    if not events:
        raise RuntimeError('BYU calendar returned no events for the next 120 days; refusing to upload')
    df = to_frame(events)
    print(f'{len(df)} events from {df["start_mt"].min()} to {df["start_mt"].max()} (Mountain time)')
    save_csv(df, KEY_PREFIX + RUN_LABEL + '.csv')
