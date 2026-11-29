"""Snapshot the public Giftful wish lists of a set of friends and family.

Giftful (https://giftful.com) only shows what's on a list right now, so a daily
snapshot is the only way to see what was added, removed, repriced or claimed.
Profile pages are a JavaScript app that reads a public GraphQL API at
api.giftful.com/graphql, which answers logged-out requests the same way the
page does. The queries below are trimmed copies of the page's own `Profile`
and `Wishes` queries.

Lists: the profile query returns every list, current and past. The site files a
list under "Past Lists" once its event date has gone by; `wishlist_past` follows
that rule (by UTC date, so it can flip a few hours early or late).

Claims: `item_claimed`, `item_quantity_claimed` and `item_claimed_at` are what a
logged-out visitor can see. Who claimed an item is never saved. Note that the
owner of a list is not meant to see these, so they spoil your own lists.

The usernames come from the GIFTFUL_USERNAMES secret (comma- or space-separated)
so they aren't in this public repo, and they and the list slugs are masked in
the Actions log. One row per wish per list. A profile that can't be read
(renamed, deleted, made private) doesn't stop the others being saved, but the
run still fails afterwards so it shows up.
"""
import os
import re
import time
from datetime import datetime

import pandas as pd
import requests

import common
from common import RUN_DATETIME, RUN_LABEL, RUN_TIME, save_csv

FRIENDS = [u for u in re.split(r'[\s,]+', os.environ.get('GIFTFUL_USERNAMES', '')) if u]
if not FRIENDS:
    raise RuntimeError('Set GIFTFUL_USERNAMES to the Giftful usernames to collect')

API = 'https://api.giftful.com/graphql'
PER_PAGE = 50
HEADERS = {
    # The site's load balancer returns 403 to non-browser User-Agents.
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0 Safari/537.36',
    'Origin': 'https://giftful.com',
    'Referer': 'https://giftful.com/',
}

PROFILE_QUERY = """
query Profile($username: String!) {
  user(username: $username) { id username }
  wishlists(username: $username) { id slug name date wishCount }
}"""

WISHES_QUERY = """
query Wishes($slug: String!, $page: Int!, $perPage: Int!) {
  wishes(wishlistSlug: $slug, page: $page, perPage: $perPage) {
    id name price quantity quantityClaimed acceptedOn url createdAt brand { name }
  }
}"""

COLUMNS = [
    'datetime', 'friend_id', 'wishlist_id', 'wishlist_name', 'wishlist_date',
    'wishlist_past', 'item_id', 'item_name', 'item_price', 'item_quantity',
    'item_claimed', 'item_quantity_claimed', 'item_claimed_at', 'item_store',
    'item_url', 'item_added_at',
]

session = requests.Session()
session.headers.update(HEADERS)


def mask(value):
    """Hide value wherever it appears later in the GitHub Actions log."""
    if value and os.environ.get('GITHUB_ACTIONS'):
        print(f'::add-mask::{value}', flush=True)


def gql(operation, query, variables):
    time.sleep(1)
    body = common.post(API, session=session, json={
        'operationName': operation, 'query': query, 'variables': variables,
    }).json()
    if body.get('errors'):
        raise RuntimeError(f'{operation} {variables}: {body["errors"]}')
    return body['data']


def list_date(value):
    """'12/25/2026' -> '2026-12-25'; None for lists without a date."""
    return datetime.strptime(value, '%m/%d/%Y').date().isoformat() if value else None


def friend_rows(username):
    data = gql('Profile', PROFILE_QUERY, {'username': username})
    if not data.get('user'):
        raise RuntimeError(f'no Giftful user {username!r}')
    wishlists = data.get('wishlists') or []
    for wishlist in wishlists:
        mask(wishlist['slug'])
    rows = []
    for wishlist in wishlists:
        wishes = []
        for page in range(1, 100):
            batch = gql('Wishes', WISHES_QUERY, {
                'slug': wishlist['slug'], 'page': page, 'perPage': PER_PAGE,
            })['wishes'] or []
            wishes += batch
            if len(batch) < PER_PAGE:
                break
        if len(wishes) < (wishlist.get('wishCount') or 0):
            raise RuntimeError(
                f'{username}/{wishlist["slug"]}: got {len(wishes)} wishes, '
                f'list says {wishlist["wishCount"]}')
        date = list_date(wishlist.get('date'))
        for w in wishes:
            claimed = w.get('quantityClaimed') or 0
            rows.append({
                'datetime': RUN_DATETIME,
                'friend_id': username,
                'wishlist_id': wishlist['slug'],
                'wishlist_name': wishlist.get('name'),
                'wishlist_date': date,
                'wishlist_past': bool(date) and date < RUN_TIME.date().isoformat(),
                'item_id': w['id'],
                'item_name': w.get('name'),
                'item_price': w.get('price'),
                'item_quantity': w.get('quantity'),
                'item_claimed': claimed > 0 or bool(w.get('acceptedOn')),
                'item_quantity_claimed': claimed,
                'item_claimed_at': w.get('acceptedOn'),
                'item_store': (w.get('brand') or {}).get('name'),
                'item_url': w.get('url'),
                'item_added_at': w.get('createdAt'),
            })
    print(f'{username}: {len(wishlists)} lists, {len(rows)} wishes')
    return rows


for username in FRIENDS:
    mask(username)

rows, failed = [], []
for username in FRIENDS:
    try:
        rows += friend_rows(username)
    except Exception as e:  # keep the other friends' lists
        print(f'{username}: FAILED: {e}')
        failed.append(username)

if len(failed) == len(FRIENDS):
    raise RuntimeError('Could not read any Giftful profile')

save_csv(pd.DataFrame(rows, columns=COLUMNS), f'giftful/giftful-wishlists-{RUN_LABEL}.csv')

if failed:
    raise RuntimeError(f'Saved the others, but could not read {len(failed)} of {len(FRIENDS)}: {", ".join(failed)}')
