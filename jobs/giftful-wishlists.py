"""Snapshot the public Giftful wish lists of a fixed set of friends and family.

Giftful (https://giftful.com) only shows what's on a list right now, so a daily
snapshot is the only way to see what was added, removed or repriced. Profile
pages are a JavaScript app that reads a public GraphQL API at
api.giftful.com/graphql, which answers logged-out requests the same way the
page does. The queries below are trimmed copies of the page's own
`Profile` and `Wishes` queries.

Claim status (who has bought what) is deliberately not collected: it would
spoil surprises, including on our own lists.

One row per wish per list. A friend whose profile can't be read (renamed,
deleted, made private) doesn't stop the others being saved, but the run still
fails afterwards so it shows up.
"""
import time

import pandas as pd
import requests

import common
from common import RUN_DATETIME, RUN_LABEL, save_csv

FRIENDS = [
    'erikwebb2',
    'ashleywebb4',
    'sophiawebb4',
    'gracewebb4',
    'huntergreer',
    'christopherwebb',
    'loganmalloy',
    'oliviawebb',
    'nataliewebb',
    'annawebb',
]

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
  wishlists(username: $username) { id slug name wishCount }
}"""

WISHES_QUERY = """
query Wishes($slug: String!, $page: Int!, $perPage: Int!) {
  wishes(wishlistSlug: $slug, page: $page, perPage: $perPage) {
    id name price quantity url createdAt brand { name }
  }
}"""

COLUMNS = [
    'datetime', 'friend_id', 'wishlist_id', 'wishlist_name', 'item_id',
    'item_name', 'item_price', 'item_quantity', 'item_store', 'item_url',
    'item_added_at',
]

session = requests.Session()
session.headers.update(HEADERS)


def gql(operation, query, variables):
    time.sleep(1)
    body = common.post(API, session=session, json={
        'operationName': operation, 'query': query, 'variables': variables,
    }).json()
    if body.get('errors'):
        raise RuntimeError(f'{operation} {variables}: {body["errors"]}')
    return body['data']


def friend_rows(username):
    data = gql('Profile', PROFILE_QUERY, {'username': username})
    if not data.get('user'):
        raise RuntimeError(f'no Giftful user {username!r}')
    rows = []
    for wishlist in data.get('wishlists') or []:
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
        for w in wishes:
            rows.append({
                'datetime': RUN_DATETIME,
                'friend_id': username,
                'wishlist_id': wishlist['slug'],
                'wishlist_name': wishlist.get('name'),
                'item_id': w['id'],
                'item_name': w.get('name'),
                'item_price': w.get('price'),
                'item_quantity': w.get('quantity'),
                'item_store': (w.get('brand') or {}).get('name'),
                'item_url': w.get('url'),
                'item_added_at': w.get('createdAt'),
            })
    print(f'{username}: {len(data.get("wishlists") or [])} lists, {len(rows)} wishes')
    return rows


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
    raise RuntimeError(f'Saved the others, but could not read: {", ".join(failed)}')
