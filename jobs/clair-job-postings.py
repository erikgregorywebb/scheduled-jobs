"""Every job posting on Clair's careers page (https://jobs.ashbyhq.com/clair),
one row per posting, from Ashby's public job posting API, which the page itself
is built on. Postings vanish once filled, so the daily files are the history."""
import pandas as pd

from common import RUN_DATETIME, RUN_LABEL, get_json, save_csv

BOARD = 'clair'
URL = f'https://api.ashbyhq.com/posting-api/job-board/{BOARD}?includeCompensation=true'

COLUMNS = [
    'id', 'title', 'department', 'team', 'employment_type', 'location',
    'secondary_locations', 'is_remote', 'workplace_type', 'address_locality',
    'address_region', 'address_country', 'published_at', 'compensation_summary',
    'salary_min', 'salary_max', 'salary_currency', 'salary_interval',
    'job_url', 'apply_url', 'description_plain', 'scraped_at',
]


def salary(job):
    """The Salary component of the posting's compensation summary, if any."""
    for c in (job.get('compensation') or {}).get('summaryComponents') or []:
        if c.get('compensationType') == 'Salary':
            return c
    return {}


data = get_json(URL, name='Ashby job board')
if not isinstance(data, dict) or not isinstance(data.get('jobs'), list):
    raise RuntimeError(f'Unexpected Ashby response: {str(data)[:200]}')

rows = []
for job in data['jobs']:
    if not job.get('id') or not job.get('title'):
        raise RuntimeError(f'Posting without an id or title: {str(job)[:200]}')
    if job.get('isListed') is False:
        continue  # unlisted postings aren't shown on the careers page
    address = (job.get('address') or {}).get('postalAddress') or {}
    pay = salary(job)
    rows.append({
        'id': job['id'],
        'title': job['title'],
        'department': job.get('department'),
        'team': job.get('team'),
        'employment_type': job.get('employmentType'),
        'location': job.get('location'),
        'secondary_locations': '; '.join(s.get('location', '') for s in job.get('secondaryLocations') or []) or None,
        'is_remote': job.get('isRemote'),
        'workplace_type': job.get('workplaceType'),
        'address_locality': address.get('addressLocality'),
        'address_region': address.get('addressRegion'),
        'address_country': address.get('addressCountry'),
        'published_at': job.get('publishedAt'),
        'compensation_summary': (job.get('compensation') or {}).get('compensationTierSummary'),
        'salary_min': pay.get('minValue'),
        'salary_max': pay.get('maxValue'),
        'salary_currency': pay.get('currencyCode'),
        'salary_interval': pay.get('interval'),
        'job_url': job.get('jobUrl'),
        'apply_url': job.get('applyUrl'),
        'description_plain': job.get('descriptionPlain'),
        'scraped_at': RUN_DATETIME,
    })

print(f'{len(rows)} postings')
# A board with no openings still writes a header-only file.
df = pd.DataFrame(rows, columns=COLUMNS)
df['salary_min'] = df['salary_min'].astype('Int64')
df['salary_max'] = df['salary_max'].astype('Int64')
save_csv(df, 'clair-job-postings/clair-job-postings-' + RUN_LABEL + '.csv')
