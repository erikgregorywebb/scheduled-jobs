"""Make cron-job.org's jobs match the external_cron schedules in jobs.yml.

GitHub delays and drops scheduled runs (see CLAUDE.md, Schedules), so
cron-job.org starts each workflow on time instead: it POSTs to GitHub's
workflow_dispatch API with scheduled=true, which tools/run_log.py treats like
a scheduled run. GitHub's own cron stays as a backup.

    python tools/cronjob_sync.py            sync: create, update and delete jobs
    python tools/cronjob_sync.py --dry-run  print the jobs it would set, change nothing

Environment:
    CRON_JOB_ORG_API_KEY   cron-job.org API key (Console > Settings > API)
    GH_DISPATCH_TOKEN      fine-grained GitHub token, this repo only, with
                           Actions: read and write. cron-job.org stores it in
                           each job's Authorization header.
    GITHUB_REPOSITORY      owner/repo to dispatch to (set on Actions runners)

Without CRON_JOB_ORG_API_KEY it does a dry run, so the cronjob_sync workflow
passes before the secrets are added.

The jobs this script owns are the ones titled `scheduled-jobs/<workflow>`. It
leaves any other job in the account alone, and deletes its own jobs for
workflows that no longer have an external_cron. Every run sends a full PATCH
for each job (cron-job.org's job list doesn't return headers, so it can't tell
what changed): about 10 API requests per sync, well under the default 100 per day.
"""
import json
import os
import sys
import time
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / 'jobs'))
from common import request  # noqa: E402

API = 'https://api.cron-job.org'
TITLE_PREFIX = 'scheduled-jobs/'
REF = 'main'
POST = 1  # cron-job.org's requestMethod code for POST
CREATE_GAP_SECONDS = 13  # creating jobs is limited to 5 a minute
# cron field name, lowest and highest value
FIELDS = [('minutes', 0, 59), ('hours', 0, 23), ('mdays', 1, 31), ('months', 1, 12), ('wdays', 0, 6)]


def cron_to_schedule(expr):
    """A 5-field cron expression (UTC) as cron-job.org's schedule, where [-1] means every value."""
    schedule = {'timezone': 'UTC', 'expiresAt': 0}
    for text, (name, low, high) in zip(expr.split(), FIELDS):
        if text == '*':
            schedule[name] = [-1]
            continue
        values = set()
        for part in text.split(','):
            rng, _, step = part.partition('/')
            if rng == '*':
                lo, hi = low, high
            elif '-' in rng:
                lo, hi = map(int, rng.split('-'))
            else:
                lo = int(rng)
                hi = high if step else lo
            values.update(range(lo, hi + 1, int(step) if step else 1))
        if name == 'wdays':
            values = {v % 7 for v in values}  # cron allows 7 for Sunday
        bad = [v for v in values if not low <= v <= high]
        if bad:
            raise SystemExit(f'cron {expr!r}: {name} value(s) {bad} outside {low}-{high}')
        schedule[name] = sorted(values)
    return schedule


def desired_jobs(m, repo, token):
    """{title: cron-job.org job} for each workflow with an external_cron."""
    jobs = {}
    for name, wf in m['workflows'].items():
        if not wf.get('external_cron'):
            continue
        title = TITLE_PREFIX + name
        jobs[title] = {
            'title': title,
            'enabled': True,
            'url': f'https://api.github.com/repos/{repo}/actions/workflows/{name}.yml/dispatches',
            'requestMethod': POST,
            'requestTimeout': 30,
            'saveResponses': False,
            'redirectSuccess': False,
            'schedule': cron_to_schedule(wf['external_cron']),
            'extendedData': {
                'headers': {
                    'Authorization': f'Bearer {token}',
                    'Accept': 'application/vnd.github+json',
                    'X-GitHub-Api-Version': '2022-11-28',
                    'Content-Type': 'application/json',
                },
                'body': json.dumps({'ref': REF, 'inputs': {'scheduled': 'true'}}),
            },
            # email the account after 2 failures in a row, and if cron-job.org disables the job
            'notification': {'onFailure': True, 'onFailureCount': 2, 'onSuccess': False, 'onDisable': True},
        }
    return jobs


def api(method, path, api_key, body=None):
    response = request(method, API + path, json=body, timeout=30, name=f'cron-job.org {method} {path}',
                       headers={'Authorization': f'Bearer {api_key}', 'Content-Type': 'application/json'})
    return response.json() if response.content else {}


def redacted(job):
    job = json.loads(json.dumps(job))
    job['extendedData']['headers']['Authorization'] = 'Bearer ***'
    return job


def main():
    dry_run = '--dry-run' in sys.argv
    api_key = os.environ.get('CRON_JOB_ORG_API_KEY', '')
    token = os.environ.get('GH_DISPATCH_TOKEN', '')
    repo = os.environ.get('GITHUB_REPOSITORY') or 'erikgregorywebb/scheduled-jobs'
    with open(ROOT / 'jobs.yml') as f:
        m = yaml.safe_load(f)

    if not dry_run and not api_key:
        print('::warning::CRON_JOB_ORG_API_KEY is not set, so this is a dry run; cron-job.org was not changed')
        dry_run = True
    if not dry_run and not token:
        raise SystemExit('GH_DISPATCH_TOKEN is not set: cron-job.org needs it to start the workflows')

    want = desired_jobs(m, repo, token or 'GH_DISPATCH_TOKEN')
    if dry_run:
        for title, job in want.items():
            print(json.dumps(redacted(job), indent=2))
        print(f'dry run: {len(want)} jobs for {repo}')
        return

    existing = {}
    for job in api('GET', '/jobs', api_key).get('jobs', []):
        if job.get('title', '').startswith(TITLE_PREFIX):
            if job['title'] in existing:
                raise SystemExit(f'cron-job.org has two jobs titled {job["title"]!r}; delete one in the console')
            existing[job['title']] = job['jobId']

    created = updated = deleted = 0
    for title, job in want.items():
        if title in existing:
            api('PATCH', f'/jobs/{existing[title]}', api_key, {'job': job})
            updated += 1
            print(f'updated {title} (job {existing[title]}): {m["workflows"][title[len(TITLE_PREFIX):]]["external_cron"]}')
        else:
            if created:
                time.sleep(CREATE_GAP_SECONDS)
            job_id = api('PUT', '/jobs', api_key, {'job': job})['jobId']
            created += 1
            print(f'created {title} (job {job_id}): {m["workflows"][title[len(TITLE_PREFIX):]]["external_cron"]}')
    for title, job_id in existing.items():
        if title not in want:
            api('DELETE', f'/jobs/{job_id}', api_key)
            deleted += 1
            print(f'deleted {title} (job {job_id}): its workflow has no external_cron')
    print(f'cron-job.org in sync for {repo}: {created} created, {updated} updated, {deleted} deleted')


if __name__ == '__main__':
    main()
