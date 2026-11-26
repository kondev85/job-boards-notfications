# job-boards (imported project)

A dependency-free Python CLI that scrapes public job postings from Ashby, Greenhouse,
Lever, SmartRecruiters, Workday, Recruitee, Teamtailor, and Workable job boards. See `README.md` for the full product description and
`openwiki/quickstart.md` for the engineering map.

## Running on Replit

This is a CLI tool, not a web server — there is no long-running process, so no
Replit workflow is configured. Run it on demand from the Shell.

`uv` and Python 3.12 are already available in this environment; the scraper and its
original tests pin no dependencies via PEP 723 inline metadata. The PostgreSQL
regression script provisions its `psycopg` dependency automatically when run with
`uv`.

```bash
# Identify your traffic (recommended before real network runs)
export JOB_SCRAPER_CONTACT="you@example.com"


# Offline self-check (86 scraper tests, no network)
uv run test_job_boards.py

# Small test scrape (5 Greenhouse boards, title match "engineer")
uv run job_boards.py --ats greenhouse --title "engineer" --limit 5 --out test-scrape

# Full scrape, every platform, every posting (uses cached boards.seed.json)
uv run job_boards.py --all

# Workday discovery (CDX extraction + live CXS verification)
uv run job_boards.py --ats workday --refresh-boards --all
# Optional fallback-name probing for archived Workday tenants
uv run job_boards.py --ats workday --refresh-boards --workday-bruteforce --all

# SmartRecruiters discovery (public career/job URL harvest + API verification)
uv run job_boards.py --ats smartrecruiters --refresh-recent --discover-only

# Import discovered Workday boards into PostgreSQL
uv run postgres_persistence.py --ats workday --published-after 2026-09-08

# Refresh the discovered board list first (slower, monthly cadence per README)
uv run job_boards.py --refresh-boards --all
```

Output goes to `job-boards.csv`, `job-boards.json`, and an accumulating
`job-boards.db` SQLite file (all gitignored by design — see `.gitignore` comments).

Verified in this environment: `uv run test_job_boards.py` passes (86/86), and the
PostgreSQL regression suite covers adapter mappings plus a temporary local database.
A live test scrape (`--ats greenhouse --title "engineer" --limit 5`) successfully hit
the network and returned 442 matching postings.

SmartRecruiters, Recruitee, Teamtailor, and Workable support is implemented as public-board
adapters; existing ATS behavior remains covered by the regression suites. Recruitee and
Teamtailor return descriptions in their public listing feeds. Workable's public list is
enriched through its public per-job detail endpoint.

## PostgreSQL persistence (v1)

Replit's managed PostgreSQL database is available through `DATABASE_URL`; no
database installation or external credentials are needed. The original SQLite
scraper remains available and is not replaced. `postgres_persistence.py` is a
separate persistence layer that reuses the scraper's ATS adapters and creates
these PostgreSQL tables:

```text
companies
job_boards
jobs
users
job_matches
```

### Schema changes and web readiness

The web process does not apply SQL migrations during startup. The SQL in
`migrations/` is the schema source of truth: development changes are applied by
the project's post-merge setup, and production changes are applied when the
project is republished through Replit's database migration flow. This keeps a
temporary database outage or a migration failure from preventing the web
process from opening its port.

The service exposes:

```text
/healthz       web liveness; returns 200 when the process is running
/readyz        database and job readiness; returns 503 when degraded
/api/health    same detailed readiness payload
```

The detailed payload includes database reachability and schema readiness, the
latest daily import and heartbeat, search-worker run state, and the timestamp
of the last successful job. A `stale` worker/import means the database still
shows an active run whose progress timestamp has exceeded the configured
health threshold.

The initial company row is source-scoped to each `(ats, slug)` board. The
persistence layer does not automatically merge companies across ATS platforms.
Jobs are unique by `(ats, external_id)`. Ashby and Lever descriptions are stored
as normalized plain text; Greenhouse descriptions are populated when the
scoped `--greenhouse-content` enrichment option is used. `source_updated_at` is
populated only when an upstream payload supplies an updated/modified timestamp.
`jobs.address` is JSONB provider evidence: Ashby stores primary and secondary
locations, Greenhouse stores location/offices/metadata, and Lever stores country
and all listed locations.

`jobs.company` is a denormalized display snapshot of the related
`companies.display_name`, while `jobs.board_id` and
`job_boards.company_id` remain the canonical relationship. Greenhouse department
and team are filled only when a board supplies explicitly named custom metadata;
the fields remain nullable when that metadata is absent.

`users` stores matching profiles and their location, workplace, relocation, region,
and score-threshold preferences. Schema initialization seeds one default active
profile for Konstantin Kondev (`infobettor@gmail.com`) from the supplied CV and
profile specification. The seed uses the email as its stable key, so rerunning an
import updates that profile instead of creating a duplicate. Estepona's latitude
and longitude remain NULL because the supplied `36.xxxxxx` and `-5.xxxxxx` values
are placeholders, not verified coordinates.

`users.profile_json` stores the generic, evidence-based AI profile extracted from
`cv_text`. `profile_text` is the concise readable summary from that profile.
Normal imports preserve a generated or manually edited `profile_text` and `cv_text`;
only an explicit profile-generation action updates them. The extraction layer does
not infer job preferences or alter matching scores.

`job_matches` links a user to a job with a nullable score, match status, optional
feedback/model metadata, notification timestamp, and audit timestamps. A
`(user_id, job_id)` unique constraint prevents duplicate matches; deleting either
the user or job cascades to its matches.

Run the deterministic preference matcher after importing jobs:

```bash
uv run postgres_persistence.py --match
```

The matcher considers active users and jobs whose `closed_at` is NULL. It rejects
jobs whose workplace type is not allowed or whose location is incompatible with
the user's concrete city/country preferences. Location is a hard filter and
contributes no points, so a location-incompatible job cannot enter the ranking.
Country preferences are sufficient for remote work: for example, `base_country =
Spain` allows a remote Spain role. Onsite and hybrid roles are stricter and require
their primary city to be one of the user's `base_city` or allowed
`relocation_cities`; the country alone does not make every city eligible. A
secondary office in an allowed city cannot override an ineligible primary city.
For remote jobs, explicit provider address evidence and explicit location labels
are preferred over text. A remote Europe/EU/EEA scope can match a user whose
concrete work country is in that scope, while a specific different country such
as Germany or the United States cannot. A plain Remote/Anywhere/Work from home
posting with no geographic evidence is rejected for configured users, but remains
eligible for an explicitly US-targeting user. Users with no location preference
remain unconstrained. Greenhouse description evidence is used when content has
been enriched. Numeric distance limits are not calculated because the schema does
not contain verified job coordinates.

Remaining jobs receive a deterministic 100-point score: role fit is 40 points,
industry fit 25, profile capabilities/tools/transferable evidence 20, and
seniority/leadership alignment 15. When `profile_json` exists, role and industry
fit combine explicit user preferences with the profile's evidence, while
capability and seniority components use only structured profile data. Users
without `profile_json` retain the legacy preference-only score behavior. Industry
fit uses explicit company metadata first and conservative title/description text
as a fallback.

Every open job that passes the hard workplace and location filters creates or
updates a `matched` row, regardless of `min_match_score`. The deterministic
score is retained so reports can be reviewed and a useful threshold can be
chosen later. Closed or excluded jobs are skipped and do not create or alter
match rows. Matching writes `model_name = 'deterministic-preferences'` and
`model_version = 'v4-bamboohr-title-only'` because those values identify this
scoring workflow. BambooHR jobs use title-only role and seniority scoring
because the public feed does not provide descriptions; workplace and concrete
location filters still apply unchanged. Rerunning the command updates the same
`(user_id, job_id)` row
and does not create duplicates. The matched-role CSV and JSON reports order
roles by score descending and include a recalculated per-report rank. This
workflow does not call an AI model, send notifications, or schedule notification
delivery.

### AI profile extraction

Generate a profile manually for a user whose CV is already stored in
`users.cv_text`:

```bash
uv run postgres_persistence.py \
  --generate-profile \
  --user-email user@example.com
```

This requires the `GEMINI_API_KEY` secret. `GEMINI_MODEL` is optional and defaults
to `gemini-2.5-flash`. The command stores the validated `profile_json`, its concise
`profile_text`, the model/version, generation timestamp, and a hash of the CV source.
It does not run during ordinary job imports or matching. Failed requests and invalid
responses leave the existing profile unchanged. The profile schema is profession- and
industry-agnostic; explicit job preferences remain separate from CV-derived evidence.

### Safe smoke import

This imports exactly three boards and is the checkpoint before any large import:

```bash
uv run postgres_persistence.py \
  --board ashby:abridge \
  --board ashby:linear \
  --board greenhouse:stripe
```

The command creates the schema if needed, imports current listed jobs, and
upserts repeat runs without duplicates. It does not run the full Ashby import.

### Greenhouse descriptions

The normal Greenhouse endpoint omits descriptions. To enrich an explicitly
selected board, request the larger `content=true` response:

```bash
uv run postgres_persistence.py \
  --board greenhouse:stripe \
  --greenhouse-content
```

This updates the existing jobs' `description_text` values with plain text and
does not erase other metadata. Keep the board list scoped while testing because
Greenhouse content responses are substantially larger than the normal list
response. Department and team are populated only from explicitly named
Greenhouse metadata fields and otherwise remain nullable.

To import the bounded Greenhouse seed list while preserving all existing rows
older than July 27, 2026:

```bash
uv run postgres_persistence.py \
  --boards-from boards.seed.json \
  --ats greenhouse \
  --published-after 2026-07-27 \
  --greenhouse-content
```

With `--published-after`, the importer does not close or delete older jobs.
Repeating the command makes one sequential API request per selected board and
upserts jobs by `(ats, external_id)`.

### Daily multi-ATS scan

The authenticated web app's **Launch search** action remains the manual,
user-scoped search. For production automation, use a Replit Scheduled
Deployment running `npm run daily` (the command runs once and exits; it does not
install a local cron). The scheduler uses the same PostgreSQL resumable importer
as the CLI, including per-board checkpoints, heartbeats, expired-lease recovery,
and retry backoff. It then processes each eligible user independently and
records a scheduled `search_runs` row. The default inclusive overlap is two
days, configurable with `DAILY_SEARCH_OVERLAP_DAYS`, so a missed invocation is
recovered while the database uniqueness rules deduplicate jobs.

Run the lightweight daily scan, deterministic matching, Gemini recommendations,
and both Konstantin reports as one command:

```bash
uv run postgres_persistence.py \
  --daily \
  --published-after 2026-08-26
```

`--daily` selects every active PostgreSQL board for all configured ATSes,
defaults to the last seven days when no cutoff is supplied, runs the deterministic
matcher, and writes the combined report plus one report per ATS:
`reports/matched_roles.csv`, `reports/matched_roles_ashby.csv`,
`reports/matched_roles_greenhouse.csv`, and
`reports/matched_roles_lever.csv` (each also has a `.json` file) for
`infobettor@gmail.com`. It also reviews score-floor candidates with Gemini and
writes the corresponding combined and ATS-specific top-five recommendation files.
Greenhouse list jobs are first persisted without descriptions, then the daily
post-import enrichment phase requests `content=true` with three Greenhouse
workers. Workday detail enrichment runs in parallel with two workers. BambooHR
jobs use title-only deterministic matching and are excluded from the
description-coverage denominator. Matching and report export use the same
inclusive cutoff, so the reports contain only roles in that window.

Daily board failures are tolerated when at least 98% of the run's original board
snapshot succeeds. In that case downstream matching, recommendations, and reports
continue and the run finishes as `completed_with_errors`. Below 98%, the run
remains `running` so the next identical command retries only the failed boards.

Every daily run writes an operator-friendly failed-board snapshot to
`reports/daily_import_failures.csv` and `.json`, plus a run-specific copy such as
`reports/daily_import_failures_run_3.csv`. These generated files are intentionally
ignored by git; the durable source of truth is the PostgreSQL
`daily_import_run_boards` table.

### Periodic cleanup of old job descriptions

Use the separate PostgreSQL cleanup command to reclaim description storage without
deleting job rows. The default is a read-only preview. It only selects jobs with a
provider-supplied publication date before the cutoff and no match, recommendation,
review, or user-interaction history. Open and closed jobs both qualify. Missing or
inferred publication dates are left alone.

```bash
# Preview eligible jobs and estimated description bytes:
uv run scripts/prune_old_job_descriptions.py --before 2026-09-01

# Clear only those descriptions after reviewing the preview:
uv run scripts/prune_old_job_descriptions.py --before 2026-09-01 --apply
```

The job rows, links, metadata, and history remain. PostgreSQL may reuse the freed
space without reducing the database file size immediately; do not run `VACUUM FULL`
as part of this routine cleanup.

To list the failures from the latest run:

```bash
uv run scripts/manage_daily_boards.py --list-failures
```

To inspect a specific run:

```bash
uv run scripts/manage_daily_boards.py --list-failures --run-id 3
```

After manually confirming that a board is permanently dead, deactivate it in the
PostgreSQL registry so future daily snapshots exclude it:

```bash
uv run scripts/manage_daily_boards.py \
  --deactivate greenhouse:old-company \
  --deactivate lever:another-old-company
```

For a reviewed run where the same definitive 404 has happened repeatedly, you
can deactivate all matching boards in one explicit command:

```bash
uv run scripts/manage_daily_boards.py \
  --deactivate-failures \
  --run-id 3 \
  --error-type NotFound \
  --min-attempts 2
```

Do not use the bulk command for `HTTPError`, timeout, or rate-limit failures;
those normally indicate a temporary provider or network problem rather than a
dead board.

`boards.json` remains a local discovery cache and should stay ignored. The
PostgreSQL `job_boards.active` flag is the correct durable control for whether a
board participates in daily imports, matching, and recommendations.

To scan and report one ATS only, pass `--ats`:

```bash
uv run postgres_persistence.py \
  --daily \
  --ats lever \
  --published-after 2026-08-26
```

This imports only active Lever boards from PostgreSQL, evaluates only Lever jobs,
and writes `reports/matched_roles_lever.csv` and
`reports/matched_roles_lever.json`. `--ats ashby`, `--ats greenhouse`, and
comma-separated selections work the same way.

### Disabling noisy boards

Each `job_boards` row has an `active` flag that defaults to `TRUE`. Set it to
`FALSE` when a board consistently produces irrelevant results:

```sql
UPDATE job_boards
SET active = FALSE
WHERE ats = 'lever' AND slug = 'jobgether';
```

An inactive board is excluded from daily fetching, deterministic matching, Gemini
recommendations, and all matched-role reports. Its jobs and historical matches
remain stored, so an administrator can restore it later:

```sql
UPDATE job_boards
SET active = TRUE
WHERE ats = 'lever' AND slug = 'jobgether';
```

The daily command will not fall back to the local seed registry when PostgreSQL
contains only disabled boards for an ATS.

The `--recommend` command runs the same recommendation layer without importing
boards. It uses the user's `min_match_score` as the candidate floor (55 for the
default Konstantin profile), sends candidates in batches rather than making one
Gemini request per job, caches reviews by profile/job content, and compares a
deduplicated shortlist. Location and workplace rules remain deterministic hard
filters; Gemini only ranks profile fit. Recommendation selection uses a rolling
30-day publication window independent of the import cutoff. Each run stores an
immutable row for every shortlisted Gemini result in
`profile_recommendation_items`, including weak final reviews; the reusable
one-row-per-job cache remains in `job_profile_reviews`. Daily resumes reuse the
snapshot identified by `daily_import_run_id`, while separate daily runs retain
separate history.

PostgreSQL stores the latest board ETag and the cutoff covered by that response.
If the board is unchanged, a later compatible scan receives `304 Not Modified`
and skips payload parsing and job writes. A scan with an older cutoff
automatically makes a full request instead of incorrectly trusting a narrower
cached response. The existing `--greenhouse-content` option remains an explicit,
manual full-board enrichment operation and is not part of the daily command.

Inspect the PostgreSQL database from Replit's My Data pane, or use SQL such as:

```sql
SELECT table_name
FROM information_schema.tables
WHERE table_schema = 'public'
ORDER BY table_name;

SELECT jb.ats, jb.slug, COUNT(j.job_id) AS jobs
FROM job_boards jb
LEFT JOIN jobs j ON j.board_id = jb.board_id
GROUP BY jb.ats, jb.slug
ORDER BY jb.ats, jb.slug;

SELECT ats, external_id, title, description_text IS NOT NULL AS has_description
FROM jobs
ORDER BY job_id
LIMIT 10;

SELECT company, department, team, COUNT(*) AS jobs
FROM jobs
GROUP BY company, department, team
ORDER BY company
LIMIT 20;

SELECT user_id, name, email, active, is_default, base_city, base_country,
       min_match_score
FROM users
ORDER BY user_id;

SELECT jm.match_id, u.email, j.ats, j.external_id, jm.score,
       jm.match_status, jm.notified_at
FROM job_matches jm
JOIN users u ON u.user_id = jm.user_id
JOIN jobs j ON j.job_id = jm.job_id
ORDER BY jm.match_id
LIMIT 20;
```

### Full import (run only after the smoke-test review)

```bash
uv run postgres_persistence.py --ats ashby --published-after 2026-07-15
```

This uses the locally cached `boards.json` registry. The full command is
intentionally documented but is not run as part of the smoke-test checkpoint.
The cutoff is inclusive: jobs with `published_at` on July 15, 2026 or later are
eligible; jobs with an older or missing `published_at` are skipped before any
database upsert. A cutoff run does not close existing jobs that were omitted
because of the filter.

# PostgreSQL persistence regressions (offline fixtures + temporary local database)
uv run test_postgres_persistence.py
