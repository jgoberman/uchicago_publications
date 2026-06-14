# UChicago Publications Tracker

A daily-running data pipeline that tracks new University of Chicago research
publications (2025+) via the OpenAlex API and persists them to SQLite with
incremental updates and deduplication.

## What it does

1. Queries OpenAlex for works affiliated with University of Chicago (institution
   lineage `I40347166`) published since `2025-01-01`.
2. On each subsequent run, asks OpenAlex only for works updated since the
   previous successful run (minus a small overlap window) — incremental sync.
3. Upserts each work into a SQLite database keyed by `openalex_id`, with author
   affiliations stored in a child table.
4. Logs run metadata (records seen / inserted / updated, success or failure,
   error message) to a `runs` table for observability.
5. Runs automatically via a macOS launchd agent.

## Architecture

```
                +-------------------+
                | launchd (daily)   |
                +---------+---------+
                          |
                          v
                +-------------------+        +-----------------------+
                | scripts/          |        | OpenAlex /works       |
                | run_daily.sh      +------->+ filter=institutions.  |
                +---------+---------+        | lineage:I40347166,    |
                          |                  | from_publication_date,|
                          v                  | from_updated_date     |
                +-------------------+        +-----------+-----------+
                | main.py           |                    |
                | -> pipeline.run() |                    |
                +---------+---------+                    |
                          |                              |
            +-------------+------------+                 |
            |             |            |                 |
            v             v            v                 |
        +-------+    +--------+    +-------+             |
        |config |    | logger |    |  db   |             |
        +-------+    +--------+    +---+---+             |
                                       |                 |
                                       v                 |
                              +-----------------+        |
                              | SQLite          |<-------+
                              | data/           |  upsert
                              | publications.db |  (parsed)
                              +-----------------+
```

- **Ingest**: `src/openalex.py` — paginates `/works` with cursor pagination,
  enforces polite-pool rate limits, retries with exponential backoff on 429/5xx.
- **Transform**: `src/pipeline.py::parse_work` — flattens OpenAlex's nested JSON
  into the `publications` + `authorships` row shape, marks author rows with
  `is_uchicago` when any affiliation lineage matches the target institution.
- **Load**: `src/db.py` — schema migration, idempotent upsert via
  `INSERT ... ON CONFLICT DO UPDATE`, child-table replace on authorships.
- **Orchestrate**: `src/pipeline.py::run` — opens a `runs` row, streams records
  from the client, commits in batches, closes the run with success/failure.

## Tech stack

| Concern         | Choice                                        | Why                                                                  |
| --------------- | --------------------------------------------- | -------------------------------------------------------------------- |
| Data source     | OpenAlex                                      | Best institutional filter; free; no key needed; rich affiliations.   |
| HTTP            | `httpx`                                       | Modern, sync + async ready, sensible defaults.                       |
| Config          | YAML + dataclass                              | Human-editable; typed in Python; matches Julia's other projects.     |
| Storage         | SQLite (stdlib `sqlite3`)                     | Zero ops, single file, supports `ON CONFLICT` upsert, easy migration.|
| Scheduling      | launchd (macOS)                               | Survives reboots and catches missed runs (unlike `cron` on laptops). |
| Logging         | stdlib `logging`                              | Rotating file handler in `logs/`, plus stderr in foreground.         |
| Tests           | `pytest` + offline fixture                    | Pure-function parser test; no network required.                      |

## Data source tradeoffs

| Source            | Institution filter            | Rate limits                | Affiliations | Citation counts | Recommendation                |
| ----------------- | ----------------------------- | -------------------------- | ------------ | --------------- | ----------------------------- |
| OpenAlex          | First-class (ROR + OpenAlex)  | 100k/day, 10 req/s polite  | Rich, nested | Yes             | **Primary source.**           |
| Crossref          | None (must filter post-hoc by | 50 req/s polite             | Sparse       | Sometimes       | Useful for DOI enrichment.    |
|                   | author affiliation strings)   |                            |              |                 |                               |
| Semantic Scholar  | None natively; via author     | 1 req/s unauthenticated,   | Sparse       | Yes (+ TLDR)    | Worth adding for citations    |
|                   | mapping only                  | 10 req/s with API key      |              |                 | if you later want abstracts.  |
| Web scraping (ACS,| Per-publisher                 | None published; bot-walls  | Per-page     | No              | **Avoid.** Anti-bot defenses  |
| Nature, etc.)     |                               |                            |              |                 | break constantly.             |

**Long-term recommendation**: stay on OpenAlex as the source of truth. If you
later need (a) richer abstracts, add Semantic Scholar as a per-DOI enrichment
step keyed off `publications.doi`; (b) absolute coverage, add Crossref as a
second-pass dedup-by-DOI source. Both can be added without changing the
existing schema — they'd just write to new columns or a sibling enrichment
table.

## Database schema

```sql
publications
  openalex_id        TEXT PRIMARY KEY     -- e.g. "W4234567890"
  doi                TEXT                 -- normalized, no URL prefix
  title              TEXT
  publication_date   TEXT                 -- ISO date
  publication_year   INTEGER
  journal_name       TEXT
  publisher          TEXT
  citation_count     INTEGER
  is_open_access     INTEGER              -- 0/1
  open_access_url    TEXT
  landing_page_url   TEXT
  source_database    TEXT DEFAULT 'OpenAlex'
  raw_json           TEXT                 -- full work payload for replay
  first_seen_at      TEXT
  last_updated_at    TEXT

authorships
  id                 INTEGER PK
  openalex_id        TEXT FK -> publications(openalex_id)
  position           INTEGER              -- author order (0-indexed)
  author_name        TEXT
  author_openalex_id TEXT                 -- e.g. "A5012345"
  is_uchicago        INTEGER              -- 0/1, set if any affiliation
                                          -- lineage matches the target
  affiliations_json  TEXT                 -- list of {name, ror, openalex_id}

runs
  id                 INTEGER PK
  started_at         TEXT
  finished_at        TEXT
  from_updated_date  TEXT                 -- what we asked OpenAlex for
  records_seen       INTEGER
  records_inserted   INTEGER
  records_updated    INTEGER
  status             TEXT                 -- 'success' | 'failed'
  error_message      TEXT
```

### Deduplication

`publications.openalex_id` is the stable primary key. Upserts use
`INSERT ... ON CONFLICT(openalex_id) DO UPDATE SET ...` so the same work seen
across multiple runs always lands in the same row, with `last_updated_at`
refreshed. `authorships` is replaced (delete-then-insert) per work on each
upsert — author lists are small and this avoids partial-author drift.

### Incremental updates

**Free OpenAlex plan (default):** the pipeline does a full sweep on every run.
Idempotent upserts make this correct — `records_inserted` in the `runs` table
is the count of papers genuinely new since the last run; `records_updated` is
the count of previously-seen papers whose metadata changed (e.g. citation
count, OA status). At ~10k UChicago papers/year, a full sweep is ~50 OpenAlex
requests and finishes in well under a minute.

**Paid OpenAlex plan (Premium / Institutional / Partner):** set
`openalex.use_updated_date_filter: true` in `config.yaml`. The pipeline will
then ask OpenAlex for `from_updated_date = max(last_run - overlap_days,
from_publication_date)`, drastically reducing request count. The overlap
(default 2 days) protects against late-arriving back-dated updates. The
client auto-falls-back to full-sweep mode (with a warning log) if OpenAlex
returns `Plan upgrade required` for the filter.

## Setup

```sh
cd uchicago_publications
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp config.example.yaml config.yaml
# edit config.yaml — at minimum set `mailto`
python main.py run
```

### CLI

```sh
python main.py run                # incremental run (default)
python main.py run --full-refresh # ignore last-run cursor, sweep from from_publication_date
python main.py stats              # print row counts and last run summary
python main.py runs --limit 10    # show recent run-log entries
```

## Scheduling (launchd)

```sh
# 1) Edit scripts/com.juliagoberman.uchicago-publications.plist if the project
#    path or Python binary differs from the defaults.
# 2) Install:
cp scripts/com.juliagoberman.uchicago-publications.plist ~/Library/LaunchAgents/
launchctl load ~/Library/LaunchAgents/com.juliagoberman.uchicago-publications.plist

# Verify it's loaded:
launchctl list | grep uchicago-publications

# Run it once manually (without waiting for the schedule):
launchctl start com.juliagoberman.uchicago-publications

# Unload when you no longer want it:
launchctl unload ~/Library/LaunchAgents/com.juliagoberman.uchicago-publications.plist
```

Default schedule: every day at 06:30 local time. `RunAtLoad` is `false` so it
doesn't fire on every login. If the laptop is asleep at 06:30, launchd runs the
job the next time the machine is awake (`StartCalendarInterval` semantics).

## Error handling

| Failure                                    | What the pipeline does                                                              |
| ------------------------------------------ | ----------------------------------------------------------------------------------- |
| HTTP 429 / 5xx from OpenAlex               | Exponential backoff (1, 2, 4, 8, 16s), up to `max_retries` (default 5).             |
| Network error (`httpx.RequestError`)       | Same exponential backoff.                                                           |
| Malformed work payload (missing required)  | Logged at WARNING level, record skipped, counter incremented, run continues.        |
| Schema drift (new SQLite version etc.)     | `init_schema` is idempotent; missing tables/indexes are created on each run.        |
| Unhandled exception mid-run                | `runs.status = 'failed'`, `error_message` set, exception re-raised. launchd surfaces|
|                                            | the non-zero exit via its stderr log.                                               |

## Rate limiting

OpenAlex polite pool gives ~10 req/s and 100k req/day. The client enforces a
configurable minimum gap between requests (default 0.15s ≈ 7 req/s) using a
monotonic timestamp. Combined with `per-page=200`, a full sweep of ~10k UChicago
papers/year is ~50 requests, finishing in well under a minute.

## Scaling notes (if you ever want to harden this further)

- **Backend swap**: the `Database` class hides SQL dialect. Move to Postgres by
  replacing `sqlite3` with `psycopg` and the `ON CONFLICT` clauses are already
  Postgres-compatible.
- **Concurrency**: switch `httpx.Client` to `httpx.AsyncClient` and use
  `asyncio.gather` over multiple cursor shards (OpenAlex doesn't offer parallel
  cursor pagination natively — you'd shard by date instead).
- **Observability**: emit `runs` rows as Prometheus counters or push to a
  metrics endpoint; the columns are already the right shape.
- **Data quality**: add a `pytest` check that asserts no NULL DOIs for
  open-access journal articles, etc., and run it as a post-load step.
- **Multi-source**: add `src/crossref.py` and `src/semanticscholar.py` clients
  with the same `iter_works` interface, then a `merge.py` that resolves by DOI
  precedence: OpenAlex > Crossref > Semantic Scholar.
