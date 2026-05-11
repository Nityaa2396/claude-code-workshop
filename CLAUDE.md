# LinkLite — URL Shortener

This project is a production URL shortener: short codes resolve to long URLs
on the hot path, click events flow through async workers for analytics and
webhooks, and the link catalog lives in Postgres as the source of truth.

> **Note for Claude:** this file is read every session you work on LinkLite.
> The rules below explain *why* they exist, not just *what* they are — that's
> how this doc stays useful as the system evolves.

## How the pieces fit

```
Client → FastAPI (web layer)
          │
          ├── GET /{short_code}        ← hot path, must be fast
          │     1. Redis GET short_code
          │     2. on miss: Postgres SELECT, then SETEX into Redis
          │     3. publish ClickEvent → RabbitMQ (fire-and-forget)
          │     4. 301/302 redirect
          │
          ├── POST /links              ← create/update a short link
          │     1. Postgres INSERT (source of truth)
          │     2. Redis SETEX (warm the cache)
          │     3. return short URL
          │
          └── GET /links/{id}/stats    ← analytics read
                └── Postgres (aggregates table, populated by workers)

RabbitMQ → workers (separate processes)
            ├── click-ingestor    → batches ClickEvents → Postgres analytics
            ├── webhook-dispatcher → calls customer webhooks with retry
            └── expiry-sweeper    → soft-deletes expired links + invalidates Redis
```

## The web / cache / queue / DB split (and why)

Each piece has a clear job. Fighting that split is the most common way this
system goes wrong.

- **FastAPI** — synchronous request handling only. The redirect handler does
  the *minimum* work to return a 301: cache lookup, fallback DB read, enqueue
  click event, redirect. Nothing else belongs on the hot path.
- **PostgreSQL** — source of truth for links, users, and aggregated analytics.
  Everything else is derived. If Redis and RabbitMQ both vanished, the system
  would be slow but correct.
- **Redis** — hot cache for `short_code → long_url`. Optimizes p99 redirect
  latency and absorbs traffic spikes. Treated as **derivable**, never
  authoritative — anything in Redis must be reconstructible from Postgres.
- **RabbitMQ** — async work that must not block redirects: click ingestion,
  webhook delivery, analytics rollups, expiry sweeps. Workers consume from
  durable queues with manual ack so a crash doesn't drop events.

This split is the system's central principle: **the redirect path stays cheap
and synchronous; everything that can be deferred goes through the queue.**

## Tech stack

| Tool | Where it's used | Notes |
| --- | --- | --- |
| FastAPI | Web layer, OpenAPI docs, request validation | `uvicorn` workers behind a reverse proxy |
| PostgreSQL 15+ | Links, users, analytics aggregates | Use `pgbouncer` in transaction mode under load |
| Redis 7+ | Hot cache (short_code → long_url), rate-limit counters | TTLs are mandatory; never set keys without one |
| RabbitMQ 3.12+ | Async work: click ingestion, webhooks, sweeps | Durable queues + manual ack + DLX for poison messages |
| SQLAlchemy 2.x (async) | DB access from FastAPI | Async sessions; one session per request |
| Pydantic v2 | Request/response models, settings | `BaseSettings` reads from `.env` |
| Alembic | Schema migrations | Every schema change ships a migration |
| pytest + httpx | Tests | `httpx.AsyncClient` against the FastAPI app |

**Default principle:** reach for the right layer first. Putting analytics
math in FastAPI request handlers, or treating Redis as the source of truth,
or running heavy work on the redirect path — these are the failure modes.

## External services / config

Environment variables (declared in `.env.example`):

- **`DATABASE_URL`** — Postgres DSN, e.g. `postgresql+asyncpg://user:pw@host/linklite`
- **`REDIS_URL`** — `redis://host:6379/0`
- **`RABBITMQ_URL`** — `amqp://user:pw@host:5672/`
- **`SHORT_CODE_ALPHABET`** — base62 by default; only change with a migration plan
- **`BASE_URL`** — public origin used to construct short URLs (e.g. `https://lnkl.it`)
- **`CACHE_TTL_SECONDS`** — default 86400; tune per traffic pattern, never unset

Local dev uses `docker-compose up` to bring all four services up; tests use
the same compose file but a separate database name.

---

## ⚠️ CRITICAL — non-negotiables

These are the rules that, if violated, break the system's value entirely.

1. **Postgres is the source of truth. Period.** Redis is a cache; RabbitMQ is
   in-flight work. If they disagree with Postgres, Postgres wins and you
   invalidate/replay. Never write a code path that treats cache or queue
   state as authoritative.
2. **Never block the redirect on the queue.** Publishing a click event must
   be fire-and-forget (with a bounded local buffer if RabbitMQ is down).
   A queue outage must not turn into a redirect outage.
3. **Every Redis key has a TTL.** No exceptions. Keys without TTLs accumulate
   forever and silently break correctness when stale data outlives reality.
4. **Workers use manual ack.** Auto-ack drops messages on worker crash and
   the analytics will be wrong in ways you won't notice for weeks.
5. **Every schema change ships an Alembic migration in the same PR.** No
   "I'll add the migration later." `alembic upgrade head` on a fresh DB must
   match the ORM models exactly.
6. **Short codes are immutable once issued.** Reassigning a code to a new URL
   silently breaks every existing share, QR code, and printed flyer. If a
   link must change destination, it's an update to the same row, not a
   reassignment of the code.
7. **Never log full long URLs at INFO.** They contain tokens, session ids,
   and PII. Hash or truncate before logging; full URL goes to DEBUG only.

---

## ✅ DO

| Do | Why |
| --- | --- |
| **Read-through cache** on the redirect path: Redis miss → Postgres → SETEX | Single code path; cache stays warm; DB is the fallback, not a parallel system |
| **Idempotency keys** on `POST /links` (client-supplied, hashed) | Network retries are a fact of life; without this, every retry creates a duplicate short code |
| **Use durable queues, persistent messages, and a DLX** for every RabbitMQ queue | Non-durable queues lose everything on broker restart. DLX catches poison messages instead of looping forever |
| **Bound the click-ingestor batch** (e.g. 500 events or 1s, whichever first) | Unbounded batches mean a backlog turns into a single giant transaction that locks the analytics table |
| **Index `(short_code)` UNIQUE and `(owner_id, created_at)`** on the links table | Lookup-by-code is the hot read; lookup-by-owner is the dashboard query. Everything else is rare |
| **Use `SELECT ... FOR UPDATE SKIP LOCKED`** in the expiry-sweeper | Lets multiple sweeper workers run safely without stepping on each other |
| **Validate URLs server-side** before insert (scheme, length, blocklist) | Open redirects are a phishing vector; length caps prevent DB bloat |
| **Return 301 for permanent links, 302 for temporary** | Browsers and CDNs cache 301s aggressively; using 301 for a link that might change is a self-inflicted bug |
| **Wire structured logs with a request id** that propagates into worker messages | When a webhook fails 30 minutes after the click, you want to trace it back to the original request |

---

## ❌ DON'T

| Don't | Why it hurts |
| --- | --- |
| Don't do analytics aggregation inside the FastAPI request | Adds DB write contention to the hot path; the queue exists for exactly this |
| Don't use `INSERT ... ON CONFLICT DO UPDATE` to "upsert" short codes | Quietly hands out the same code to different URLs under race conditions. Generate, then insert with `ON CONFLICT DO NOTHING` and retry on collision |
| Don't store click events in Redis "to be fast" | Redis is not durable by default; you'll lose events on restart and have no recovery story |
| Don't skip the migration because "it's just a nullable column" | Adding a column without a migration means dev/prod drift. The next deploy that depends on it will fail at runtime, not at PR review |
| Don't catch-and-swallow exceptions in workers | A silent failure means the message gets ack'd as if it succeeded. Let it raise → DLX → alert |
| Don't put business logic in Alembic migrations | Migrations run once; business logic changes weekly. Backfill jobs belong in scripts, not migrations |
| Don't make the redirect handler async-await a webhook call | One slow customer endpoint will tank your p99 for everyone. Webhooks go through the queue |
| Don't hand-roll a token bucket in Postgres for rate limiting | Use Redis with `INCR` + `EXPIRE`. Postgres rate limiting collapses under the load it's meant to protect against |
| Don't return the internal numeric link id in API responses | Lets anyone enumerate every link in the system. Return the short code or a UUID |

---

## 🎓 Design notes (worth understanding *why*)

**Why Redis *and* RabbitMQ instead of one of them?**
They solve different problems. Redis is for *reading fast* — the redirect
path needs sub-millisecond lookups. RabbitMQ is for *writing reliably without
blocking* — click events must survive a worker crash and get processed
exactly-once-ish. Trying to do queueing in Redis (lists, streams) is workable
at small scale but you re-implement durability, DLX, and consumer groups
poorly. Trying to use RabbitMQ as a cache is a category error.

**Why fire-and-forget click publishing instead of awaiting the ack?**
Awaiting the broker's ack adds 1–5ms to every redirect and creates a hard
dependency on RabbitMQ uptime. The hot path uses a small in-process buffer
that flushes asynchronously; if the broker is down, we lose at most a few
seconds of click events from one process — acceptable for analytics, never
acceptable for the redirect itself.

**Why is the short code immutable?**
A short code is a public identifier that may be printed on physical media.
Mutating it is equivalent to deleting it from the user's perspective. The
"edit a link's destination" feature updates the `long_url` field on the same
row; the code stays.

**Why separate worker processes per queue and not one worker that handles
all queues?**
Failure isolation. The webhook dispatcher routinely hits slow customer
endpoints; the click ingestor is CPU-bound on JSON parsing; the expiry
sweeper is I/O-bound on Postgres. Mixing them means one slow webhook
starves analytics ingestion. Separate processes also mean you can scale
each queue independently.

**Why base62 short codes and not UUIDs?**
UUIDs are 22+ characters base64; users hate long short links. Base62 (`a-zA-Z0-9`)
gives you 62^7 ≈ 3.5 trillion codes in 7 chars — enough headroom for any
realistic scale, short enough to type. The collision rate is negligible if
you generate randomly and `INSERT ... ON CONFLICT DO NOTHING` with retry.

**Why is "Postgres is down" a worse outage than "Redis is down"?**
Redis down = cache miss for every request → Postgres takes the load → slow
but correct. Postgres down = no source of truth → new links can't be
created, expirations can't be checked, analytics writes pile up in the
queue. Capacity-plan Postgres for the bad day, not the average one.

---

## File layout

```
linklite/
├── .env.example
├── docker-compose.yml          # postgres, redis, rabbitmq, app
├── alembic.ini
├── alembic/versions/           # migrations (one per schema change)
├── pyproject.toml
├── app/
│   ├── main.py                 # FastAPI app factory
│   ├── api/
│   │   ├── redirect.py         # GET /{short_code} — hot path
│   │   ├── links.py            # POST /links, GET /links/{id}, etc.
│   │   └── stats.py            # GET /links/{id}/stats
│   ├── core/
│   │   ├── config.py           # Pydantic BaseSettings
│   │   ├── db.py               # async SQLAlchemy session
│   │   ├── cache.py            # Redis client + helpers (with TTL guard)
│   │   └── broker.py           # RabbitMQ publisher
│   ├── models/                 # SQLAlchemy models
│   ├── schemas/                # Pydantic request/response models
│   └── services/
│       ├── shortener.py        # base62 generation + collision retry
│       └── links.py            # business logic for create/update/expire
├── workers/
│   ├── click_ingestor.py       # batches click events → Postgres
│   ├── webhook_dispatcher.py   # delivers webhooks with retry + DLX
│   └── expiry_sweeper.py       # soft-deletes expired links, invalidates cache
└── tests/
    ├── conftest.py             # fixtures: app, db, redis, rabbitmq
    ├── test_redirect.py        # hot path: cache hit, miss, click publish
    ├── test_links_api.py       # CRUD + idempotency
    └── workers/                # one test file per worker
```

## When to use this

Pull this doc into context when working on:
- The redirect path or anything touching p99 latency
- New API endpoints that read or write links
- New worker queues, or changes to existing ones
- Schema changes (every one of these needs a migration)
- Cache invalidation logic — any time `long_url` changes, Redis needs to know
- Incident response: "redirects are slow", "clicks aren't showing up", "webhooks are duplicated"

Do **not** pull this doc for: marketing-site work, billing/subscription
logic, the admin dashboard frontend. Those have their own contexts.
