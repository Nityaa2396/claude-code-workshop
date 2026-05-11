# PostgreSQL — LinkLite source of truth

Operational handbook for the database layer. Schema design, Alembic
migration patterns, index discipline, and the gotchas that turn a small
schema change into a 2am incident. Pair with [linklite.md](../CLAUDE.md)
for system context.

**Golden rule:** Postgres is the source of truth. Everything in Redis or
RabbitMQ is derivable from here. Treat schema changes accordingly — once a
column exists in prod, you live with it.

---

## Schema overview

Four tables. Everything else is derivable.

```
users           ← owners of links (auth lives elsewhere; this is just the FK target)
links           ← the catalog. short_code → long_url + metadata
click_events    ← raw click log, written by click_ingestor in batches
link_aggregates ← rolled-up counters per (link_id, day) — what the dashboard reads
```

`click_events` is append-only and high-volume. `link_aggregates` is what
`GET /links/{id}/stats` actually queries — never scan the raw events table
from a request handler.

---

## The `links` table (the one that matters)

```python
# app/models/link.py
from sqlalchemy import String, Boolean, DateTime, ForeignKey, BigInteger, Index, func
from sqlalchemy.orm import Mapped, mapped_column, relationship
from app.core.db import Base

class Link(Base):
    __tablename__ = "links"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    short_code: Mapped[str] = mapped_column(String(16), nullable=False)
    long_url: Mapped[str] = mapped_column(String(2048), nullable=False)
    owner_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("users.id", ondelete="RESTRICT"), nullable=False)
    permanent: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default="true")
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )

    __table_args__ = (
        Index("ix_links_short_code", "short_code", unique=True),
        Index("ix_links_owner_created", "owner_id", "created_at"),
        Index("ix_links_active_expiry", "expires_at",
              postgresql_where="deleted_at IS NULL AND expires_at IS NOT NULL"),
    )
```

Key decisions and *why*:

- **`BigInteger` for `id`**, not UUID. Smaller, faster joins. UUID anywhere
  user-visible is fine — the *internal* id stays `BIGINT` and never leaves
  the API boundary (see [linklite.md](../CLAUDE.md) don't #9).
- **`short_code String(16)`, not `Text`.** Bounded length is a sanity check
  at the schema layer. 16 chars is way more than base62-7 needs; leaves room.
- **`DateTime(timezone=True)`** everywhere. Naive timestamps in Postgres
  are a footgun — one server in UTC, one in PT, and the analytics are wrong.
- **`server_default=func.now()`**, not Python `datetime.utcnow()`. The
  database owns time. Two app processes with skewed clocks should not
  produce skewed rows.
- **`deleted_at` soft-delete**, not row deletion. Lets the expiry sweeper
  invalidate cache and run analytics rollups before the row vanishes; lets
  support recover an "accidentally expired" link.
- **`ON DELETE RESTRICT`** on `owner_id`. Deleting a user with live links is
  almost certainly a mistake — surface it as an error, don't cascade away
  a million working short codes.

---

## Indexes — the three on `links` and why

| Index | Used by | Without it |
| --- | --- | --- |
| `ix_links_short_code` UNIQUE | every redirect cache miss | seqscan per redirect, p99 catastrophe |
| `ix_links_owner_created` (owner_id, created_at) | dashboard list endpoint | dashboard times out for big accounts |
| `ix_links_active_expiry` PARTIAL on `expires_at` WHERE not deleted and has expiry | expiry sweeper | sweeper scans every link every minute |

**Stop there.** Every additional index is a write tax on the redirect path
(creates and updates touch every index) and storage. "Just in case"
indexes never get removed.

The partial index pattern is the single biggest win in this schema. The
sweeper only cares about rows where `expires_at IS NOT NULL AND deleted_at
IS NULL` — typically <1% of the table. A partial index on that predicate is
~100× smaller than a full index and the planner uses it for the sweeper
query and nothing else.

```python
Index("ix_links_active_expiry", "expires_at",
      postgresql_where="deleted_at IS NULL AND expires_at IS NOT NULL")
```

Sanity-check with `EXPLAIN` before shipping any new index — see "EXPLAIN" below.

---

## SQLAlchemy 2.x async — session per request

```python
# app/core/db.py
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine, AsyncSession
from sqlalchemy.orm import DeclarativeBase
from app.core.config import settings

class Base(DeclarativeBase): ...

engine = create_async_engine(
    settings.DATABASE_URL,
    pool_size=10,
    max_overflow=20,
    pool_pre_ping=True,    # detect stale connections after pgbouncer recycles
    pool_recycle=1800,     # recycle every 30 min — survives idle-disconnect policies
    echo=False,            # never True in prod — logs every query at INFO
)

async_session = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)

async def dispose_engine(eng) -> None:
    await eng.dispose()
```

`expire_on_commit=False` is the async-session standard — committing then
touching attributes shouldn't trigger an implicit refetch.

**One session per request.** The dependency in
[fastapi.md](fastapi.md#dependencies) does this; do not create sessions
inside services or helpers.

### pgbouncer in transaction mode — what changes

Under load LinkLite runs behind pgbouncer in transaction-pooling mode. That
mode is incompatible with:
- Server-side prepared statements (SQLAlchemy's default). Set
  `prepared_statement_cache_size=0` on the asyncpg dialect URL or use
  `?prepared_statement_cache_size=0` query param.
- `LISTEN/NOTIFY` (the connection isn't yours between statements).
- Session-level `SET` (use `SET LOCAL` inside a transaction instead).
- Advisory locks scoped to the session (use transaction-scoped advisory locks).

If a query suddenly fails with `prepared statement "__asyncpg_stmt_..." does
not exist`, you forgot the prepared-statement cache flag.

---

## Alembic — the workflow that doesn't bite

Every schema change ships in the same PR as the model change. Non-negotiable
(see [linklite.md](../CLAUDE.md) CRITICAL #5).

```bash
# 1. Edit the model (e.g. app/models/link.py)

# 2. Autogenerate the migration — diff against the live dev DB
alembic revision --autogenerate -m "add permanent flag to links"

# 3. ALWAYS READ THE GENERATED FILE. Autogen misses things and adds others.
$EDITOR alembic/versions/<latest>.py

# 4. Apply locally, verify
alembic upgrade head
psql $DATABASE_URL -c "\d links"

# 5. Test downgrade actually works (it usually doesn't if you don't check)
alembic downgrade -1
alembic upgrade head

# 6. Commit migration + model change together
```

### What autogenerate misses

- **CHECK constraints** — usually skipped, must add manually.
- **Server defaults** — sometimes generates them, sometimes not. Verify.
- **Index method changes** (btree → GIN, etc.) — diffs as no-op.
- **Column renames** — detected as drop + add, which deletes data. Always
  rewrite as `op.alter_column(..., new_column_name=...)`.
- **Enum value additions** — generates `ALTER TYPE ... ADD VALUE` which is
  fine in PG12+ but cannot run inside a transaction (see below).
- **Partial indexes** — sometimes the `postgresql_where` predicate doesn't
  round-trip. Verify the generated `op.create_index(..., postgresql_where=...)`
  matches the model exactly.

`--autogenerate` is a starting point, not a finished migration.

---

## Migration patterns

### Adding a non-null column (the right way)

The naive `ALTER TABLE ADD COLUMN foo NOT NULL DEFAULT '...'` rewrites the
whole table on PG10 and earlier, and even on PG11+ a default that involves
volatile functions does. For a 50M-row links table, this is multi-minute
downtime.

Three-step pattern:

```python
# Migration A: add as nullable
def upgrade():
    op.add_column("links", sa.Column("permanent", sa.Boolean(), nullable=True))

# Migration B (separate PR, after deploy A): backfill in batches
def upgrade():
    op.execute("UPDATE links SET permanent = true WHERE permanent IS NULL")
    # For big tables, do this in a script, NOT a migration — see "don'ts"

# Migration C: set NOT NULL + default
def upgrade():
    op.alter_column("links", "permanent",
                    nullable=False, server_default=sa.text("true"))
```

On a small table (<1M rows), one migration with `server_default` is fine —
PG11+ does a fast metadata-only `ADD COLUMN` for constant defaults.

### Adding an index without blocking writes

```python
def upgrade():
    op.create_index(
        "ix_links_owner_created",
        "links",
        ["owner_id", "created_at"],
        postgresql_concurrently=True,
    )

# REQUIRED for CONCURRENTLY:
def upgrade(): ...  # as above
# Add at the top of the file:
# revision = "..."; down_revision = "..."
# branch_labels = None; depends_on = None
# (autogenerate sets these correctly)

# AND the migration must not run in a transaction:
def upgrade(): ...
# at module level after imports:
from alembic import op
# ...
# In env.py or per-migration, set:
#   with context.begin_transaction(): is bypassed for this one
```

The cleaner pattern: a separate migration file with
`transactional_ddl = False` flag, or wrap in a custom op. Alembic doesn't
make this elegant — see the
[Alembic FAQ on CONCURRENTLY](https://alembic.sqlalchemy.org/en/latest/cookbook.html).
The point: **never `CREATE INDEX` (non-concurrent) on a hot table in prod.**
It takes an `ACCESS EXCLUSIVE` lock and blocks every read and write.

### Renaming a column safely (zero-downtime)

If old code is still running, dropping the old name breaks it. Two deploys:

1. Migration: add new column, dual-write in app code, backfill.
2. Migration (next deploy): drop old column, switch reads to new name.

For LinkLite at current scale this is overkill — schedule a short
maintenance window and rename in one step. Document the choice in the
migration message.

---

## Querying — patterns and EXPLAIN

### The redirect lookup

```python
# app/services/shortener.py
async def lookup_long_url(db: AsyncSession, short_code: str) -> tuple[str, bool] | None:
    row = await db.execute(
        select(Link.long_url, Link.permanent)
        .where(Link.short_code == short_code, Link.deleted_at.is_(None))
    )
    return row.one_or_none()
```

`EXPLAIN ANALYZE` this query — must show **Index Scan using
ix_links_short_code**, not Seq Scan. If it shows Seq Scan, the index is
missing or the planner thinks the table is tiny (run `ANALYZE links`).

```sql
EXPLAIN (ANALYZE, BUFFERS) SELECT long_url, permanent
FROM links WHERE short_code = 'abc1234' AND deleted_at IS NULL;
```

Expected output starts with `Index Scan using ix_links_short_code` and
returns in <1ms.

### The expiry sweeper — `FOR UPDATE SKIP LOCKED`

Multiple sweeper workers must not step on each other.

```python
# workers/expiry_sweeper.py
async def claim_expired(db: AsyncSession, batch_size: int = 100) -> list[Link]:
    result = await db.execute(
        select(Link)
        .where(
            Link.expires_at < func.now(),
            Link.deleted_at.is_(None),
        )
        .order_by(Link.expires_at)
        .limit(batch_size)
        .with_for_update(skip_locked=True)
    )
    return list(result.scalars())
```

`skip_locked=True` is the magic — workers that arrive after the first one
just skip past the locked rows instead of blocking. Without it, N workers
become 1 effective worker with N-1 stuck waiting.

The query uses `ix_links_active_expiry` (the partial index). Verify with
EXPLAIN — if it falls back to a seqscan, the partial predicate doesn't match
the query and the index is useless.

### Batch insert (click ingestor)

```python
# workers/click_ingestor.py
from sqlalchemy.dialects.postgresql import insert as pg_insert

async def insert_click_batch(db: AsyncSession, rows: list[dict]) -> None:
    stmt = pg_insert(ClickEvent).values(rows)
    stmt = stmt.on_conflict_do_nothing(index_elements=["message_id"])
    await db.execute(stmt)
    await db.commit()
```

`ON CONFLICT DO NOTHING` on `message_id` makes the consumer idempotent —
re-delivered RabbitMQ messages don't double-count clicks. Pairs with the
unique index on `click_events.message_id`.

**Do not use `ON CONFLICT DO UPDATE` for short_code generation** —
see [linklite.md](../CLAUDE.md) don't #2. The right pattern is generate →
`ON CONFLICT DO NOTHING` → retry on miss.

---

## psql — commands you'll actually use

```bash
# Connect
psql "$DATABASE_URL"

# Schema inspection
\d links                 # table definition + indexes + constraints
\d+ links                # same, plus storage and stats
\di+ links*              # index sizes
\dt+                     # all tables with sizes

# Query plan + actual timings
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) <query>;

# Find unused indexes (candidates for dropping)
SELECT schemaname, relname, indexrelname, idx_scan
FROM pg_stat_user_indexes
WHERE idx_scan = 0 AND indexrelname NOT LIKE '%_pkey'
ORDER BY pg_relation_size(indexrelid) DESC;

# Find slow / frequent queries (requires pg_stat_statements extension)
SELECT calls, mean_exec_time::int AS avg_ms, total_exec_time::int AS total_ms, query
FROM pg_stat_statements
ORDER BY total_exec_time DESC LIMIT 20;

# Table bloat estimate (quick + dirty)
SELECT relname, n_dead_tup, n_live_tup,
       round(n_dead_tup * 100.0 / NULLIF(n_live_tup, 0), 1) AS dead_pct
FROM pg_stat_user_tables ORDER BY n_dead_tup DESC LIMIT 10;

# Active queries / blockers
SELECT pid, state, wait_event_type, wait_event, query
FROM pg_stat_activity WHERE state != 'idle';

# Kill a runaway query (after you've confirmed pid)
SELECT pg_cancel_backend(<pid>);     -- polite
SELECT pg_terminate_backend(<pid>);  -- forceful

# Lock detective work
SELECT bl.pid AS blocked_pid, kl.pid AS blocking_pid,
       a.query AS blocked_query, ka.query AS blocking_query
FROM pg_locks bl JOIN pg_stat_activity a ON a.pid = bl.pid
JOIN pg_locks kl ON kl.locktype = bl.locktype AND kl.pid != bl.pid
JOIN pg_stat_activity ka ON ka.pid = kl.pid
WHERE NOT bl.granted AND kl.granted;
```

Run `ANALYZE links;` after bulk inserts or a long load — without fresh
statistics the planner picks bad plans for hours.

---

## Transactions + isolation

- **Default isolation is READ COMMITTED.** Fine for everything in LinkLite.
- **Don't reach for SERIALIZABLE** unless you have a specific anomaly to
  prevent. It adds retry-on-conflict logic to every caller.
- **Wrap multi-statement writes in `async with db.begin():`.** Implicit
  per-statement transactions on writes is how you get half-written state on
  exception.
- **Read-only handlers don't need explicit transactions.** SQLAlchemy starts
  one lazily; commit/rollback is automatic on session close.
- **Long-running transactions are the enemy.** They hold `xmin`, which
  blocks vacuum, which causes bloat. A 1-hour transaction on `links` will
  let dead tuples accumulate for the whole table for an hour.

---

## Gotchas

- **Implicit type casts kill index usage.** `WHERE short_code = 12345`
  (integer) against a `VARCHAR` column casts the column and the index is
  unused. Always quote/parameterize properly — SQLAlchemy does this, raw SQL
  in scripts often doesn't.
- **`SELECT *` in production code.** Schema changes that add columns
  silently bloat every query. Be explicit about columns, especially on hot
  paths.
- **`NULL` semantics in unique indexes.** Multiple NULLs are allowed in a
  unique index by default. If `short_code` were ever nullable this would
  bite — it's NOT NULL precisely to avoid this.
- **`offset` pagination at scale.** `OFFSET 100000 LIMIT 50` scans 100050
  rows. Use keyset pagination (`WHERE created_at < $cursor ORDER BY
  created_at DESC LIMIT 50`) for the dashboard.
- **`CREATE INDEX` without `CONCURRENTLY` on hot tables.** Takes an
  `ACCESS EXCLUSIVE` lock, blocks reads and writes for the duration. On a
  big table that's an outage. Always `CONCURRENTLY` in prod migrations.
- **`CREATE INDEX CONCURRENTLY` inside a transaction.** It can't run there.
  Alembic wraps migrations in a transaction by default — disable per-file
  or use a raw SQL migration.
- **`ALTER TYPE ... ADD VALUE` inside a transaction.** PG12+ allows it but
  it's still finicky; safer in its own migration with transactional DDL
  off.
- **`SET search_path` on a pgbouncer transaction-mode connection.** Doesn't
  persist past the transaction. Use `SET LOCAL` or qualify table names.
- **`pool_pre_ping=False` behind pgbouncer.** When pgbouncer recycles a
  backend, your pool hands out a dead connection on the next request. Always
  `pool_pre_ping=True` in this setup.
- **`autoflush=True` in a session that loops.** SQLAlchemy flushes pending
  changes on every query — can turn a 1k-row loop into 1k round-trips.
  Disable autoflush in batch processors.
- **Forgetting `ANALYZE` after a bulk load.** Stats are stale, planner picks
  seqscans, p99 doubles, you spend an hour debugging "the database is slow"
  before remembering.
- **`pg_dump` from a hot prod replica.** Long-running transaction → vacuum
  blocked → bloat. Use a logical replica or scheduled snapshot.
- **Migrations doing data backfills.** Migrations must be fast and
  idempotent. Big backfills go in scripts, gated by a feature flag, run
  out-of-band. See [linklite.md](../CLAUDE.md) don't #6.
- **`enum` types and removing values.** Postgres doesn't support
  `ALTER TYPE ... DROP VALUE`. Use VARCHAR + CHECK constraint instead, or
  commit to never removing enum values.

---

## When to pull this doc into context

- Adding, modifying, or removing a column / index / constraint
- Writing or reviewing an Alembic migration
- Designing a new table or relationship
- Query performance issues (anything that involves EXPLAIN)
- Investigating bloat, vacuum problems, or replica lag
- Capacity planning or load tests touching the DB

Skip this doc for: cache mechanics ([redis.md](redis.md)), broker /
worker topology ([rabbitmq.md](rabbitmq.md)), HTTP layer
([fastapi.md](fastapi.md)), or anything not touching the database.
