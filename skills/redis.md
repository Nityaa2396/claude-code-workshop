# Redis — LinkLite cache layer

Operational handbook for the Redis layer. Patterns you can copy, commands you
can run, and the gotchas that bite. Pair this with [linklite.md](linklite.md)
for system context.

**Golden rule:** Redis is **derivable**. Anything in it must be reconstructible
from Postgres. If you'd panic when Redis flushes, you're using it wrong.

---

## Key naming

One namespace per concern. Colons separate. Never overload a key.

| Pattern | Purpose | TTL |
| --- | --- | --- |
| `link:{short_code}` | short_code → long_url cache | `CACHE_TTL_SECONDS` (default 86400) |
| `rl:{ip}:{minute}` | rate-limit counter, per-IP per-minute | 60s |
| `lock:link:{short_code}` | dogpile lock on cache miss | 5s |
| `idem:{hash}` | idempotency dedupe for `POST /links` | 600s |

Conventions:
- Lowercase, colon-separated, never spaces.
- Include the entity in the prefix (`link:`, not just the code) so `SCAN MATCH link:*` works.
- Never embed PII in keys — keys end up in `MONITOR` output and slow-log.

---

## Client setup

Single `redis.asyncio.Redis` instance per process, pooled. Defined in
[app/core/cache.py](../module-1/prd-generator/app/core/cache.py) (or wherever
LinkLite lives in your tree).

```python
# app/core/cache.py
from redis.asyncio import Redis, ConnectionPool
from app.core.config import settings

_pool = ConnectionPool.from_url(
    settings.REDIS_URL,
    max_connections=50,
    decode_responses=True,         # str in/out, no manual .decode()
    health_check_interval=30,
)

def get_redis() -> Redis:
    return Redis(connection_pool=_pool)
```

`decode_responses=True` is a one-way decision — flip it later and every
existing call site breaks. Pick it now.

---

## The TTL guard (non-negotiable)

Every key needs a TTL. Wrap `set` so a missing TTL is a programming error,
not a silent leak.

```python
# app/core/cache.py
class CacheError(RuntimeError): ...

async def set_with_ttl(r: Redis, key: str, value: str, ttl_seconds: int) -> None:
    if ttl_seconds <= 0:
        raise CacheError(f"TTL must be > 0 (got {ttl_seconds}) for key {key!r}")
    await r.set(key, value, ex=ttl_seconds)
```

**Use `set_with_ttl` everywhere.** `r.set(...)` without a TTL should fail
code review. A pre-commit grep helps:

```bash
git grep -nE '\bredis\.set\(|\br\.set\(' app/ workers/ | grep -v 'ex='
```

---

## Read-through cache (the redirect hot path)

Single code path. Cache miss falls through to Postgres, then warms Redis.

```python
# app/api/redirect.py
async def resolve(short_code: str, r: Redis, db: AsyncSession) -> str | None:
    cached = await r.get(f"link:{short_code}")
    if cached is not None:
        return cached  # may be the "" sentinel — see negative caching below

    row = await db.scalar(
        select(Link.long_url).where(Link.short_code == short_code, Link.deleted_at.is_(None))
    )
    # Negative caching: store "" briefly so a flood of bad codes doesn't hammer Postgres.
    await set_with_ttl(r, f"link:{short_code}", row or "", ttl_seconds=60 if not row else settings.CACHE_TTL_SECONDS)
    return row
```

Caller treats `""` as 404. Negative TTL is short on purpose — a code created
moments after a 404 lookup needs to become resolvable quickly.

---

## Cache invalidation

The only writes that invalidate Redis: `long_url` change, soft-delete, expiry.
Short codes are immutable, so `link:{short_code}` is the only key to touch.

```python
# app/services/links.py
async def update_long_url(link_id: int, new_url: str, r: Redis, db: AsyncSession) -> None:
    async with db.begin():
        link = await db.get(Link, link_id, with_for_update=True)
        link.long_url = new_url
    # Invalidate AFTER commit — a crash between commit and DEL is recoverable
    # (stale cache, TTL bounds the damage). The reverse is not.
    await r.delete(f"link:{link.short_code}")
```

Order matters: **commit Postgres, then DEL Redis.** Reverse order = a reader
between DEL and commit re-warms the cache from the *old* row.

The expiry-sweeper does the same dance per row it soft-deletes.

---

## Rate limiting (`INCR` + `EXPIRE`)

Fixed-window counter. Cheap, good enough for "stop abuse," not a precision instrument.

```python
async def allow(r: Redis, ip: str, limit: int = 60) -> bool:
    minute = int(time.time() // 60)
    key = f"rl:{ip}:{minute}"
    pipe = r.pipeline(transaction=False)
    pipe.incr(key)
    pipe.expire(key, 65)  # 65, not 60 — covers clock skew at the boundary
    count, _ = await pipe.execute()
    return count <= limit
```

Pipeline both commands or `EXPIRE` may race with the first `INCR` and you
end up with a key that never expires. (Yes, this happens.)

---

## Dogpile / thundering herd

When a hot key expires, every concurrent request misses simultaneously and
stampedes Postgres. Use a short lock so only one request rebuilds.

```python
async def resolve_with_lock(short_code: str, r: Redis, db: AsyncSession) -> str | None:
    cached = await r.get(f"link:{short_code}")
    if cached is not None:
        return cached or None

    lock_key = f"lock:link:{short_code}"
    got_lock = await r.set(lock_key, "1", ex=5, nx=True)
    if not got_lock:
        await asyncio.sleep(0.05)  # brief backoff, then re-read
        cached = await r.get(f"link:{short_code}")
        return cached or None if cached is not None else None

    try:
        row = await db.scalar(select(Link.long_url).where(Link.short_code == short_code))
        await set_with_ttl(r, f"link:{short_code}", row or "", ttl_seconds=settings.CACHE_TTL_SECONDS if row else 60)
        return row
    finally:
        await r.delete(lock_key)
```

Only enable this for keys you've confirmed are hot — adds a round-trip
otherwise. Run it on the top-N codes, not every code.

---

## redis-cli — the commands you'll actually use

```bash
# Connect (uses REDIS_URL pattern)
redis-cli -u "$REDIS_URL"

# Inspect a key (look at TTL — if -1, it's a bug)
redis-cli -u "$REDIS_URL" TTL link:abc123
redis-cli -u "$REDIS_URL" GET link:abc123

# Find keys without a TTL (NEVER run KEYS in prod — use SCAN)
redis-cli -u "$REDIS_URL" --scan --pattern 'link:*' \
  | xargs -I{} sh -c 'echo -n "{} "; redis-cli -u "$REDIS_URL" TTL {}' \
  | awk '$2 == -1'

# Cache hit rate (since last reset)
redis-cli -u "$REDIS_URL" INFO stats | grep -E 'keyspace_(hits|misses)'

# Memory pressure
redis-cli -u "$REDIS_URL" INFO memory | grep -E 'used_memory_human|maxmemory_human|mem_fragmentation_ratio'

# What's slow
redis-cli -u "$REDIS_URL" SLOWLOG GET 10

# Watch live commands (DEV ONLY — MONITOR halves throughput)
redis-cli -u "$REDIS_URL" MONITOR

# Find biggest keys (sampled, safe in prod)
redis-cli -u "$REDIS_URL" --bigkeys

# Targeted invalidation (don't FLUSHDB)
redis-cli -u "$REDIS_URL" DEL link:abc123
```

`KEYS *` and `FLUSHDB` will get you paged. `SCAN` is non-blocking; use it.

---

## Eviction policy

Set `maxmemory-policy allkeys-lru` (or `allkeys-lfu` if traffic is heavily
skewed to a small hot set). Verify in prod:

```bash
redis-cli -u "$REDIS_URL" CONFIG GET maxmemory-policy
```

`noeviction` (the default) means writes start failing when memory fills.
That turns a cache-warming SETEX into a 500. Don't ship with the default.

---

## Testing

Use a real Redis (the docker-compose one) on a non-default DB index. Mocks
hide TTL and pipeline bugs.

```python
# tests/conftest.py
@pytest.fixture
async def redis_client():
    r = Redis.from_url(settings.REDIS_URL.replace("/0", "/15"), decode_responses=True)
    await r.flushdb()  # DB 15 is the test DB only — never /0
    yield r
    await r.aclose()

# tests/test_cache.py
async def test_set_with_ttl_rejects_zero(redis_client):
    with pytest.raises(CacheError):
        await set_with_ttl(redis_client, "link:x", "https://example.com", ttl_seconds=0)

async def test_invalidation_removes_key(redis_client, db_session):
    await set_with_ttl(redis_client, "link:abc", "https://old.example.com", 3600)
    await update_long_url(link_id=1, new_url="https://new.example.com", r=redis_client, db=db_session)
    assert await redis_client.get("link:abc") is None
```

Hard-code DB 15 for tests. A test that runs against `/0` and calls `flushdb`
is a footgun aimed at production the day someone runs tests with prod env vars.

---

## Gotchas

- **`SET` without `ex=`** silently creates an immortal key. The `set_with_ttl`
  wrapper exists for this reason — don't bypass it.
- **`INCR` + `EXPIRE` not pipelined** — if the process dies between commands,
  the counter is immortal. Always pipeline.
- **`decode_responses=True` mismatch** — mixing `bytes` and `str` clients
  against the same keys gives confusing `b'...'` vs `'...'` bugs. Pick one
  per process.
- **Invalidation order** — DEL before commit lets readers re-warm stale data.
  Commit first, then DEL.
- **`KEYS` in prod** — blocks the single Redis thread. With a million keys
  that's seconds of total stall. Use `SCAN`.
- **`MONITOR` in prod** — sends every command to your client. Easy to OOM
  the box you're running it from and slow the broker for everyone.
- **Connection pool exhaustion** — symptoms look like Redis being slow but
  it's actually you. Check `CLIENT LIST | wc -l` against `max_connections`.
- **Cluster mode multi-key ops** — `MGET link:a link:b` only works if keys
  hash to the same slot. We're single-node today; if we shard, use hash
  tags: `link:{a}` and `link:{b}` both hash on the literal `link:`.
- **Negative cache TTL too long** — caching `""` for an hour means a code
  created right after a 404 stays "missing" for an hour. 60s is the cap.
- **Persistence assumptions** — RDB snapshots can lose the last few seconds
  on crash. AOF with `everysec` is better but still not a database. If you
  ever feel tempted to "just store it in Redis," re-read the golden rule.

---

## When to pull this doc into context

- Touching anything in `app/core/cache.py` or `app/api/redirect.py`
- Adding a new cached entity (new key prefix, new TTL decision)
- Cache invalidation bugs ("stale URL after edit", "404s persist")
- Latency incidents on the redirect path
- Capacity / memory pressure on the Redis instance
- Writing tests that touch Redis

Skip this doc for: queue/worker work (RabbitMQ has its own gotchas),
schema/migration work, anything in the marketing site.
