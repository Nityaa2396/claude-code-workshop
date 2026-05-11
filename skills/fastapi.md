# FastAPI — LinkLite web layer

Operational handbook for the FastAPI layer. Copy-pasteable patterns, request
shapes, and the sharp edges that hurt p99. Pair with [linklite.md](../CLAUDE.md)
for system context and [redis.md](redis.md) for the cache layer it leans on.

**Golden rule:** the redirect handler does the **minimum** work to return a
301. Cache lookup → fallback DB read → fire-and-forget publish → redirect.
Anything else belongs on another layer.

---

## App factory + lifespan

One factory, lifespan-managed resources. No module-level connection objects —
they leak across tests and survive past shutdown.

```python
# app/main.py
from contextlib import asynccontextmanager
from fastapi import FastAPI
from app.core.config import settings
from app.core.db import engine, dispose_engine
from app.core.cache import get_redis, close_redis
from app.core.broker import connect_broker, close_broker
from app.api import redirect, links, stats

@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.redis = get_redis()
    app.state.broker = await connect_broker(settings.RABBITMQ_URL)
    yield
    await close_redis(app.state.redis)
    await close_broker(app.state.broker)
    await dispose_engine(engine)

def create_app() -> FastAPI:
    app = FastAPI(
        title="LinkLite",
        lifespan=lifespan,
        # Mount the redirect router LAST — its catch-all "/{short_code}"
        # will swallow anything routed after it.
    )
    app.include_router(links.router, prefix="/links")
    app.include_router(stats.router, prefix="/links")
    app.include_router(redirect.router)  # must be last — see comment above
    return app

app = create_app()
```

Run dev: `uvicorn app.main:app --reload --port 8000`
Run prod: `uvicorn app.main:app --workers 4 --no-access-log` behind nginx/Caddy.

`--no-access-log` in prod — uvicorn's access log dupes what your structured
middleware already emits, and it logs full URLs (violates rule #7).

---

## Dependencies

One dependency per resource. Always `Depends(...)`, never global lookups.

```python
# app/api/deps.py
from typing import Annotated
from fastapi import Depends, Header, HTTPException, Request
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.db import async_session

async def get_db() -> AsyncSession:
    async with async_session() as s:
        yield s

def get_cache(request: Request) -> Redis:
    return request.app.state.redis

def get_broker(request: Request):
    return request.app.state.broker

async def require_idempotency_key(
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> str:
    if not idempotency_key or len(idempotency_key) > 128:
        raise HTTPException(400, "Idempotency-Key header required (≤128 chars)")
    return idempotency_key

DB = Annotated[AsyncSession, Depends(get_db)]
Cache = Annotated[Redis, Depends(get_cache)]
Broker = Annotated[object, Depends(get_broker)]
IdemKey = Annotated[str, Depends(require_idempotency_key)]
```

Type aliases (`DB`, `Cache`, ...) keep route signatures readable. Use them
everywhere — they document intent and let you swap implementations in tests.

---

## The redirect hot path

The whole point of this service. Everything here is on the critical path.

```python
# app/api/redirect.py
from fastapi import APIRouter, BackgroundTasks, Response
from fastapi.responses import RedirectResponse
from app.api.deps import DB, Cache, Broker
from app.services.shortener import resolve_short_code
from app.services.events import publish_click

router = APIRouter()

@router.get("/{short_code}", include_in_schema=False)
async def redirect_to_long_url(
    short_code: str,
    request: Request,
    background: BackgroundTasks,
    db: DB,
    cache: Cache,
    broker: Broker,
) -> Response:
    if len(short_code) > 16 or not short_code.isalnum():
        return Response(status_code=404)  # cheap pre-filter, no DB hit

    long_url, is_permanent = await resolve_short_code(short_code, cache, db)
    if not long_url:
        return Response(status_code=404)

    # Fire-and-forget. Do NOT await the broker — see linklite.md rule #2.
    background.add_task(publish_click, broker, short_code, request.client.host)

    return RedirectResponse(
        url=long_url,
        status_code=301 if is_permanent else 302,
    )
```

Things that are **deliberately not here**:
- No `await broker.publish(...)` — that's a 1–5ms tax + a hard dep on RabbitMQ.
- No analytics math, no DB writes, no auth check (public endpoint by design).
- No structured response model — `RedirectResponse` is the contract.
- No `try/except` around `publish_click` — `BackgroundTasks` swallows + logs.

`BackgroundTasks` runs after the response is sent but in the same worker
process. Fine for cheap publishes; **don't** use it for slow I/O — that ties
up the worker. For anything heavier than enqueue, use a real worker queue.

---

## POST /links — idempotent create

Idempotency key is **required**, not optional. Retries are a fact of life.

```python
# app/schemas/links.py
from pydantic import BaseModel, HttpUrl, Field, field_validator

class LinkCreate(BaseModel):
    long_url: HttpUrl
    expires_at: datetime | None = None
    permanent: bool = True

    @field_validator("long_url")
    @classmethod
    def reject_internal(cls, v: HttpUrl) -> HttpUrl:
        host = (v.host or "").lower()
        if host in {"localhost", "127.0.0.1", "0.0.0.0"} or host.endswith(".internal"):
            raise ValueError("internal hosts not allowed")
        return v

class LinkOut(BaseModel):
    short_code: str
    short_url: str
    long_url: HttpUrl
    expires_at: datetime | None
    # NOTE: no `id` field — never expose the internal numeric id (linklite.md don't #9)

    model_config = {"from_attributes": True}
```

```python
# app/api/links.py
@router.post("", response_model=LinkOut, status_code=201)
async def create_link(
    payload: LinkCreate,
    idem_key: IdemKey,
    db: DB,
    cache: Cache,
) -> LinkOut:
    cached = await get_idempotent_response(cache, idem_key)
    if cached:
        return cached  # same response, same status — true idempotency

    link = await create_link_with_collision_retry(db, payload)
    await warm_cache(cache, link)
    response = LinkOut.model_validate(link).model_copy(
        update={"short_url": f"{settings.BASE_URL}/{link.short_code}"}
    )
    await save_idempotent_response(cache, idem_key, response, ttl=600)
    return response
```

The idempotency store lives in Redis with a 10-minute TTL (see
[redis.md](redis.md) → `idem:{hash}`). Long enough to catch retries, short
enough not to confuse intentional re-creates.

---

## Request validation — Pydantic v2 patterns

- **Use `HttpUrl`, not `str`.** Free scheme + structure validation.
- **Cap lengths everywhere.** `Field(max_length=2048)` for `long_url`,
  `max_length=128` for idempotency keys, etc. Defense against payload bombs.
- **Validators run in declaration order.** Put cheap rejections (length,
  scheme) before expensive ones (blocklist lookups).
- **`model_config = {"extra": "forbid"}`** on inputs catches typos client-side
  before they become silent dropped fields.
- **Never reuse input models as output models.** They drift; one will leak
  fields you don't want to expose.

```python
class LinkCreate(BaseModel):
    model_config = {"extra": "forbid"}
    long_url: HttpUrl = Field(max_length=2048)
    ...
```

---

## Error handling

One JSON error shape across the API. Map domain exceptions to HTTP at the edge.

```python
# app/api/errors.py
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from app.services.exceptions import ShortCodeCollision, LinkExpired, BlocklistedURL

def install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(ShortCodeCollision)
    async def _collision(req: Request, exc: ShortCodeCollision):
        return JSONResponse({"error": "collision", "message": str(exc)}, status_code=409)

    @app.exception_handler(LinkExpired)
    async def _expired(req: Request, exc: LinkExpired):
        return JSONResponse({"error": "expired"}, status_code=410)

    @app.exception_handler(BlocklistedURL)
    async def _blocked(req: Request, exc: BlocklistedURL):
        return JSONResponse({"error": "blocked", "reason": exc.reason}, status_code=422)
```

Domain code raises domain exceptions. The web layer translates. Routes stay
clean and don't import `HTTPException` for every business rule.

---

## Middleware — request id + structured logging

One request id, propagated to logs *and* into worker messages so a webhook
failure 30 minutes later traces back to the original click.

```python
# app/middleware/request_id.py
import uuid, time, logging
from starlette.middleware.base import BaseHTTPMiddleware

log = logging.getLogger("linklite.access")

class RequestIdMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request, call_next):
        rid = request.headers.get("X-Request-Id") or uuid.uuid4().hex
        request.state.request_id = rid
        start = time.perf_counter()
        response = await call_next(request)
        elapsed_ms = (time.perf_counter() - start) * 1000
        response.headers["X-Request-Id"] = rid
        log.info(
            "request",
            extra={
                "request_id": rid,
                "method": request.method,
                "path": request.url.path,  # path, not full URL — see rule #7
                "status": response.status_code,
                "elapsed_ms": round(elapsed_ms, 2),
            },
        )
        return response
```

Register **before** routers: `app.add_middleware(RequestIdMiddleware)`.
Middleware order is bottom-up at request time — the last `add_middleware`
call runs first.

---

## curl — endpoints you'll hit during dev

```bash
# Create a link (idempotent — same key returns same body)
curl -s -X POST http://localhost:8000/links \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: cli-test-001' \
  -d '{"long_url": "https://example.com/some/very/long/path", "permanent": true}' | jq

# Follow the redirect (note: -L follows, -I shows headers only)
curl -sI http://localhost:8000/abc123
curl -sL http://localhost:8000/abc123 -o /dev/null -w "%{http_code} %{redirect_url}\n"

# Stats
curl -s http://localhost:8000/links/42/stats | jq

# Hit OpenAPI / health
curl -s http://localhost:8000/openapi.json | jq '.paths | keys'
curl -s http://localhost:8000/docs >/dev/null && echo "Swagger up"

# Hot-path latency sanity check (need `hey` or `wrk`)
hey -n 5000 -c 50 http://localhost:8000/abc123
```

`/{short_code}` is `include_in_schema=False` — it won't show in `/docs` and
shouldn't. Public catch-all routes don't belong in the OpenAPI spec.

---

## Testing — httpx.AsyncClient

```python
# tests/conftest.py
import pytest
from httpx import ASGITransport, AsyncClient
from app.main import create_app

@pytest.fixture
async def client():
    app = create_app()
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        async with app.router.lifespan_context(app):
            yield c

# tests/test_redirect.py
async def test_cache_hit_returns_301(client, redis_client, seeded_link):
    await redis_client.set(f"link:{seeded_link.short_code}", str(seeded_link.long_url), ex=3600)
    r = await client.get(f"/{seeded_link.short_code}", follow_redirects=False)
    assert r.status_code == 301
    assert r.headers["location"] == str(seeded_link.long_url)

async def test_unknown_code_404s_without_db(client):
    r = await client.get("/zzzznotreal", follow_redirects=False)
    assert r.status_code == 404
```

Two things this catches that mocks would miss:
- `lifespan_context` runs real startup/shutdown — broken pool wiring fails here.
- `follow_redirects=False` — default `True` will chase to `example.com` and
  give you a confusing assertion error.

---

## Gotchas

- **`def` vs `async def` route handlers.** A `def` route runs in the
  threadpool; an `async def` route that calls a blocking lib (`requests`,
  `time.sleep`, sync SQLAlchemy) blocks the event loop and tanks p99 for
  every concurrent request. **Default to `async def`** and use async libs.
- **Catch-all route ordering.** `@router.get("/{short_code}")` matches
  `/links` too. Mount the redirect router *last* — alphabetical ordering of
  paths doesn't save you.
- **`BackgroundTasks` runs in-process.** A 2-second background task ties up
  the worker for 2 seconds before it can serve the next request. Use it only
  for ~milliseconds-of-work fire-and-forget. Anything else → RabbitMQ.
- **`Depends` results are cached per request.** Useful, but it means a
  dependency that opens a DB session yields the *same* session everywhere in
  one request — don't `await session.close()` mid-request.
- **`response_model` strips fields.** If you log `link.id` from the *return*
  value of a route, it's already gone. Log before `return`, not after.
- **`HTTPException` skips your exception handlers.** It has its own handler.
  If you want a uniform JSON error shape, register a handler for
  `HTTPException` too, or use your own exception classes.
- **Pydantic v2 `model_validate` ≠ v1 `from_orm`.** Needs
  `model_config = {"from_attributes": True}`. Easy to miss when porting.
- **`HttpUrl` round-trips as `Url`, not `str`.** Calling `str(url)` in your
  response model is sometimes required — Pydantic doesn't always coerce on
  serialization, depending on context.
- **`--reload` in prod.** Don't. It watches the filesystem and respawns
  workers on every write — a noisy log directory will flap you continuously.
- **CORS middleware is order-sensitive.** Add it *before* routers but after
  the request-id middleware, or preflight responses miss your request id.
- **OpenAPI docs leak in prod.** `/docs` and `/openapi.json` are public by
  default. Gate them behind auth or set `docs_url=None, redoc_url=None,
  openapi_url=None` in prod.

---

## When to pull this doc into context

- Adding or modifying a route in `app/api/`
- Touching the redirect hot path or anything p99-sensitive
- Changing request/response schemas (Pydantic models)
- Wiring a new dependency, middleware, or exception handler
- Performance investigations: "redirects are slow", "requests are queuing"
- Test failures around lifespan, fixtures, or async client behavior

Skip this doc for: worker / queue logic ([linklite.md](../CLAUDE.md) §
RabbitMQ), cache mechanics ([redis.md](redis.md)), schema migrations
(Alembic), or anything in the admin dashboard frontend.
