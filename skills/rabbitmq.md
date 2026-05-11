# RabbitMQ — LinkLite async work

Operational handbook for the broker. Queue topology, worker patterns, ack
discipline, and the failure modes that bite. Pair with
[linklite.md](../CLAUDE.md) for system context, [fastapi.md](fastapi.md) for
the publisher side, [redis.md](redis.md) for the cache the sweeper invalidates.

**Golden rule:** every queue is durable, every message is persistent, every
consumer manual-acks, every queue has a DLX. If you skip any of these, you
will lose messages — usually silently, usually weeks before you notice.

---

## Queue topology

Three queues, three workers, one shared DLX. One concern per queue — see
[linklite.md](../CLAUDE.md) → "Why separate worker processes per queue".

| Queue | Producer | Consumer | Why it exists |
| --- | --- | --- | --- |
| `clicks` | redirect handler (fire-and-forget) | `click_ingestor` | Batched insert into analytics |
| `webhooks` | link service (on click match) | `webhook_dispatcher` | Slow customer endpoints, must retry |
| `expiries` | cron / scheduler | `expiry_sweeper` | Soft-delete + Redis invalidation |

DLX setup (one per queue, not one shared one — see gotchas):

```
clicks      → dlx-clicks   → clicks.dlq
webhooks    → dlx-webhooks → webhooks.dlq
expiries    → dlx-expiries → expiries.dlq
```

A retry queue with a TTL sits next to `webhooks` to do delayed retry (below).

---

## Connection + channel setup

Library: `aio-pika` (async, plays well with FastAPI). One **connection** per
process, one **channel** per logical task (publisher channel ≠ consumer
channel). Channels are cheap; connections aren't.

```python
# app/core/broker.py
import aio_pika
from aio_pika import RobustConnection, RobustChannel, ExchangeType
from app.core.config import settings

async def connect_broker(url: str) -> RobustConnection:
    # robust = auto-reconnect with backoff; survives broker restart
    return await aio_pika.connect_robust(url, timeout=10)

async def publisher_channel(conn: RobustConnection) -> RobustChannel:
    ch = await conn.channel(publisher_confirms=True)  # see "publisher confirms" below
    return ch

async def consumer_channel(conn: RobustConnection, prefetch: int) -> RobustChannel:
    ch = await conn.channel()
    await ch.set_qos(prefetch_count=prefetch)  # MUST set this — see gotchas
    return ch

async def close_broker(conn: RobustConnection) -> None:
    await conn.close()
```

`prefetch_count` is the single most important consumer tuning knob. Defaults
are wrong — see gotchas.

---

## Declaring queues (idempotent, at startup)

Workers and publishers must declare with **identical** arguments or one side
gets `PRECONDITION_FAILED` and dies. Centralize the declaration.

```python
# app/core/topology.py
from aio_pika import ExchangeType
from aio_pika.abc import AbstractChannel, AbstractQueue

async def declare_clicks(ch: AbstractChannel) -> AbstractQueue:
    dlx = await ch.declare_exchange("dlx-clicks", ExchangeType.DIRECT, durable=True)
    dlq = await ch.declare_queue("clicks.dlq", durable=True)
    await dlq.bind(dlx, routing_key="dead")

    q = await ch.declare_queue(
        "clicks",
        durable=True,
        arguments={
            "x-dead-letter-exchange": "dlx-clicks",
            "x-dead-letter-routing-key": "dead",
            "x-max-length": 1_000_000,           # bounded — protects the broker
            "x-overflow": "reject-publish-dlx",  # overflow goes to DLX, not /dev/null
        },
    )
    return q
```

`x-max-length` + `x-overflow: reject-publish-dlx` is what keeps a runaway
producer from filling the broker disk. The dropped messages land in the DLQ
so you can see what happened.

The webhook queue adds a retry queue:

```python
async def declare_webhooks(ch):
    main_dlx = await ch.declare_exchange("dlx-webhooks", ExchangeType.DIRECT, durable=True)
    dlq = await ch.declare_queue("webhooks.dlq", durable=True)
    await dlq.bind(main_dlx, routing_key="dead")

    # Retry queue: messages sit here for `x-message-ttl` ms, then route back to webhooks
    retry = await ch.declare_queue(
        "webhooks.retry",
        durable=True,
        arguments={
            "x-message-ttl": 30_000,                  # 30s before retry
            "x-dead-letter-exchange": "",             # default exchange
            "x-dead-letter-routing-key": "webhooks",  # back to main queue
        },
    )

    main = await ch.declare_queue(
        "webhooks",
        durable=True,
        arguments={
            "x-dead-letter-exchange": "dlx-webhooks",
            "x-dead-letter-routing-key": "dead",
        },
    )
    return main, retry
```

This is the standard "TTL + DLX" delayed-retry trick. No `rabbitmq-delayed-message-exchange`
plugin needed.

---

## Publishing

Persistent + mandatory + publisher confirms. Anything less, you can drop
messages without knowing.

```python
# app/services/events.py
import json
import aio_pika
from aio_pika import DeliveryMode, Message

async def publish_click(channel, short_code: str, ip: str, request_id: str) -> None:
    body = json.dumps({
        "short_code": short_code,
        "ip": ip,
        "ts": time.time(),
        "request_id": request_id,
    }).encode()

    msg = Message(
        body=body,
        delivery_mode=DeliveryMode.PERSISTENT,  # durable on disk
        content_type="application/json",
        message_id=str(uuid.uuid4()),
        headers={"x-request-id": request_id},   # propagate trace id
    )

    # routing_key = queue name when using the default exchange
    await channel.default_exchange.publish(
        msg,
        routing_key="clicks",
        mandatory=True,  # raises if no queue would accept this — catches typos
    )
```

**On the redirect hot path: do not `await` this in the request handler.**
See [fastapi.md](fastapi.md) → redirect endpoint. The handler hands the
publish to `BackgroundTasks` and returns the 301 immediately.

**Publisher confirms** (`publisher_confirms=True` on the channel) is what
turns `publish(...)` into "actually durable" instead of "fire-and-pray." The
`await` resolves only after the broker has fsynced the message. Without it,
a broker crash 50ms after publish loses the message and your code thinks it
sent it.

---

## Consuming — the standard worker shape

Manual ack. Process. Ack on success, reject-no-requeue on poison. Let raises
bubble for transient failures.

```python
# workers/click_ingestor.py
import asyncio, json, logging
from aio_pika.abc import AbstractIncomingMessage

log = logging.getLogger("click_ingestor")
BATCH_SIZE, BATCH_MS = 500, 1000

async def run(conn, db_pool):
    ch = await consumer_channel(conn, prefetch=BATCH_SIZE * 2)
    queue = await declare_clicks(ch)

    buffer: list[AbstractIncomingMessage] = []
    flush_event = asyncio.Event()

    async def on_message(msg: AbstractIncomingMessage):
        buffer.append(msg)
        if len(buffer) >= BATCH_SIZE:
            flush_event.set()

    await queue.consume(on_message, no_ack=False)  # no_ack=False is the default — be explicit

    while True:
        try:
            await asyncio.wait_for(flush_event.wait(), timeout=BATCH_MS / 1000)
        except asyncio.TimeoutError:
            pass
        flush_event.clear()
        if not buffer:
            continue

        chunk, buffer[:] = buffer[:], []
        try:
            rows = [json.loads(m.body) for m in chunk]
            await insert_click_batch(db_pool, rows)
        except json.JSONDecodeError:
            # Poison — never going to parse. Reject without requeue → DLX.
            for m in chunk:
                await m.reject(requeue=False)
            log.exception("poison batch sent to DLQ")
            continue
        except Exception:
            # Transient (DB hiccup, network). nack with requeue.
            for m in chunk:
                await m.nack(requeue=True)
            log.exception("transient failure; requeued")
            continue

        for m in chunk:
            await m.ack()
```

The three-way decision is the whole game:

| Situation | Call | Effect |
| --- | --- | --- |
| Processed OK | `msg.ack()` | Broker drops it |
| Transient failure (DB down, network flake) | `msg.nack(requeue=True)` | Goes back on the queue |
| Poison (bad JSON, schema mismatch, business-impossible) | `msg.reject(requeue=False)` | Routes to DLX → DLQ |

**Never** `nack(requeue=True)` on a poison message — it loops forever and
saturates the consumer. **Never** `ack()` on failure — you lose the work
and you'll never know.

---

## Webhook dispatcher — retry-with-backoff via TTL+DLX

```python
# workers/webhook_dispatcher.py
MAX_ATTEMPTS = 6

async def on_webhook(msg: AbstractIncomingMessage, retry_ch):
    attempts = int(msg.headers.get("x-attempts", 0)) if msg.headers else 0

    try:
        payload = json.loads(msg.body)
        async with httpx.AsyncClient(timeout=5) as client:
            r = await client.post(payload["url"], json=payload["body"])
            r.raise_for_status()
        await msg.ack()
        return
    except (httpx.HTTPError, httpx.TimeoutException) as e:
        if attempts + 1 >= MAX_ATTEMPTS:
            await msg.reject(requeue=False)  # give up → DLQ
            log.error("webhook gave up after %s attempts: %s", attempts + 1, e)
            return

        # Republish to the retry queue with incremented attempt count.
        # The retry queue's TTL holds it before routing back to the main queue.
        new_headers = dict(msg.headers or {})
        new_headers["x-attempts"] = attempts + 1
        await retry_ch.default_exchange.publish(
            Message(
                body=msg.body,
                delivery_mode=DeliveryMode.PERSISTENT,
                headers=new_headers,
                message_id=msg.message_id,
            ),
            routing_key="webhooks.retry",
        )
        await msg.ack()  # ack the *original* — the retry is its replacement
```

Subtle point: you `ack()` the original after publishing the retry. The
*retry* is now the durable copy. If you nack-requeue instead, you lose the
attempt counter and loop forever.

For exponential backoff, use multiple retry queues with different TTLs
(`webhooks.retry.30s`, `webhooks.retry.5m`, `webhooks.retry.1h`) and route
based on attempt count.

---

## Idempotent consumers

Workers see every message **at least once.** Re-delivery happens on
worker crash, ack loss, broker failover. Design for it.

- Click ingestion uses `INSERT ... ON CONFLICT (message_id) DO NOTHING`.
- Webhook dispatcher tracks delivered `(webhook_id, message_id)` in Redis
  with TTL = 1h. Skip if seen.
- Expiry sweeper is naturally idempotent — soft-deleting an already-deleted
  link is a no-op.

`message_id` is the dedup key. Set it on the publish side (see the publisher
snippet above); don't trust the body to contain one.

---

## rabbitmqctl + Management UI

```bash
# Queue health (depth, consumers, message rates)
rabbitmqctl list_queues name messages messages_ready messages_unacknowledged consumers state

# DLQ check — anything sitting here is "we lost it" until you investigate
rabbitmqctl list_queues name messages | awk '$1 ~ /\.dlq$/'

# Per-consumer detail
rabbitmqctl list_consumers queue_name channel_pid consumer_tag ack_required prefetch_count

# Connection / channel leak detection
rabbitmqctl list_connections name peer_host state channels
rabbitmqctl list_channels number consumer_count messages_unacknowledged

# Inspect bindings — sanity check that dlx routing actually works
rabbitmqctl list_bindings source_name destination_name routing_key arguments

# Purge a queue (DEV ONLY — irreversible)
rabbitmqctl purge_queue clicks.dlq

# Re-process a DLQ by shovelling back to main (via Management plugin UI is safer)
# CLI version: rabbitmq-shovel-management plugin + a temp shovel — see docs.

# Force-close a stuck connection
rabbitmqctl close_connection "<connection_name_from_list_connections>" "operator close"
```

Management UI at `http://localhost:15672` (default guest/guest in dev).
The "Queues → click on queue → Get messages" panel is for peeking, not
draining — it acks by default. Use "Ack mode: Reject requeue true" or you
will lose messages by clicking around.

---

## Local dev + testing

`docker-compose.yml` should expose 5672 (AMQP) and 15672 (Management UI).
Use the management UI to verify topology in dev — saves a lot of "wait, did
my DLX actually bind?" debugging.

```python
# tests/conftest.py
@pytest.fixture
async def broker():
    conn = await aio_pika.connect_robust(settings.RABBITMQ_URL)
    ch = await conn.channel()
    # Use a unique queue suffix per test to avoid cross-test bleed
    suffix = uuid.uuid4().hex[:8]
    yield conn, ch, suffix
    # Teardown: delete test queues
    for name in (f"clicks-{suffix}", f"webhooks-{suffix}"):
        try:
            q = await ch.get_queue(name)
            await q.delete()
        except aio_pika.exceptions.QueueEmpty:
            pass
    await conn.close()

async def test_poison_message_goes_to_dlq(broker):
    conn, ch, suffix = broker
    # ... declare queue with DLX, publish malformed JSON, run worker, assert DLQ depth == 1
```

**Don't mock the broker.** The whole point of testing this layer is to
verify topology, ack behavior, and DLX routing — exactly the things mocks
abstract away. Run against the real RabbitMQ container with isolated queue
names.

---

## Gotchas

- **`no_ack=True` (auto-ack).** Crashes between receive and process drop the
  message silently. Never use it. The default is `no_ack=False` — leave it.
- **No `prefetch_count` set.** Default is "all messages" — one greedy
  consumer grabs the entire queue, other consumers idle, memory spikes. Set
  it (10–500 typical). `set_qos(prefetch_count=N)` is non-optional.
- **One connection per channel.** Wastes file descriptors and TCP buffers.
  One connection per *process*; many channels per connection.
- **Sharing a channel across coroutines.** Channels are not thread-safe and
  not coroutine-safe for *publishes interleaved with confirms*. Use one
  channel per publisher coroutine, or a channel pool.
- **`mandatory=False` on publish.** A typo in `routing_key` silently drops
  the message. With `mandatory=True` you get a `MessageNotDeliveredError`.
- **Forgetting `delivery_mode=PERSISTENT`.** Transient messages live in
  memory only. Broker restart = gone. Persistent + durable queue = survives.
- **Durable queue with transient messages.** Half-durable. The queue
  survives restart but every message in it does not. Use both.
- **Sharing a DLX across queues.** Looks tidy until a poison click message
  shows up in `webhooks.dlq` and you spend an hour figuring out why. One
  DLX per queue, named after the queue.
- **Acking after every message in a batched consumer.** Defeats the batching
  — you're round-tripping per message. Ack the whole chunk after the batch
  insert succeeds (see click_ingestor pattern).
- **`requeue=True` on poison messages.** Infinite loop. The whole point of
  DLX is to catch these — `reject(requeue=False)`.
- **Long-running async tasks inside the message handler.** Holds the channel
  open and counts against `prefetch`. If processing takes > 30s, consider
  ack-early-then-process or a separate work queue with bounded concurrency.
- **Catching and swallowing exceptions in a consumer.** Looks fine, runs
  fine, ack silently succeeds, message gone. Let unexpected exceptions
  raise — aio-pika will nack-requeue or you can wrap with explicit DLQ
  routing. See [linklite.md](../CLAUDE.md) don't #5.
- **Heartbeat timeout in long-blocking workers.** A consumer that does
  CPU-heavy work without yielding will miss heartbeats and the broker
  closes the connection mid-flight. Either yield (await asyncio.sleep(0))
  or raise the heartbeat interval.
- **The management UI "Get messages" button acks by default.** It's a
  destructive read unless you change the dropdown. Read carefully.

---

## When to pull this doc into context

- Adding or modifying a queue, exchange, or DLX binding
- Writing or debugging a worker in `workers/`
- Investigating message loss, duplication, or DLQ growth
- Latency or throughput issues that involve the broker (consumer lag,
  prefetch tuning, batching)
- Adding a new publisher (esp. from FastAPI — see also [fastapi.md](fastapi.md))
- Incident response: "clicks aren't showing up", "webhooks duplicated",
  "broker disk full", "consumers stopped consuming"

Skip this doc for: cache mechanics ([redis.md](redis.md)), HTTP/API surface
([fastapi.md](fastapi.md)), schema or migration work, anything in the
marketing site or admin dashboard frontend.
