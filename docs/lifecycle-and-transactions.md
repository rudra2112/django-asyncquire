# Client lifecycle and transaction behavior

[README](../README.md) · [Getting started](getting-started.md) ·
[How-to guides](how-to-guides.md) · [API reference](api-reference.md)

DjangoAsyncQuire uses PyMongo's `AsyncMongoClient` only at documented native
execution boundaries. Its default lifecycle favors correctness across all
Django execution modes. Long-running ASGI applications can opt into pooling.

## Why lifecycle ownership matters

An `AsyncMongoClient` belongs to one event loop and must not be shared across
threads or loops. Django can execute async work in several environments:

- a long-running ASGI worker loop;
- a one-off loop used to adapt an async view under WSGI;
- `asyncio.run()` in a script or management command;
- a test runner loop; and
- a development-server process that is replaced during autoreload.

A module-level async client can outlive the loop that created it. Reusing that
client after a reload or loop change produces cross-loop failures.

## Default: operation-owned clients

Without lifespan middleware, each native database phase owns its client:

```text
native operation
      |
      v
select Django database alias
      |
      v
create AsyncMongoClient
      |
      v
compile with the official backend
      |
      v
await PyMongo I/O
      |
      v
close cursor and client
```

The client is closed on success, failure, cancellation, and explicit iterator
closure. This works without startup configuration in stock `runserver`, bare
Django ASGI, WSGI adaptation, tests, and scripts.

The ownership unit is a native database phase, not an HTTP request. A helper
that performs a read followed by a create can use sequential clients, while one
bulk operation or one collected delete reuses its client across its internal
batches.

This policy trades connection reuse for universal lifecycle safety. PyMongo
still manages its own connections inside each client while that client is
alive.

## Optional: ASGI lifespan pooling

A long-running ASGI worker can reuse clients by wrapping Django's application:

```python
from django.core.asgi import get_asgi_application

from django_asyncquire.asgi import AsyncQuireLifespanMiddleware


application = AsyncQuireLifespanMiddleware(get_asgi_application())
```

After ASGI startup, the middleware creates clients lazily:

```text
worker process
  |
  +-- event loop A
  |     +-- default alias  -> pooled AsyncMongoClient
  |     `-- analytics alias -> pooled AsyncMongoClient
  |
  `-- event loop B
        `-- default alias  -> different pooled AsyncMongoClient
```

Every pool is isolated by event loop and database alias. Shutdown, lifespan
failure, or cancellation closes all clients for that loop.

The middleware consumes lifespan messages instead of forwarding them. Use it
when it can own Django's lifespan. If another ASGI component also requires
lifespan events, provide one deliberate lifecycle owner that coordinates both.

If the server does not run lifespan startup, the pool is never enabled and
normal operation-owned clients remain in effect.

## Iterators and deterministic cleanup

Exhausting `aiterator()` closes its cursor and client. When a caller stops
early, use `contextlib.aclosing()`:

```python
from contextlib import aclosing

async with aclosing(Event.objects.aiterator()) as events:
    async for event in events:
        consume(event)
        break
```

This does not matter for cached `async for queryset` after the QuerySet has
fully loaded, but it does matter for an intentionally shortened stream.

## Transactions

The official backend's transaction session belongs to its synchronous PyMongo
client. That session cannot be passed safely to a separate
`AsyncMongoClient`.

When the selected alias has an active synchronous backend session, every native
operation that reaches client acquisition raises `django.db.NotSupportedError`
before creating or reusing an async client:

```python
from django.db import transaction


with transaction.atomic():
    # Do not call Event.objects.aget(), aupdate(), asave(), and other
    # DjangoAsyncQuire-native operations from this transaction.
    ...
```

Ordinary autocommit use is unaffected. If a unit of work requires the official
backend's transaction behavior, keep that unit synchronous. Django also
documents that its async ORM does not provide transaction support.

Validation and no-op paths that return before client acquisition, such as an
empty bulk operation or `asave(update_fields=[])`, do not inspect transaction
state because they perform no database I/O.

## Multi-step consistency

Native multi-step and batched operations are not atomic. Examples include:

- a failed later batch after earlier bulk inserts;
- parent and child persistence for model inheritance;
- a read followed by create in `aget_or_create()`;
- lookup, create, and save phases in `aupdate_or_create()`;
- collection, field updates, cascades, and deletes; and
- signal failure after the server confirmed a write.

Confirmed earlier writes may remain committed when a later phase fails or is
cancelled. The package updates local model and QuerySet state only after the
corresponding server result is confirmed, but it cannot roll back an already
committed MongoDB write.

For recovery:

1. re-read the affected documents;
2. decide from server state whether retry is safe; and
3. make retryable operations idempotent where partial completion is possible.

Use a unique constraint with `aget_or_create()`. Its duplicate-key retry closes
the common uniqueness race, but no helper can enforce uniqueness that the
database does not define.

`aupdate_or_create()` does not lock an existing document. Concurrent updates
are last-write-wins. It is not an atomic MongoDB upsert, and its create path
needs the same database uniqueness constraint as `aget_or_create()`.

## Failure and cancellation behavior

DjangoAsyncQuire closes owned cursors and clients before propagating
`CancelledError`. Cleanup failures do not replace an operation error. When
cleanup itself is the only failure, the package raises a redacted Django
`DatabaseError`.

Driver errors are translated without connection strings or server details:

- duplicate-key failures become `IntegrityError`;
- other operation failures become `DatabaseError`; and
- cancellation remains `CancelledError`.

## Choosing a lifecycle

Use the default lifecycle unless connection setup is a measured bottleneck in a
long-running ASGI deployment. Enable lifespan pooling only when:

- the server supports ASGI lifespan;
- one event loop stays alive for many requests;
- the middleware can own lifespan messages; and
- deployment shutdown reaches the application cleanly.

Do not enable pooling for `runserver` just to make the package work. The default
path is specifically designed and tested for development-server autoreload.

For the underlying driver rule, see MongoDB's
[PyMongo Async migration guide](https://www.mongodb.com/docs/languages/python/pymongo-driver/current/reference/migration/).
For Django's execution model, see
[Django's asynchronous support](https://docs.djangoproject.com/en/6.0/topics/async/).
