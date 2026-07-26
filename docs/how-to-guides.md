# How to use DjangoAsyncQuire in an application

[README](../README.md) · [Getting started](getting-started.md) ·
[API reference](api-reference.md) ·
[Lifecycle and transactions](lifecycle-and-transactions.md)

These guides assume Django already uses
`ENGINE = "django_mongodb_backend"`. DjangoAsyncQuire does not replace that
engine and does not belong in `INSTALLED_APPS`.

## How to choose an adoption path

For the full native async lifecycle, inherit from `AsyncMongoModel`:

```python
from django.db import models

from django_asyncquire.models import AsyncMongoModel


class Event(AsyncMongoModel):
    kind = models.CharField(max_length=80)
```

This is the recommended path for new models. It provides native QuerySet
operations plus instance `asave()` and `adelete()`.

To keep an existing model base, attach only the manager:

```python
from django.db import models

from django_asyncquire.managers import AsyncMongoManager


class Event(models.Model):
    kind = models.CharField(max_length=80)

    objects = AsyncMongoManager()
```

Manager-only adoption supports native model reads, model iteration,
`aupdate()`, bulk operations, and QuerySet deletion. The following operations
need `AsyncMongoModel`:

- `acreate()`;
- the create path of `aget_or_create()`;
- both paths of `aupdate_or_create()`;
- instance `asave()`; and
- instance `adelete()`.

Use `await Event.objects.all().adelete()` for QuerySet deletion. Django marks
this method as QuerySet-only, so `Event.objects.adelete()` is not available
directly on the manager.

## How to customize the manager and QuerySet

Use Django's normal `from_queryset()` pattern:

```python
from django.db import models

from django_asyncquire.managers import AsyncMongoManager
from django_asyncquire.models import AsyncMongoModel
from django_asyncquire.queryset import AsyncMongoQuerySet


class EventQuerySet(AsyncMongoQuerySet):
    def deploys(self):
        return self.filter(kind="deploy")


class EventManager(AsyncMongoManager.from_queryset(EventQuerySet)):
    def reviewed(self):
        return self.get_queryset().filter(reviewed=True)


class Event(AsyncMongoModel):
    kind = models.CharField(max_length=80)
    reviewed = models.BooleanField(default=False)

    objects = EventManager()
```

The custom QuerySet keeps native async terminals:

```python
event = await Event.objects.deploys().aget(kind="deploy")
```

Import each public class from its matching module. The package root deliberately
does not re-export models, managers, QuerySets, or middleware.

## How to iterate without retaining every result

`async for` over a model QuerySet fills Django's result cache:

```python
async for event in Event.objects.order_by("kind"):
    print(event.kind)
```

Repeated iteration over the same QuerySet reuses those model instances. For a
large result set, stream instead:

```python
async for event in Event.objects.aiterator(chunk_size=500):
    print(event.kind)
```

If you intentionally stop before exhaustion, close the async generator
deterministically:

```python
from contextlib import aclosing

async with aclosing(Event.objects.aiterator()) as events:
    async for event in events:
        print(event.kind)
        break
```

Native iteration applies to model-producing QuerySets without
`prefetch_related()`. Iteration over `values()` or `values_list()`, prefetch
iteration, and inherited terminals such as `acount()` retain Django/backend
behavior and may use Django's thread bridge.

## How to perform bulk writes

Create models in batches:

```python
events = [
    Event(kind="queued"),
    Event(kind="running"),
]

await Event.objects.abulk_create(events, batch_size=500)
```

The inserted instances receive their primary keys and database state. As with
Django's synchronous bulk API, `abulk_create()` does not call `save()` or
`asave()`, and it does not send save signals.

Update selected fields in batches:

```python
for event in events:
    event.kind = "done"

matched = await Event.objects.abulk_update(
    events,
    ["kind"],
    batch_size=500,
)
```

`matched` is the number of matched documents, not necessarily the number whose
stored values changed. `abulk_update()` does not call model save methods or send
save signals.

The current official backend rejects `ignore_conflicts=True` and
`update_conflicts=True` for bulk creation. DjangoAsyncQuire preserves that
backend validation.

## How to handle lookup-and-create races

Use a database uniqueness constraint for the lookup fields:

```python
class Event(AsyncMongoModel):
    key = models.CharField(max_length=80, unique=True)
    kind = models.CharField(max_length=80)
```

Then call:

```python
event, created = await Event.objects.aget_or_create(
    key="deploy-42",
    defaults={"kind": "queued"},
)
```

On a duplicate-key race, `aget_or_create()` retries the lookup. Without a
uniqueness constraint, concurrent callers can still create duplicate
documents.

`aupdate_or_create()` supports different defaults for its two branches:

```python
event, created = await Event.objects.aupdate_or_create(
    key="deploy-42",
    defaults={"kind": "running"},
    create_defaults={"kind": "queued"},
)
```

The existing-document branch is not locked. Concurrent updates are
last-write-wins. This helper is not an atomic MongoDB upsert; its create branch
needs the same uniqueness constraint as `aget_or_create()`.

## How to use another database alias

Use Django's normal `.using()` API:

```python
async def finish_event(event_id):
    event = await Event.objects.using("analytics").aget(pk=event_id)

    matched = await (
        Event.objects.using("analytics")
        .filter(pk=event.pk)
        .aupdate(kind="done")
    )

    deleted = await (
        Event.objects.using("analytics")
        .filter(pk=event.pk)
        .adelete()
    )
    return matched, deleted
```

Read and write routers are also respected. Every selected alias must use
`django_mongodb_backend`; a non-MongoDB alias raises `NotSupportedError`.

## How to override model lifecycle behavior

Native paths do not invoke arbitrary synchronous `save()` or `delete()`
overrides. Define the matching async override:

```python
import logging

from django.db import models

from django_asyncquire.models import AsyncMongoModel


logger = logging.getLogger(__name__)


class Event(AsyncMongoModel):
    kind = models.CharField(max_length=80)

    async def asave(self, *args, **kwargs):
        self.kind = self.kind.strip()
        await super().asave(*args, **kwargs)

    async def adelete(self, *args, **kwargs):
        logger.info("Deleting Event %s", self.pk)
        return await super().adelete(*args, **kwargs)
```

Keep a synchronous override as well if synchronous callers need the same custom
behavior.

## How to enable ASGI client pooling

Default operation-owned clients are safe for development servers, WSGI
adaptation, tests, scripts, and bare ASGI. For a long-running ASGI deployment,
wrap Django's application to reuse one client per worker event loop and database
alias:

```python
from django.core.asgi import get_asgi_application

from django_asyncquire.asgi import AsyncQuireLifespanMiddleware


application = AsyncQuireLifespanMiddleware(get_asgi_application())
```

Configure the ASGI server to send lifespan startup and shutdown messages. The
middleware owns those messages and does not forward them downstream. If another
component also needs to own ASGI lifespan, compose the lifecycle deliberately
rather than wrapping both independently.

See [Lifecycle and transactions](lifecycle-and-transactions.md) before enabling
pooling.

## Troubleshooting

### `ImportError` from the package root

Use canonical module imports:

```python
from django_asyncquire.models import AsyncMongoModel
from django_asyncquire.managers import AsyncMongoManager
from django_asyncquire.queryset import AsyncMongoQuerySet
from django_asyncquire.asgi import AsyncQuireLifespanMiddleware
```

### `TypeError: Native acreate() requires the model to inherit AsyncMongoModel`

The model uses manager-only adoption. Inherit from `AsyncMongoModel`, or use a
manager-only operation such as `aupdate()` or `abulk_create()`.

### `NotSupportedError` mentions an active transaction

A synchronous `django-mongodb-backend` session is active for that alias. Run the
native operation outside `transaction.atomic()`, or keep the transactional unit
synchronous and use the official backend's transaction behavior.

### A client is reported as attached to a different event loop

Do not create or cache your own module-level `AsyncMongoClient` for this
package. Without lifespan middleware, DjangoAsyncQuire closes each owned client
after its native database phase. With lifespan middleware, it isolates pools by
event loop and alias.

### An inherited async ORM method still uses a thread

Only the methods listed in the [API reference](api-reference.md) are promised as
driver-native. Other Django async methods retain upstream behavior.
