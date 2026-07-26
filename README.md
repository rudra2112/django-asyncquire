# DjangoAsyncQuire

Driver-native async MongoDB reads and writes through Django's ORM.

> **Status:** pre-alpha. The package is under compatibility testing and has not
> been published to PyPI.

DjangoAsyncQuire extends MongoDB's official
[`django-mongodb-backend`](https://github.com/mongodb/django-mongodb-backend).
It keeps the official database engine, query compiler, field preparation, and
synchronous ORM behavior, replacing only native async execution boundaries. It
is not a backend fork, replacement engine, standalone ODM, or global patch.

## Documentation

- [Getting started](docs/getting-started.md) — install the package and run the
  first native async query.
- [How-to guides](docs/how-to-guides.md) — adopt existing models, customize
  managers, stream results, use multiple databases, and enable ASGI pooling.
- [API reference](docs/api-reference.md) — public imports, method signatures,
  return values, compatibility, and limitations.
- [Lifecycle and transactions](docs/lifecycle-and-transactions.md) — understand
  client ownership, development-server reloads, pooling, and consistency.

## Install

Until the first PyPI release, install directly from GitHub:

```bash
python -m pip install \
  "django-asyncquire @ git+https://github.com/rudra2112/django-asyncquire.git"
```

This requires Git and follows the repository's default branch. For a
reproducible deployment, pin the VCS URL to a reviewed commit or tag.

To install from a local source checkout instead:

```bash
python -m pip install .
```

## Configure Django

Configure the official backend normally:

```python
import os

DATABASES = {
    "default": {
        "ENGINE": "django_mongodb_backend",
        "NAME": "example",
        "HOST": os.environ["MONGODB_URI"],
    }
}
DEFAULT_AUTO_FIELD = "django_mongodb_backend.fields.ObjectIdAutoField"
```

Then inherit from the abstract model:

```python
from django.db import models

from django_asyncquire.models import AsyncMongoModel


class Event(AsyncMongoModel):
    kind = models.CharField(max_length=80)
```

`AsyncMongoModel` supplies `AsyncMongoManager` as `objects`. No replacement
`ENGINE`, extra `INSTALLED_APPS` entry, startup hook, or ASGI lifespan support
is required.

Existing models can instead adopt only the manager:

```python
from django.db import models

from django_asyncquire.managers import AsyncMongoManager


class Event(models.Model):
    kind = models.CharField(max_length=80)

    objects = AsyncMongoManager()
```

This keeps the existing model base while enabling native reads and set-based
writes. Native instance `asave()`/`adelete()` and create helpers that use that
lifecycle require `AsyncMongoModel`.

## Native async operations

The following model-producing and write operations use PyMongo's
`AsyncMongoClient` directly:

- reads: `aget()`, `aiterator()`, and `async for`;
- inserts and updates: `acreate()`, `aupdate()`, `abulk_create()`,
  `abulk_update()`, `aget_or_create()`, and `aupdate_or_create()`;
- model persistence: `asave()`;
- deletion: QuerySet and model `adelete()`, including Django collection,
  cascades, protection, restrictions, field updates, and async signals.

```python
event = await Event.objects.acreate(kind="queued")
event.kind = "running"
await event.asave(update_fields={"kind"})

await Event.objects.filter(kind="running").aupdate(kind="done")

async for event in Event.objects.order_by("kind"):
    process(event)

await event.adelete()
```

`aget_or_create()` retains Django's uniqueness race behavior. Use a unique
constraint when concurrent callers must not create duplicates.
`aupdate_or_create()` is not an atomic MongoDB upsert and doesn't lock an
existing document; its create path needs the same uniqueness constraint, and
concurrent updates are last-write-wins.

If a model overrides synchronous `save()` or `delete()`, also override the
corresponding async `asave()` or `adelete()` method for equivalent custom
behavior, and await `super()` for persistence. The package does not execute
arbitrary synchronous lifecycle overrides on a native async path.

Inherited methods such as `acount()` and values-query async iteration retain
Django/backend behavior and may still use Django's thread bridge. The official
backend currently documents `prefetch_related()` as unsupported.

## Custom managers and QuerySets

Normal Django extension patterns remain available:

```python
from django.db import models

from django_asyncquire.managers import AsyncMongoManager
from django_asyncquire.models import AsyncMongoModel
from django_asyncquire.queryset import AsyncMongoQuerySet


class EventQuerySet(AsyncMongoQuerySet):
    def deploys(self):
        return self.filter(kind="deploy")


class EventManager(AsyncMongoManager.from_queryset(EventQuerySet)):
    pass


class Event(AsyncMongoModel):
    kind = models.CharField(max_length=80)

    objects = EventManager()
```

## Client lifecycle

By default, every direct native database phase owns and closes its async client.
Compound helpers may run several phases and therefore use several sequential
clients. This avoids reusing a loop-bound client after Django's development
server reloads, so stock `manage.py runserver`, tests, WSGI-to-async bridges,
and ASGI all work without extra configuration.

ASGI deployments may optionally pool one client per event loop and database
alias:

```python
from django.core.asgi import get_asgi_application

from django_asyncquire.asgi import AsyncQuireLifespanMiddleware

application = AsyncQuireLifespanMiddleware(get_asgi_application())
```

The middleware is a performance optimization, not a startup requirement.

When intentionally stopping `aiterator()` early, use `aclosing()` for
deterministic cursor and client cleanup:

```python
from contextlib import aclosing

async with aclosing(Event.objects.aiterator()) as events:
    async for event in events:
        process(event)
        break
```

## Transactions

The official backend's transaction session is synchronous and cannot be passed
to an `AsyncMongoClient`. A native operation therefore raises
`NotSupportedError` when the selected database alias has an active synchronous
backend session instead of silently escaping that transaction. Ordinary
autocommit use is unaffected.

Native multi-step writes aren't atomic. Earlier batches, parent saves, cascade
steps, or document updates may remain committed if a later operation or signal
fails or is cancelled. Re-read affected documents before recovery or retry.

## Compatibility

Django and `django-mongodb-backend` must use matching release lines:

- Django 5.2 with `django-mongodb-backend` 5.2.x;
- Django 6.0 with `django-mongodb-backend` 6.0.x.

The package supports Python 3.10–3.14 and PyMongo `>=4.15.4,<5`. Django 4.x is
excluded because the official MongoDB backend has no stable Django 4.x release
line to extend.

## Development

```bash
uv sync --all-extras
uv run ruff check .
uv run pytest
uv run python -m build
uv run python -m twine check dist/*
```

Set `MONGODB_URI` to include the real-MongoDB integration tests:

```bash
MONGODB_URI=mongodb://127.0.0.1:27017 uv run pytest
```

## Independence

DjangoAsyncQuire is an independent open-source project. It is not affiliated
with or endorsed by MongoDB, Inc., the Django Software Foundation, or the
Django core team.

## License

Original project code is available under the [Apache License 2.0](LICENSE).
Adapted Django portions retain Django's
[BSD 3-Clause License](LICENSE-DJANGO).
