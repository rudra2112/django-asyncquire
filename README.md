# DjangoAsyncQuire

Native async MongoDB reads through Django's ORM.

> **Status:** pre-alpha. The v0.1 native-read core is implemented and under
> compatibility testing; this package has not been published to PyPI.

DjangoAsyncQuire extends MongoDB's official Django backend with one manager and
QuerySet. It is not a database engine, fork, standalone ODM, or replacement for
Django's configured backend.

## Configure Django

Set up the official backend first, including its MongoDB primary-key setting:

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

Then use one drop-in manager on each model that needs native async reads:

```python
from django.db import models

from django_asyncquire.managers import AsyncMongoManager


class Event(models.Model):
    kind = models.CharField(max_length=80)

    objects = AsyncMongoManager()
```

No second manager, replacement `ENGINE`, or `INSTALLED_APPS` entry is required.
Existing synchronous behavior and inherited manager and QuerySet methods remain
available through the official backend.

## Read asynchronously

Model-producing `aget()`, `aiterator()`, and `async for` use PyMongo's async
driver directly:

```python
event = await Event.objects.aget(pk=event_id)

async for event in Event.objects.filter(kind="deploy"):
    process(event)

async for event in Event.objects.order_by("kind").aiterator(chunk_size=500):
    process(event)
```

Other inherited async methods and result shapes, including `acount()`,
`values()`, and `prefetch_related()`, keep Django/backend behavior. They are
available for compatibility but are not advertised as driver-native.

## Client lifecycle

The default lifecycle creates and closes a client within each native operation,
so it works with `manage.py runserver`, tests, WSGI-to-async bridges, and ASGI
without lifespan support.

ASGI deployments can optionally pool one client per event loop and database
alias:

```python
from django.core.asgi import get_asgi_application

from django_asyncquire.asgi import AsyncQuireLifespanMiddleware

application = AsyncQuireLifespanMiddleware(get_asgi_application())
```

The middleware is a performance optimization, not a startup requirement. It
creates clients lazily and closes them when the server sends ASGI lifespan
shutdown.

When intentionally breaking out of `aiterator()` early, use the standard-library
`aclosing()` helper for deterministic cleanup:

```python
from contextlib import aclosing

async with aclosing(Event.objects.aiterator()) as events:
    async for event in events:
        process(event)
        break
```

## Compatibility

Django and `django-mongodb-backend` must use matching release lines:

- Django 5.2 with `django-mongodb-backend` 5.2.x;
- Django 6.0 with `django-mongodb-backend` 6.0.x.

The package requires Python 3.10 or newer and PyMongo 4.15.4 or newer within the
4.x line. CI covers CPython 3.10–3.14 across the compatible Django/backend
pairs. Django 4.x is excluded because the official MongoDB backend has no stable
Django 4.x release line to extend.

## Development

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[dev]"
python -m ruff check .
python -m pytest
python -m build
python -m twine check dist/*
```

## Independence

DjangoAsyncQuire is an independent open-source project. It is not affiliated
with or endorsed by MongoDB, Inc., the Django Software Foundation, or the
Django core team.

## License

Original project code is available under the [Apache License 2.0](LICENSE).
Adapted Django portions retain Django's
[BSD 3-Clause License](LICENSE-DJANGO).
