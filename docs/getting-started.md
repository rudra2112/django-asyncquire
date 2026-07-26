# Get started with DjangoAsyncQuire

[README](../README.md) · [How-to guides](how-to-guides.md) ·
[API reference](api-reference.md) ·
[Lifecycle and transactions](lifecycle-and-transactions.md)

This tutorial adds a MongoDB-backed `Event` model to a Django project and uses
PyMongo's native async driver through Django's ORM. By the end, synchronous
Django features still work normally, while the documented async operations run
database I/O without Django's database thread bridge.

## What you need

- Python 3.10–3.14 with Django 5.2, or Python 3.12–3.14 with Django 6.0;
- Git, until the package is published to PyPI;
- a Django project using MongoDB's official
  [`django-mongodb-backend`](https://www.mongodb.com/docs/languages/python/django-mongodb/current/get-started/);
- a MongoDB connection string in the `MONGODB_URI` environment variable; and
- matching Django and backend release lines: 5.2 with 5.2.x, or 6.0 with 6.0.x.

If you do not have a Django MongoDB project yet, follow MongoDB's
[official getting-started guide](https://www.mongodb.com/docs/languages/python/django-mongodb/current/get-started/)
first.

## Step 1: Install the package

DjangoAsyncQuire is not yet published to PyPI. Install the current source from
GitHub:

```bash
python -m pip install \
  "django-asyncquire @ git+https://github.com/rudra2112/django-asyncquire.git"
```

The package installs compatible versions of Django,
`django-mongodb-backend`, and PyMongo. If your project pins these dependencies,
keep Django and the backend on the same release line.

This command follows the repository's default branch. For a reproducible
deployment, pin the VCS URL to a reviewed commit or tag, for example by ending
it with `.git@<commit-or-tag>`.

## Step 2: Configure Django and define a model

This tutorial uses an application named `events`. Create it if needed:

```bash
python manage.py startapp events
```

Add `"events"` to `INSTALLED_APPS`. Do not add `django_asyncquire`; it is a
model and QuerySet extension, not a Django application.

Keep the official MongoDB engine in `settings.py`:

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

In `events/models.py`, inherit from `AsyncMongoModel`:

```python
from django.db import models

from django_asyncquire.models import AsyncMongoModel


class Event(AsyncMongoModel):
    kind = models.CharField(max_length=80)
```

`AsyncMongoModel` is abstract. It adds the native async instance lifecycle and
installs `AsyncMongoManager` as `objects`; it does not create an extra database
table or collection.

Create and apply migrations as you would for any model:

```bash
python manage.py makemigrations events
python manage.py migrate
```

## Step 3: Run the first native async operations

Open the Django shell:

```bash
python manage.py shell
```

Then run:

```python
import asyncio

from events.models import Event


async def main():
    event = await Event.objects.acreate(kind="queued")
    found = await Event.objects.aget(pk=event.pk)
    print(found.kind)

    found.kind = "running"
    await found.asave(update_fields={"kind"})

    matched = await Event.objects.filter(kind="running").aupdate(kind="done")
    print(matched)

    deleted, per_model = await Event.objects.filter(kind="done").adelete()
    print(deleted, per_model)


asyncio.run(main())
```

The output includes:

```text
queued
1
1 {'events.Event': 1}
```

The label in the deletion result uses your application's actual label, so it
may differ from `events.Event`.

## Step 4: Query from an async Django view

Native operations work in a normal async view without startup hooks:

```python
from django.http import JsonResponse

from .models import Event


async def queued_events(request):
    kinds = [
        event.kind
        async for event in Event.objects.filter(kind="queued").order_by("kind")
    ]
    return JsonResponse({"events": kinds})
```

Stock `python manage.py runserver` is supported, including autoreload. The
optional ASGI lifespan middleware is a pooling optimization, not a requirement.

## What you built

Your model now has native async model reads, streaming and cached iteration,
inserts, updates, bulk writes, create helpers, instance persistence, and
Django-style deletion. Continue with the [how-to guides](how-to-guides.md), or
use the [API reference](api-reference.md) to check exact method behavior.
