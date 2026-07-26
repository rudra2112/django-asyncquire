# DjangoAsyncQuire API reference

[README](../README.md) · [Getting started](getting-started.md) ·
[How-to guides](how-to-guides.md) ·
[Lifecycle and transactions](lifecycle-and-transactions.md)

DjangoAsyncQuire exposes four public classes through canonical Django-style
modules. `clients.py`, `compiler.py`, `deletion.py`, and `AsyncCollector` are
internal implementation details.

## Compatibility

| Django | `django-mongodb-backend` | Python | MongoDB versions exercised by CI |
|---|---|---|---|
| 5.2 | 5.2.x, minimum 5.2.3 | 3.10–3.14 | 6 and 8 |
| 6.0 | 6.0.x | 3.12–3.14 | 7 and 8 |

All supported combinations use PyMongo `>=4.15.4,<5`. CI tests representative
MongoDB 6, 7, and 8 combinations, not every Cartesian combination. Check the
official backend's
[version compatibility table](https://www.mongodb.com/docs/drivers/compatibility/?driver-language=python&python-driver-framework=django)
for the server versions supported by your selected backend release.

Django 4.x is not supported because the official MongoDB backend has no stable
Django 4.x release line for this package to extend.

## Public imports

```python
from django_asyncquire.asgi import AsyncQuireLifespanMiddleware
from django_asyncquire.managers import AsyncMongoManager
from django_asyncquire.models import AsyncMongoModel
from django_asyncquire.queryset import AsyncMongoQuerySet
```

The package root is intentionally side-effect-free:

```python
import django_asyncquire
```

It does not re-export the public classes and does not initialize Django or a
database client.

## Native execution boundary

The following paths use PyMongo's `AsyncMongoClient` directly:

- model QuerySet `async for`;
- `aiterator()`;
- `aget()`;
- `acreate()`;
- `abulk_create()`;
- `abulk_update()`;
- `aget_or_create()`;
- `aupdate_or_create()`;
- `aupdate()`;
- QuerySet `adelete()`;
- model `asave()`; and
- model `adelete()`.

The native guarantee applies to the database work performed by these paths.
Model QuerySets that use a custom iterable or `prefetch_related()`, values
QuerySets, and inherited async terminals such as `acount()` retain
Django/backend behavior and may use Django's thread bridge.

## `AsyncMongoModel`

```python
from django_asyncquire.models import AsyncMongoModel
```

An abstract `django.db.models.Model` that installs `AsyncMongoManager` as
`objects` and adds native async instance persistence.

### `asave()`

Django 5.2:

```python
async def asave(
    self,
    *args,
    force_insert=False,
    force_update=False,
    using=None,
    update_fields=None,
) -> None: ...
```

Django 6.0:

```python
async def asave(
    self,
    *,
    force_insert=False,
    force_update=False,
    using=None,
    update_fields=None,
) -> None: ...
```

Parameters follow the installed Django release:

- `force_insert`: force an insert. It may also be a tuple of parent model
  classes where the installed Django release supports that form.
- `force_update`: require an update of an existing document.
- `using`: database alias. When omitted, Django's write router selects it.
- `update_fields`: concrete non-primary-key field names to update. An empty
  iterable performs no database work and sends no save signals.

The method prepares fields with the official backend, sends Django's async
`pre_save` and `post_save` signals, updates model state after confirmed writes,
and returns `None`.

It preserves Django validation for incompatible force flags, missing primary
keys, invalid update fields, deferred fields, inheritance, generated values,
routers, and database aliases.

### `adelete()`

```python
deleted, per_model = await instance.adelete(
    using=None,
    keep_parents=False,
)
```

- `using`: database alias. When omitted, Django's write router selects it.
- `keep_parents`: retain parent rows/documents for multi-table inheritance.
- returns the total deleted count and a mapping of model labels to counts.

The method uses Django's collection order, relationship policies, and async
delete signals. After the complete deletion lifecycle, including post-delete
signal delivery, succeeds, the deleted instance's primary key is set to `None`.
This also applies when the server reports that the document was already absent.

## `AsyncMongoManager`

```python
from django_asyncquire.managers import AsyncMongoManager
```

A drop-in subclass of the official backend's `MongoManager`, built from
`AsyncMongoQuerySet`. It preserves normal manager copying, deconstruction,
customization, and backend QuerySet methods.

All public QuerySet methods below are available on the manager except:

- `__aiter__`, because managers are not QuerySets; and
- `adelete()`, because Django marks deletion as QuerySet-only.

Use `Model.objects.all().adelete()` rather than
`Model.objects.adelete()`.

## `AsyncMongoQuerySet`

```python
from django_asyncquire.queryset import AsyncMongoQuerySet
```

A subclass of the official backend's `MongoQuerySet`. QuerySet builders such as
`filter()`, `exclude()`, `order_by()`, `only()`, and `using()` retain the
subclass.

### Async iteration

```python
async for instance in queryset:
    ...
```

Model iteration uses the native async driver and stores results in the
QuerySet's result cache. Repeating iteration over the same QuerySet reuses the
cache.

```python
async for instance in queryset.aiterator(chunk_size=2000):
    ...
```

`aiterator()` streams model instances without filling the QuerySet cache.
`chunk_size` must be a positive integer. Use `contextlib.aclosing()` when
intentionally stopping early.

### `aget()`

```python
instance = await queryset.aget(*args, **kwargs)
```

Returns exactly one model instance. It raises the model's `DoesNotExist` or
`MultipleObjectsReturned` exception with Django-compatible behavior.

### `acreate()`

```python
instance = await queryset.acreate(**field_values)
```

Constructs the model and calls native `asave(force_insert=True)` on the selected
write alias. The model must inherit `AsyncMongoModel`.

### `abulk_create()`

```python
instances = await queryset.abulk_create(
    objs,
    batch_size=None,
    ignore_conflicts=False,
    update_conflicts=False,
    update_fields=None,
    unique_fields=None,
)
```

Inserts model instances in native async batches and returns the instances in
input order. Generated primary keys and model database state are assigned after
confirmed batches.

`batch_size`, when provided, must be positive. The method preserves Django's
validation for multi-table inheritance, unsaved related objects, fields, and
conflict options. The current official backend rejects both conflict modes.

Like Django's bulk API, this method does not call model save methods or send
save signals. If a later batch fails or is cancelled, earlier server writes may
remain committed.

### `abulk_update()`

```python
matched = await queryset.abulk_update(
    objs,
    fields,
    batch_size=None,
)
```

Updates the listed concrete non-primary-key fields in native async batches and
returns the total matched count. Every object must have a primary key.
`batch_size`, when provided, must be positive.

This method does not call model save methods or send save signals. Duplicate
primary keys and batching follow Django's bulk update semantics.

### `aget_or_create()`

```python
instance, created = await queryset.aget_or_create(
    defaults=None,
    **lookup,
)
```

Performs the lookup on the selected write alias. On a miss, it resolves
`defaults`, creates through native `acreate()`, and retries the lookup after an
`IntegrityError`.

The create branch requires `AsyncMongoModel`. A uniqueness constraint on the
lookup fields is required to prevent concurrent duplicate creation.

### `aupdate_or_create()`

```python
instance, created = await queryset.aupdate_or_create(
    defaults=None,
    create_defaults=None,
    **lookup,
)
```

Uses `create_defaults` for a new model and `defaults` for an existing model. If
`create_defaults` is omitted, `defaults` serves both branches. Both branches
require `AsyncMongoModel`.

The existing-document branch calls `asave()` and includes fields with custom
`pre_save()` behavior where Django does. It does not lock the document;
concurrent updates are last-write-wins. It is not an atomic MongoDB upsert, and
its create path needs a uniqueness constraint to prevent duplicates.

### `aupdate()`

```python
matched = await queryset.aupdate(**field_values)
```

Compiles and executes a set-based update and returns the number of matched
documents. It preserves Django/backend expression and QuerySet-shape
validation. The QuerySet result cache is cleared after a confirmed update.

### `adelete()`

```python
deleted, per_model = await queryset.adelete()
```

Collects and deletes matching models using Django's deletion order. It supports
normal `CASCADE`, `PROTECT`, `RESTRICT`, `SET_NULL`, `SET_DEFAULT`, synchronous
CPU-only custom handlers, and async pre/post-delete signal dispatch.

It rejects:

- combined, sliced, distinct-field, and values QuerySets;
- deletes that require a subquery or cross-collection operation;
- async custom `on_delete` handlers;
- recursive custom handlers that call the synchronous collector;
- private relation collector extensions; and
- custom iterable materialization.

The QuerySet cache is cleared only after the complete collector and signal
lifecycle succeeds.

## `AsyncQuireLifespanMiddleware`

```python
from django.core.asgi import get_asgi_application

from django_asyncquire.asgi import AsyncQuireLifespanMiddleware


application = AsyncQuireLifespanMiddleware(get_asgi_application())
```

Constructor:

```python
AsyncQuireLifespanMiddleware(application)
```

The middleware:

- forwards HTTP and WebSocket scopes unchanged;
- owns ASGI lifespan startup and shutdown;
- enables lazy pooling by event loop and database alias after startup;
- closes every pooled client on shutdown, failure, or cancellation; and
- sends a redacted lifespan failure message if client shutdown fails.

It does not forward lifespan messages to the wrapped application. It is
optional and should be used only when it can own the application's lifespan.

## Exceptions and error handling

- A non-MongoDB alias raises `django.db.NotSupportedError`.
- An unknown alias preserves Django's `ConnectionDoesNotExist`.
- An active synchronous backend transaction raises
  `django.db.NotSupportedError` before async client access.
- Duplicate-key writes raise a redacted `django.db.IntegrityError`.
- Other PyMongo operation failures raise a redacted
  `django.db.DatabaseError`.
- Cancellation remains `asyncio.CancelledError` after resource cleanup.

Raw connection strings and driver exception details are not included in the
package's database error messages.

## Upstream behavior

Fields, lookups, expressions, migrations, admin, authentication, synchronous
ORM methods, and unsupported MongoDB features remain the responsibility of the
official backend. Consult its
[feature compatibility documentation](https://www.mongodb.com/docs/languages/python/django-mongodb/current/limitations-upcoming/)
before relying on an upstream Django feature.
