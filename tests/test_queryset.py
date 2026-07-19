import asyncio
from contextlib import aclosing
from weakref import WeakKeyDictionary

import pytest
from bson import ObjectId
from django.db import DatabaseError, connections
from django.db.models import Value
from django.db.models import query as django_query
from django_mongodb_backend.compiler import SQLCompiler as MongoSQLCompiler
from django_mongodb_backend.queryset import MongoQuerySet
from pymongo.errors import OperationFailure

import django_asyncquire.clients as client_registry
from tests.test_app.models import DeleteKnownChild, DeleteKnownParent, Event


class FakeCursor:
    def __init__(
        self,
        documents: list[dict[str, object]],
        *,
        close_error: Exception | None = None,
        iteration_error: Exception | None = None,
    ) -> None:
        self.close_error = close_error
        self.close_calls = 0
        self.documents = iter(documents)
        self.iteration_error = iteration_error

    def __aiter__(self):
        return self

    async def __anext__(self) -> dict[str, object]:
        if self.iteration_error is not None:
            error, self.iteration_error = self.iteration_error, None
            raise error
        try:
            return next(self.documents)
        except StopIteration:
            raise StopAsyncIteration from None

    async def close(self) -> None:
        self.close_calls += 1
        if self.close_error is not None:
            raise self.close_error


class FakeCollection:
    def __init__(
        self,
        cursor: FakeCursor,
        aggregate_error: Exception | None = None,
    ) -> None:
        self.aggregate_calls: list[
            tuple[list[dict[str, object]], dict[str, object]]
        ] = []
        self.aggregate_error = aggregate_error
        self.cursor = cursor

    async def aggregate(self, pipeline, **kwargs: object):
        self.aggregate_calls.append((pipeline, kwargs))
        if self.aggregate_error is not None:
            raise self.aggregate_error
        return self.cursor


class FakeDatabase:
    def __init__(self, collection: FakeCollection) -> None:
        self.collection = collection

    def __getitem__(self, name: str) -> FakeCollection:
        return self.collection


class FakeClient:
    def __init__(self, collection: FakeCollection, **kwargs: object) -> None:
        self.close_calls = 0
        self.database = FakeDatabase(collection)

    def __getitem__(self, name: str) -> FakeDatabase:
        return self.database

    async def close(self) -> None:
        self.close_calls += 1


def test_queryset_builders_keep_asyncquire_queryset() -> None:
    queryset = Event.objects.all()
    clones = [
        queryset.all(),
        queryset.filter(kind="deploy"),
        queryset.exclude(kind="deploy"),
        queryset.order_by("kind"),
        queryset[:1],
        queryset.using("default"),
    ]

    assert all(type(clone) is type(queryset) for clone in clones)


@pytest.mark.asyncio
async def test_aiterator_uses_async_driver_and_hydrates_models(monkeypatch) -> None:
    event_id = ObjectId()
    cursor = FakeCursor([{"_id": event_id, "kind": "deploy"}])
    collection = FakeCollection(cursor)
    client = FakeClient(collection)
    backend_build_query = MongoSQLCompiler.build_query
    backend_calls: list[object] = []

    def fail_sync_to_async(*args, **kwargs):
        raise AssertionError("native query used Django's thread bridge")

    async def fail_to_thread(*args, **kwargs):
        raise AssertionError("native query used asyncio.to_thread()")

    def fail_run_in_executor(*args, **kwargs):
        raise AssertionError("native query used an executor")

    def fail_sync_connection(*args, **kwargs):
        raise AssertionError("native query opened the synchronous driver")

    def fail_backend_execute_sql(*args, **kwargs):
        raise AssertionError("native query called the synchronous execution boundary")

    def record_backend_build_query(compiler, columns=None):
        backend_calls.append(columns)
        return backend_build_query(compiler, columns)

    monkeypatch.setattr(django_query, "sync_to_async", fail_sync_to_async)
    monkeypatch.setattr(asyncio, "to_thread", fail_to_thread)
    monkeypatch.setattr(
        type(asyncio.get_running_loop()),
        "run_in_executor",
        fail_run_in_executor,
    )
    monkeypatch.setattr(
        connections["default"],
        "get_collection",
        fail_sync_connection,
    )
    monkeypatch.setattr(
        connections["default"],
        "ensure_connection",
        fail_sync_connection,
    )
    monkeypatch.setattr(
        MongoSQLCompiler,
        "execute_sql",
        fail_backend_execute_sql,
    )
    monkeypatch.setattr(
        MongoSQLCompiler,
        "build_query",
        record_backend_build_query,
    )
    monkeypatch.setattr(client_registry, "_clients", WeakKeyDictionary())
    monkeypatch.setattr(
        client_registry,
        "AsyncMongoClient",
        lambda **kwargs: client,
    )

    events = [
        event
        async for event in Event.objects.filter(kind="deploy").aiterator(chunk_size=1)
    ]

    assert [(event.pk, event.kind) for event in events] == [(event_id, "deploy")]
    assert len(backend_calls) == 1
    assert collection.aggregate_calls == [
        ([{"$match": {"kind": "deploy"}}], {"batchSize": 1})
    ]
    assert cursor.close_calls == 1
    assert client.close_calls == 1


@pytest.mark.asyncio
async def test_native_reads_can_overlap_on_one_event_loop(monkeypatch) -> None:
    entered: set[str] = set()
    both_entered = asyncio.Event()
    release = asyncio.Event()

    class CoordinatedCursor(FakeCursor):
        def __init__(self, label: str) -> None:
            super().__init__([{"_id": ObjectId(), "kind": label}])
            self.label = label

        async def __anext__(self) -> dict[str, object]:
            entered.add(self.label)
            if len(entered) == 2:
                both_entered.set()
            await release.wait()
            return await super().__anext__()

    clients = [
        FakeClient(FakeCollection(CoordinatedCursor("first"))),
        FakeClient(FakeCollection(CoordinatedCursor("second"))),
    ]
    monkeypatch.setattr(client_registry, "_clients", WeakKeyDictionary())
    monkeypatch.setattr(
        client_registry,
        "AsyncMongoClient",
        lambda **kwargs: clients.pop(0),
    )

    first = asyncio.create_task(Event.objects.aget(kind="first"))
    second = asyncio.create_task(Event.objects.aget(kind="second"))
    await asyncio.wait_for(both_entered.wait(), timeout=1)

    assert entered == {"first", "second"}

    release.set()
    results = await asyncio.gather(first, second)
    assert {result.kind for result in results} == {"first", "second"}


@pytest.mark.asyncio
async def test_explicit_early_iterator_close_releases_resources(
    monkeypatch,
) -> None:
    cursor = FakeCursor(
        [
            {"_id": ObjectId(), "kind": "first"},
            {"_id": ObjectId(), "kind": "second"},
        ]
    )
    client = FakeClient(FakeCollection(cursor))
    monkeypatch.setattr(client_registry, "_clients", WeakKeyDictionary())
    monkeypatch.setattr(
        client_registry,
        "AsyncMongoClient",
        lambda **kwargs: client,
    )

    async with aclosing(Event.objects.aiterator()) as events:
        async for _ in events:
            break

    assert cursor.close_calls == 1
    assert client.close_calls == 1


@pytest.mark.asyncio
async def test_aget_uses_async_driver_and_returns_model(monkeypatch) -> None:
    event_id = ObjectId()
    cursor = FakeCursor([{"_id": event_id, "kind": "deploy"}])
    collection = FakeCollection(cursor)
    client = FakeClient(collection)

    def fail_sync_to_async(*args, **kwargs):
        raise AssertionError("native query used Django's thread bridge")

    monkeypatch.setattr(django_query, "sync_to_async", fail_sync_to_async)
    monkeypatch.setattr(client_registry, "_clients", WeakKeyDictionary())
    monkeypatch.setattr(
        client_registry,
        "AsyncMongoClient",
        lambda **kwargs: client,
    )

    event = await Event.objects.aget(kind="deploy")

    assert (event.pk, event.kind) == (event_id, "deploy")
    assert cursor.close_calls == 1
    assert client.close_calls == 1


@pytest.mark.asyncio
async def test_aget_raises_model_does_not_exist(monkeypatch) -> None:
    client = FakeClient(FakeCollection(FakeCursor([])))
    monkeypatch.setattr(client_registry, "_clients", WeakKeyDictionary())
    monkeypatch.setattr(
        client_registry,
        "AsyncMongoClient",
        lambda **kwargs: client,
    )

    with pytest.raises(Event.DoesNotExist, match="Event matching query does not exist"):
        await Event.objects.aget(kind="missing")


@pytest.mark.asyncio
async def test_aget_raises_model_multiple_objects(monkeypatch) -> None:
    client = FakeClient(
        FakeCollection(
            FakeCursor(
                [
                    {"_id": ObjectId(), "kind": "deploy"},
                    {"_id": ObjectId(), "kind": "deploy"},
                ]
            )
        )
    )
    monkeypatch.setattr(client_registry, "_clients", WeakKeyDictionary())
    monkeypatch.setattr(
        client_registry,
        "AsyncMongoClient",
        lambda **kwargs: client,
    )

    with pytest.raises(Event.MultipleObjectsReturned, match="it returned 2"):
        await Event.objects.aget(kind="deploy")


@pytest.mark.asyncio
async def test_async_for_populates_and_reuses_queryset_cache(monkeypatch) -> None:
    event_id = ObjectId()
    collection = FakeCollection(FakeCursor([{"_id": event_id, "kind": "deploy"}]))
    client = FakeClient(collection)

    def fail_sync_to_async(*args, **kwargs):
        raise AssertionError("native query used Django's thread bridge")

    monkeypatch.setattr(django_query, "sync_to_async", fail_sync_to_async)
    monkeypatch.setattr(client_registry, "_clients", WeakKeyDictionary())
    monkeypatch.setattr(
        client_registry,
        "AsyncMongoClient",
        lambda **kwargs: client,
    )
    queryset = Event.objects.filter(kind="deploy")

    first = [event async for event in queryset]
    second = [event async for event in queryset]

    assert first == second
    assert [(event.pk, event.kind) for event in first] == [(event_id, "deploy")]
    assert len(collection.aggregate_calls) == 1


@pytest.mark.asyncio
async def test_aiterator_rejects_nonpositive_chunk_size(monkeypatch) -> None:
    client = FakeClient(FakeCollection(FakeCursor([])))
    monkeypatch.setattr(client_registry, "_clients", WeakKeyDictionary())
    monkeypatch.setattr(
        client_registry,
        "AsyncMongoClient",
        lambda **kwargs: client,
    )

    with pytest.raises(ValueError, match="strictly positive"):
        async for _ in Event.objects.aiterator(chunk_size=0):
            pass


@pytest.mark.asyncio
async def test_driver_failure_becomes_redacted_django_error(
    monkeypatch,
) -> None:
    collection = FakeCollection(
        FakeCursor([]),
        OperationFailure("mongodb://user:secret@example.test"),
    )
    client = FakeClient(collection)
    monkeypatch.setattr(client_registry, "_clients", WeakKeyDictionary())
    monkeypatch.setattr(
        client_registry,
        "AsyncMongoClient",
        lambda **kwargs: client,
    )

    with pytest.raises(DatabaseError, match="async query failed") as error:
        await Event.objects.aget(kind="deploy")

    assert "secret" not in str(error.value)
    assert client.close_calls == 1


@pytest.mark.asyncio
async def test_cursor_close_failure_does_not_mask_query_failure(
    monkeypatch,
) -> None:
    cursor = FakeCursor(
        [],
        iteration_error=RuntimeError("query failed"),
        close_error=RuntimeError("close leaked a secret"),
    )
    client = FakeClient(FakeCollection(cursor))
    monkeypatch.setattr(client_registry, "_clients", WeakKeyDictionary())
    monkeypatch.setattr(
        client_registry,
        "AsyncMongoClient",
        lambda **kwargs: client,
    )

    with pytest.raises(RuntimeError, match="query failed"):
        async for _ in Event.objects.aiterator():
            pass

    assert cursor.close_calls == 1


@pytest.mark.asyncio
async def test_cursor_close_failure_is_redacted(monkeypatch) -> None:
    cursor = FakeCursor(
        [],
        close_error=RuntimeError("mongodb://user:secret@example.test"),
    )
    client = FakeClient(FakeCollection(cursor))
    monkeypatch.setattr(client_registry, "_clients", WeakKeyDictionary())
    monkeypatch.setattr(
        client_registry,
        "AsyncMongoClient",
        lambda **kwargs: client,
    )

    with pytest.raises(DatabaseError, match="cursor shutdown failed") as error:
        async for _ in Event.objects.aiterator():
            pass

    assert "secret" not in str(error.value)


@pytest.mark.asyncio
async def test_cancellation_waits_for_cursor_close(monkeypatch) -> None:
    close_started = asyncio.Event()
    allow_close = asyncio.Event()

    class BlockingCursor(FakeCursor):
        async def close(self) -> None:
            close_started.set()
            await allow_close.wait()
            self.close_calls += 1

    cursor = BlockingCursor([])
    client = FakeClient(FakeCollection(cursor))
    monkeypatch.setattr(client_registry, "_clients", WeakKeyDictionary())
    monkeypatch.setattr(
        client_registry,
        "AsyncMongoClient",
        lambda **kwargs: client,
    )

    async def iterate() -> None:
        async for _ in Event.objects.aiterator():
            pass

    task = asyncio.create_task(iterate())
    await close_started.wait()
    task.cancel()
    await asyncio.sleep(0)

    assert not task.done()

    allow_close.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert cursor.close_calls == 1


@pytest.mark.asyncio
async def test_annotation_uses_upstream_projection_and_hydration(
    monkeypatch,
) -> None:
    event_id = ObjectId()
    collection = FakeCollection(
        FakeCursor([{"_id": event_id, "kind": "deploy", "marker": "yes"}])
    )
    client = FakeClient(collection)
    monkeypatch.setattr(client_registry, "_clients", WeakKeyDictionary())
    monkeypatch.setattr(
        client_registry,
        "AsyncMongoClient",
        lambda **kwargs: client,
    )

    events = [
        event async for event in Event.objects.annotate(marker=Value("yes")).aiterator()
    ]

    assert events[0].marker == "yes"
    assert collection.aggregate_calls[0][0] == [
        {
            "$project": {
                "_id": 1,
                "kind": 1,
                "marker": {"$literal": "yes"},
            }
        }
    ]


@pytest.mark.asyncio
async def test_values_iterator_keeps_upstream_behavior(monkeypatch) -> None:
    calls: list[int] = []

    async def upstream_aiterator(self, chunk_size=2000):
        calls.append(chunk_size)
        yield {"kind": "deploy"}

    monkeypatch.setattr(MongoQuerySet, "aiterator", upstream_aiterator)

    rows = [row async for row in Event.objects.values("kind").aiterator(chunk_size=7)]

    assert rows == [{"kind": "deploy"}]
    assert calls == [7]


@pytest.mark.asyncio
async def test_prefetch_iterator_keeps_upstream_behavior(monkeypatch) -> None:
    event = Event(kind="deploy")
    calls: list[int] = []

    async def upstream_aiterator(self, chunk_size=2000):
        calls.append(chunk_size)
        yield event

    monkeypatch.setattr(MongoQuerySet, "aiterator", upstream_aiterator)

    rows = [
        row
        async for row in Event.objects.prefetch_related("missing").aiterator(
            chunk_size=9
        )
    ]

    assert rows == [event]
    assert calls == [9]


@pytest.mark.asyncio
async def test_known_related_objects_use_native_hydration(
    monkeypatch,
) -> None:
    parent_id = ObjectId()
    child_id = ObjectId()
    parent = DeleteKnownParent(id=parent_id, name="parent")
    parent._state.adding = False
    parent._state.db = "default"
    queryset = parent.children.only("id", "name").using("default")
    relation = DeleteKnownChild._meta.get_field("parent")
    cursor = FakeCursor(
        [
            {
                "_id": child_id,
                "parent_id": parent_id,
                "name": "child",
            }
        ]
    )
    collection = FakeCollection(cursor)
    client = FakeClient(collection)

    def fail_sync_to_async(*args, **kwargs):
        raise AssertionError("known-related hydration used Django's thread bridge")

    monkeypatch.setattr(django_query, "sync_to_async", fail_sync_to_async)
    monkeypatch.setattr(client_registry, "_clients", WeakKeyDictionary())
    monkeypatch.setattr(
        client_registry,
        "AsyncMongoClient",
        lambda **kwargs: client,
    )

    rows = [row async for row in queryset.aiterator(chunk_size=1)]

    assert len(rows) == 1
    assert rows[0].pk == child_id
    assert rows[0].name == "child"
    assert relation.is_cached(rows[0])
    assert rows[0].parent is parent
    assert rows[0]._state.db == "default"
    assert cursor.close_calls == 1
    assert client.close_calls == 1


@pytest.mark.asyncio
async def test_inherited_async_terminal_keeps_upstream_behavior(
    monkeypatch,
) -> None:
    monkeypatch.setattr(MongoQuerySet, "count", lambda self: 7)

    assert await Event.objects.acount() == 7
