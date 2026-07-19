import asyncio
from contextlib import asynccontextmanager
from importlib import import_module
from weakref import WeakKeyDictionary

import pytest
from bson import ObjectId
from django.core.exceptions import FieldDoesNotExist, FieldError, ImproperlyConfigured
from django.db import (
    DatabaseError,
    IntegrityError,
    NotSupportedError,
    connections,
    models,
)
from django.db.models import Count, F
from django.db.models import base as django_model_base
from django.db.models import query as django_query
from django.db.models.query_utils import DeferredAttribute
from django.db.models.signals import post_save, pre_save
from django.db.models.sql import UpdateQuery
from django.test import override_settings
from django_mongodb_backend import fields as mongodb_fields
from django_mongodb_backend.compiler import (
    SQLInsertCompiler,
    SQLUpdateCompiler,
)
from django_mongodb_backend.fields import ObjectIdAutoField
from pymongo.errors import BulkWriteError, DuplicateKeyError, OperationFailure

import django_asyncquire.clients as async_clients
import django_asyncquire.compiler as async_compiler
import django_asyncquire.models as async_models
import django_asyncquire.queryset as async_queryset
from django_asyncquire.managers import AsyncMongoManager
from django_asyncquire.models import AsyncMongoModel
from tests.test_app.models import Event


def test_async_mongo_model_save_api_is_available() -> None:
    model_module = import_module("django_asyncquire.models")

    assert model_module.AsyncMongoModel._meta.abstract is True
    assert isinstance(
        model_module.AsyncMongoModel._meta.managers_map["objects"],
        AsyncMongoManager,
    )
    assert model_module.AsyncMongoModel.asave.alters_data is True


def test_async_mongo_model_save_is_inherited_by_consumer_model() -> None:
    model_module = import_module("django_asyncquire.models")

    assert issubclass(Event, model_module.AsyncMongoModel)
    assert isinstance(Event.objects, AsyncMongoManager)
    assert isinstance(Event.objects.all(), async_queryset.AsyncMongoQuerySet)


@pytest.mark.asyncio
async def test_acreate_save_does_not_use_inherited_thread_bridge(
    monkeypatch,
) -> None:
    collection = FakeCollection()
    aliases, lifecycle = install_save_client(monkeypatch, collection)

    def fail_sync_to_async(*args, **kwargs):
        raise AssertionError("native create used Django's thread bridge")

    def fail_sync_insert(*args, **kwargs):
        raise AssertionError("native create used the synchronous collection")

    monkeypatch.setattr(django_query, "sync_to_async", fail_sync_to_async)
    monkeypatch.setattr(django_model_base, "sync_to_async", fail_sync_to_async)
    monkeypatch.setattr(SQLInsertCompiler, "insert", fail_sync_insert)

    event = await Event.objects.acreate(kind="deploy")

    assert isinstance(event, Event)
    assert isinstance(event.pk, ObjectId)
    assert event._state.adding is False
    assert event._state.db == "default"
    assert aliases == ["default"]
    assert lifecycle == ["enter", "exit"]
    assert collection.insert_many_calls == [([{"kind": "deploy"}], {})]


class WriteParent(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    kind = models.CharField(max_length=80)

    objects = AsyncMongoManager()

    class Meta:
        app_label = "test_app"
        db_table = "test_write_parent"


class WriteChild(WriteParent):
    detail = models.CharField(max_length=80)

    objects = AsyncMongoManager()

    class Meta:
        app_label = "test_app"
        db_table = "test_write_child"


class SaveHookField(models.CharField):
    def pre_save(self, model_instance, add):
        self._active_model = model_instance
        model_instance.hook_pre_save_calls = (
            getattr(model_instance, "hook_pre_save_calls", 0) + 1
        )
        return super().pre_save(model_instance, add)

    def get_db_prep_save(self, value, connection):
        model = getattr(self, "_active_model", None)
        try:
            if model is not None:
                model.hook_db_prep_calls = getattr(model, "hook_db_prep_calls", 0) + 1
            return super().get_db_prep_save(value, connection)
        finally:
            self._active_model = None


class SaveLifecycleEvent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    kind = models.CharField(max_length=80, default="draft")
    marker = SaveHookField(max_length=80, default="ready")
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    @property
    def virtual_kind(self):
        return self.kind

    @virtual_kind.setter
    def virtual_kind(self, value):
        self.kind = value

    class Meta:
        app_label = "test_app"
        db_table = "test_save_lifecycle_event"


class SaveDeferredEvent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    loaded = models.CharField(max_length=80)
    source_value = models.CharField(max_length=80)
    signal_value = models.CharField(max_length=80)

    class Meta:
        app_label = "test_app"
        db_table = "test_save_deferred_event"


class SaveParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    title = models.CharField(max_length=80)

    class Meta:
        app_label = "test_app"
        db_table = "test_save_parent"


class SaveChild(SaveParent):
    detail = models.CharField(max_length=80)

    class Meta:
        app_label = "test_app"
        db_table = "test_save_child"


class SaveOnlyId(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)

    class Meta:
        app_label = "test_app"
        db_table = "test_save_only_id"


class SaveSelectEvent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    kind = models.CharField(max_length=80)

    class Meta:
        app_label = "test_app"
        db_table = "test_save_select_event"
        select_on_save = True


class SaveAccount(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)

    class Meta:
        app_label = "test_app"
        db_table = "test_save_account"


class SaveProfile(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    account = models.OneToOneField(
        SaveAccount,
        on_delete=models.CASCADE,
        related_name="profile",
    )

    class Meta:
        app_label = "test_app"
        db_table = "test_save_profile"


class SaveOrderedItem(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    account = models.ForeignKey(SaveAccount, on_delete=models.CASCADE)
    label = models.CharField(max_length=80)

    class Meta:
        app_label = "test_app"
        db_table = "test_save_ordered_item"
        order_with_respect_to = "account"


class BulkTag(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)

    class Meta:
        app_label = "test_app"
        db_table = "test_bulk_tag"


class BulkEntry(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    tags = models.ManyToManyField(BulkTag)

    class Meta:
        app_label = "test_app"
        db_table = "test_bulk_entry"


class SaveSyncOverrideEvent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    kind = models.CharField(max_length=80)

    def save(self, *args, **kwargs):
        self.sync_save_calls = getattr(self, "sync_save_calls", 0) + 1
        return super().save(*args, **kwargs)

    class Meta:
        app_label = "test_app"
        db_table = "test_save_sync_override_event"


class SaveAsyncOverrideEvent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    kind = models.CharField(max_length=80)

    async def asave(self, **kwargs):
        self.async_save_calls = getattr(self, "async_save_calls", 0) + 1
        return await super().asave(**kwargs)

    class Meta:
        app_label = "test_app"
        db_table = "test_save_async_override_event"


class SaveEventProxy(Event):
    class Meta:
        app_label = "test_app"
        proxy = True


EncryptedCharField = getattr(mongodb_fields, "EncryptedCharField", None)
if EncryptedCharField is not None:

    class EncryptedEvent(AsyncMongoModel):
        id = ObjectIdAutoField(primary_key=True)
        secret = EncryptedCharField(max_length=80)

        class Meta:
            app_label = "test_app"
            db_table = "test_encrypted_event"
            managed = False


class FakeUpdateResult:
    def __init__(self, matched_count: int) -> None:
        self.matched_count = matched_count


class FakeInsertResult:
    def __init__(self, inserted_ids: list[object]) -> None:
        self.inserted_ids = inserted_ids


class FakeDeleteResult:
    def __init__(self, deleted_count: int) -> None:
        self.deleted_count = deleted_count


class FakeCollection:
    def __init__(
        self,
        matched_count: int = 3,
        error: BaseException | None = None,
        documents: list[dict[str, object]] | None = None,
        document_batches: list[list[dict[str, object]]] | None = None,
        insert_errors: list[BaseException | None] | None = None,
        inserted_id_batches: list[list[object]] | None = None,
        matched_counts: list[int] | None = None,
        update_errors: list[BaseException | None] | None = None,
    ) -> None:
        self.aggregate_calls: list[
            tuple[list[dict[str, object]], dict[str, object]]
        ] = []
        self.cursor = FakeCursor(documents or [])
        self.cursors = [self.cursor]
        self.document_batches = list(document_batches or [])
        self.error = error
        self.insert_errors = list(insert_errors or [])
        self.inserted_id_batches = list(inserted_id_batches or [])
        self.insert_many_calls: list[
            tuple[list[dict[str, object]], dict[str, object]]
        ] = []
        self.matched_count = matched_count
        self.matched_counts = list(matched_counts or [])
        self.update_errors = list(update_errors or [])
        self.update_many_calls: list[
            tuple[dict[str, object], list[dict[str, object]], dict[str, object]]
        ] = []
        self.update_one_calls: list[
            tuple[dict[str, object], list[dict[str, object]], dict[str, object]]
        ] = []

    async def aggregate(self, pipeline, **kwargs):
        self.aggregate_calls.append((pipeline, kwargs))
        if self.document_batches:
            self.cursor = FakeCursor(self.document_batches.pop(0))
            self.cursors.append(self.cursor)
        return self.cursor

    async def insert_many(self, documents, **kwargs):
        documents = list(documents)
        self.insert_many_calls.append((documents, kwargs))
        error = self.insert_errors.pop(0) if self.insert_errors else self.error
        if error is not None:
            raise error
        if self.inserted_id_batches:
            return FakeInsertResult(self.inserted_id_batches.pop(0))
        return FakeInsertResult(
            [document.get("_id", ObjectId()) for document in documents]
        )

    async def update_many(self, criteria, pipeline, **kwargs):
        self.update_many_calls.append((criteria, pipeline, kwargs))
        error = self.update_errors.pop(0) if self.update_errors else self.error
        if error is not None:
            raise error
        matched_count = (
            self.matched_counts.pop(0) if self.matched_counts else self.matched_count
        )
        return FakeUpdateResult(matched_count)

    async def update_one(self, criteria, pipeline, **kwargs):
        self.update_one_calls.append((criteria, pipeline, kwargs))
        error = self.update_errors.pop(0) if self.update_errors else self.error
        if error is not None:
            raise error
        matched_count = (
            self.matched_counts.pop(0) if self.matched_counts else self.matched_count
        )
        return FakeUpdateResult(matched_count)


class FakeCursor:
    def __init__(self, documents: list[dict[str, object]]) -> None:
        self.close_calls = 0
        self.documents = iter(documents)

    def __aiter__(self):
        return self

    async def __anext__(self) -> dict[str, object]:
        try:
            return next(self.documents)
        except StopIteration:
            raise StopAsyncIteration from None

    async def close(self) -> None:
        self.close_calls += 1


class FakeDatabase:
    def __init__(
        self,
        collections: FakeCollection | dict[str, FakeCollection],
    ) -> None:
        self.collections = collections

    def __getitem__(self, name: str) -> FakeCollection:
        if isinstance(self.collections, dict):
            return self.collections[name]
        return self.collections


class FakeClient:
    def __init__(
        self,
        collections: FakeCollection | dict[str, FakeCollection],
    ) -> None:
        self.database = FakeDatabase(collections)

    def __getitem__(self, name: str) -> FakeDatabase:
        return self.database


def install_client(
    monkeypatch,
    collections: FakeCollection | dict[str, FakeCollection],
) -> list[str]:
    client = FakeClient(collections)
    aliases: list[str] = []

    @asynccontextmanager
    async def fake_client_for(alias: str):
        aliases.append(alias)
        yield client

    monkeypatch.setattr(async_queryset, "client_for", fake_client_for)
    return aliases


def install_save_client(
    monkeypatch,
    collections: FakeCollection | dict[str, FakeCollection],
) -> tuple[list[str], list[str]]:
    client = FakeClient(collections)
    aliases: list[str] = []
    lifecycle: list[str] = []

    @asynccontextmanager
    async def fake_client_for(alias: str):
        aliases.append(alias)
        lifecycle.append("enter")
        try:
            yield client
        finally:
            lifecycle.append("exit")

    monkeypatch.setattr(async_models, "client_for", fake_client_for, raising=False)
    return aliases, lifecycle


def install_save_clients(
    monkeypatch,
    clients: dict[str, FakeClient],
) -> list[tuple[str, str]]:
    lifecycle: list[tuple[str, str]] = []

    @asynccontextmanager
    async def fake_client_for(alias: str):
        lifecycle.append(("enter", alias))
        try:
            yield clients[alias]
        finally:
            lifecycle.append(("exit", alias))

    monkeypatch.setattr(async_models, "client_for", fake_client_for)
    return lifecycle


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["insert", "update", "delete"])
async def test_cancelled_native_write_closes_owned_client(
    monkeypatch,
    operation,
) -> None:
    driver_started = asyncio.Event()
    driver_calls: list[str] = []

    class BlockingCollection(FakeCollection):
        async def _block(self, method: str) -> None:
            driver_calls.append(method)
            driver_started.set()
            await asyncio.Event().wait()

        async def insert_many(self, documents, **kwargs):
            await self._block("insert")
            return FakeInsertResult([])

        async def update_many(self, criteria, pipeline, **kwargs):
            await self._block("update")
            return FakeUpdateResult(1)

        async def update_one(self, criteria, pipeline, **kwargs):
            await self._block("update")
            return FakeUpdateResult(1)

        async def delete_many(self, criteria, **kwargs):
            await self._block("delete")
            return FakeDeleteResult(1)

    class OwnedClient(FakeClient):
        def __init__(self, collection):
            super().__init__(collection)
            self.close_calls = 0

        async def close(self) -> None:
            self.close_calls += 1

    collection = BlockingCollection()
    created_clients: list[OwnedClient] = []

    def make_client(**kwargs):
        client = OwnedClient(collection)
        created_clients.append(client)
        return client

    monkeypatch.setattr(async_clients, "_clients", WeakKeyDictionary())
    monkeypatch.setattr(async_clients, "AsyncMongoClient", make_client)

    event = Event(kind="pending")
    queryset = Event.objects.filter(kind="pending")
    cached = [Event(id=ObjectId(), kind="cached")]
    queryset._result_cache = cached
    if operation == "insert":
        task = asyncio.create_task(event.asave(force_insert=True))
    elif operation == "update":
        task = asyncio.create_task(queryset.aupdate(kind="done"))
    else:
        task = asyncio.create_task(queryset.adelete())

    await driver_started.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert driver_calls == [operation]
    assert len(created_clients) == 1
    assert created_clients[0].close_calls == 1
    if operation == "insert":
        assert (event.pk, event._state.adding, event._state.db) == (
            None,
            True,
            None,
        )
    else:
        assert queryset._result_cache is cached


@pytest.mark.asyncio
@pytest.mark.parametrize("managed", [False, True])
async def test_concurrent_same_loop_writes_follow_client_policy(
    monkeypatch,
    managed,
) -> None:
    both_started = asyncio.Event()
    release = asyncio.Event()
    entered_clients: list[int] = []
    created_clients = []

    class CoordinatedCollection(FakeCollection):
        def __init__(self, client_number: int) -> None:
            super().__init__(matched_count=1)
            self.client_number = client_number

        async def update_many(self, criteria, pipeline, **kwargs):
            entered_clients.append(self.client_number)
            if len(entered_clients) == 2:
                both_started.set()
            await release.wait()
            return FakeUpdateResult(1)

    class LifecycleClient(FakeClient):
        def __init__(self, client_number: int) -> None:
            super().__init__(CoordinatedCollection(client_number))
            self.close_calls = 0

        async def close(self) -> None:
            self.close_calls += 1

    def make_client(**kwargs):
        client = LifecycleClient(len(created_clients))
        created_clients.append(client)
        return client

    registry = WeakKeyDictionary()
    loop = asyncio.get_running_loop()
    if managed:
        registry[loop] = {}
    monkeypatch.setattr(async_clients, "_clients", registry)
    monkeypatch.setattr(async_clients, "AsyncMongoClient", make_client)

    first = asyncio.create_task(Event.objects.filter(kind="first").aupdate(kind="done"))
    second = asyncio.create_task(
        Event.objects.filter(kind="second").aupdate(kind="done")
    )
    await asyncio.wait_for(both_started.wait(), timeout=1)
    release.set()
    assert await asyncio.gather(first, second) == [1, 1]

    if managed:
        assert entered_clients == [0, 0]
        assert len(created_clients) == 1
        assert created_clients[0].close_calls == 0
        assert await async_clients._close_clients(registry.pop(loop).values()) is False
        assert created_clients[0].close_calls == 1
    else:
        assert set(entered_clients) == {0, 1}
        assert len(created_clients) == 2
        assert [client.close_calls for client in created_clients] == [1, 1]


@pytest.mark.asyncio
async def test_abulk_create_uses_native_insert_without_thread_bridge(
    monkeypatch,
) -> None:
    collection = FakeCollection()
    aliases = install_client(monkeypatch, collection)

    def fail_sync_to_async(*args, **kwargs):
        raise AssertionError("native bulk create used Django's thread bridge")

    def fail_sync_insert(*args, **kwargs):
        raise AssertionError("native bulk create used a synchronous collection")

    async def fail_to_thread(*args, **kwargs):
        raise AssertionError("native bulk create used asyncio.to_thread()")

    def fail_run_in_executor(*args, **kwargs):
        raise AssertionError("native bulk create used an executor")

    monkeypatch.setattr(django_query, "sync_to_async", fail_sync_to_async)
    monkeypatch.setattr(SQLInsertCompiler, "insert", fail_sync_insert)
    monkeypatch.setattr(asyncio, "to_thread", fail_to_thread)
    monkeypatch.setattr(
        type(asyncio.get_running_loop()),
        "run_in_executor",
        fail_run_in_executor,
    )

    events = [Event(kind="first"), Event(kind="second")]
    result = await Event.objects.abulk_create(events)

    assert result == events
    assert aliases == ["default"]
    assert [event._state.adding for event in events] == [False, False]
    assert collection.insert_many_calls == [
        (
            [{"kind": "first"}, {"kind": "second"}],
            {"ordered": True},
        )
    ]


@pytest.mark.asyncio
async def test_abulk_update_uses_native_update_without_thread_bridge(
    monkeypatch,
) -> None:
    collection = FakeCollection(matched_count=2)
    aliases = install_client(monkeypatch, collection)

    def fail_sync_to_async(*args, **kwargs):
        raise AssertionError("native bulk update used Django's thread bridge")

    async def fail_to_thread(*args, **kwargs):
        raise AssertionError("native bulk update used asyncio.to_thread()")

    def fail_run_in_executor(*args, **kwargs):
        raise AssertionError("native bulk update used an executor")

    monkeypatch.setattr(django_query, "sync_to_async", fail_sync_to_async)
    monkeypatch.setattr(asyncio, "to_thread", fail_to_thread)
    monkeypatch.setattr(
        type(asyncio.get_running_loop()),
        "run_in_executor",
        fail_run_in_executor,
    )

    events = [
        Event(id=ObjectId(), kind="first"),
        Event(id=ObjectId(), kind="second"),
    ]
    matched = await Event.objects.abulk_update(events, ["kind"])

    assert matched == 2
    assert aliases == ["default"]
    assert len(collection.update_many_calls) == 1


@pytest.mark.asyncio
async def test_abulk_create_preserves_validation_order_and_empty_short_circuit(
    monkeypatch,
) -> None:
    collection = FakeCollection()
    aliases = install_client(monkeypatch, collection)

    for batch_size in (0, -1):
        with pytest.raises(ValueError, match="Batch size must be a positive integer"):
            await Event.objects.abulk_create(
                [Event(kind="invalid")],
                batch_size=batch_size,
            )

    with pytest.raises(ValueError, match="multi-table inherited model"):
        await WriteChild.objects.abulk_create([])

    empty: list[Event] = []
    result = await Event.objects.abulk_create(empty, ignore_conflicts=True)
    assert result is empty

    empty_generator = (event for event in ())
    assert await Event.objects.abulk_create(empty_generator) == []

    with pytest.raises(FieldDoesNotExist, match="missing"):
        await Event.objects.abulk_create(
            [Event(kind="invalid")],
            update_conflicts=True,
            update_fields=["missing"],
        )
    with pytest.raises(FieldDoesNotExist, match="missing"):
        await Event.objects.abulk_create(
            [Event(kind="invalid")],
            update_conflicts=True,
            update_fields=["kind"],
            unique_fields=["missing"],
        )

    assert aliases == []
    assert collection.insert_many_calls == []


@pytest.mark.asyncio
async def test_abulk_create_preserves_backend_conflict_feature_errors(
    monkeypatch,
) -> None:
    collection = FakeCollection()
    aliases = install_client(monkeypatch, collection)

    with pytest.raises(ValueError, match="mutually exclusive"):
        await Event.objects.abulk_create(
            [Event(kind="invalid")],
            ignore_conflicts=True,
            update_conflicts=True,
        )
    with pytest.raises(NotSupportedError, match="ignoring conflicts"):
        await Event.objects.abulk_create(
            [Event(kind="invalid")],
            ignore_conflicts=True,
        )
    with pytest.raises(NotSupportedError, match="updating conflicts"):
        await Event.objects.abulk_create(
            [Event(kind="invalid")],
            update_conflicts=True,
            update_fields=["kind"],
        )

    empty_generator = (event for event in ())
    with pytest.raises(NotSupportedError, match="ignoring conflicts"):
        await Event.objects.abulk_create(
            empty_generator,
            ignore_conflicts=True,
        )

    assert aliases == []
    assert collection.insert_many_calls == []


@pytest.mark.asyncio
async def test_abulk_create_partitions_batches_and_restores_original_order(
    monkeypatch,
) -> None:
    supplied_ids = [ObjectId(), ObjectId()]
    generated_ids = [ObjectId(), ObjectId()]
    collection = FakeCollection(
        inserted_id_batches=[
            [supplied_ids[0]],
            [supplied_ids[1]],
            [generated_ids[0]],
            [generated_ids[1]],
        ]
    )
    aliases = install_client(monkeypatch, collection)
    events = [
        Event(kind="generated-first"),
        Event(id=supplied_ids[0], kind="supplied-first"),
        Event(kind="generated-second"),
        Event(id=supplied_ids[1], kind="supplied-second"),
    ]

    result = await Event.objects.abulk_create(events, batch_size=1)

    assert all(
        actual is expected for actual, expected in zip(result, events, strict=True)
    )
    assert [call[0] for call in collection.insert_many_calls] == [
        [{"_id": supplied_ids[0], "kind": "supplied-first"}],
        [{"_id": supplied_ids[1], "kind": "supplied-second"}],
        [{"kind": "generated-first"}],
        [{"kind": "generated-second"}],
    ]
    assert [event.pk for event in events] == [
        generated_ids[0],
        supplied_ids[0],
        generated_ids[1],
        supplied_ids[1],
    ]
    assert [(event._state.adding, event._state.db) for event in events] == [
        (False, "default"),
        (False, "default"),
        (False, "default"),
        (False, "default"),
    ]
    assert aliases == ["default"]


@pytest.mark.asyncio
async def test_abulk_create_runs_field_hooks_but_not_save_or_signals(
    monkeypatch,
) -> None:
    collection = FakeCollection()
    install_client(monkeypatch, collection)
    signal_calls: list[str] = []

    def fail_save(*args, **kwargs):
        raise AssertionError("bulk_create called model save()")

    async def fail_asave(*args, **kwargs):
        raise AssertionError("bulk_create called model asave()")

    def receive_signal(**kwargs):
        signal_calls.append("save")

    monkeypatch.setattr(SaveLifecycleEvent, "save", fail_save)
    monkeypatch.setattr(SaveLifecycleEvent, "asave", fail_asave)
    pre_save.connect(
        receive_signal,
        sender=SaveLifecycleEvent,
        weak=False,
        dispatch_uid="asyncquire-bulk-create-pre",
    )
    post_save.connect(
        receive_signal,
        sender=SaveLifecycleEvent,
        weak=False,
        dispatch_uid="asyncquire-bulk-create-post",
    )
    events = [
        SaveLifecycleEvent(kind="first", marker="one"),
        SaveLifecycleEvent(kind="second", marker="two"),
    ]
    try:
        await SaveLifecycleEvent.objects.abulk_create(events)
    finally:
        pre_save.disconnect(
            sender=SaveLifecycleEvent,
            dispatch_uid="asyncquire-bulk-create-pre",
        )
        post_save.disconnect(
            sender=SaveLifecycleEvent,
            dispatch_uid="asyncquire-bulk-create-post",
        )

    assert signal_calls == []
    assert [event.hook_pre_save_calls for event in events] == [1, 1]
    assert [event.hook_db_prep_calls for event in events] == [1, 1]
    assert len(collection.insert_many_calls) == 1


@pytest.mark.asyncio
async def test_abulk_create_rejects_unsaved_related_object_before_client(
    monkeypatch,
) -> None:
    collection = FakeCollection()
    aliases = install_client(monkeypatch, collection)
    profile = SaveProfile(account=SaveAccount(name="unsaved"))

    with pytest.raises(ValueError, match="unsaved related object"):
        await SaveProfile.objects.abulk_create([profile])

    assert aliases == []
    assert collection.insert_many_calls == []


@pytest.mark.asyncio
async def test_abulk_create_routes_once_and_explicit_using_wins(
    monkeypatch,
) -> None:
    class BulkRouter:
        def __init__(self) -> None:
            self.calls: list[str] = []

        def db_for_read(self, model, **hints):
            self.calls.append("read")
            return "other"

        def db_for_write(self, model, **hints):
            self.calls.append("write")
            return "other"

    collection = FakeCollection()
    aliases = install_client(monkeypatch, collection)
    router = BulkRouter()

    with override_settings(DATABASE_ROUTERS=[router]):
        routed = await Event.objects.abulk_create([Event(kind="routed")])

    assert router.calls == ["read", "write"]
    assert aliases == ["other"]
    assert routed[0]._state.db == "other"

    aliases.clear()
    router.calls.clear()
    with override_settings(DATABASE_ROUTERS=[router]):
        explicit = await Event.objects.using("default").abulk_create(
            [Event(kind="explicit")]
        )

    assert router.calls == []
    assert aliases == ["default"]
    assert explicit[0]._state.db == "default"


@pytest.mark.asyncio
async def test_abulk_create_failure_redacts_and_preserves_partition_state(
    monkeypatch,
) -> None:
    supplied_id = ObjectId()
    generated_id = ObjectId()
    duplicate = BulkWriteError(
        {
            "writeErrors": [
                {
                    "code": 11000,
                    "errmsg": (
                        "E11000 duplicate key error mongodb://user:secret@example.test"
                    ),
                }
            ]
        }
    )
    collection = FakeCollection(
        insert_errors=[None, None, duplicate],
        inserted_id_batches=[[supplied_id], [generated_id]],
    )
    aliases = install_client(monkeypatch, collection)
    supplied = Event(id=supplied_id, kind="supplied")
    generated = [Event(kind="first"), Event(kind="duplicate")]

    with pytest.raises(IntegrityError, match="async insert failed") as error:
        await Event.objects.abulk_create(
            [generated[0], supplied, generated[1]],
            batch_size=1,
        )

    assert "secret" not in str(error.value)
    assert aliases == ["default"]
    assert len(collection.insert_many_calls) == 3
    assert (supplied._state.adding, supplied._state.db) == (False, "default")
    generated_state = [
        (event.pk, event._state.adding, event._state.db) for event in generated
    ]
    assert generated_state == [
        (generated_id, False, "default"),
        (None, True, None),
    ]


@pytest.mark.asyncio
async def test_abulk_create_cancellation_retains_completed_batch_state(
    monkeypatch,
) -> None:
    first_id = ObjectId()
    second_started = asyncio.Event()

    class BlockingSecondBatchCollection(FakeCollection):
        async def insert_many(self, documents, **kwargs):
            documents = list(documents)
            self.insert_many_calls.append((documents, kwargs))
            if len(self.insert_many_calls) == 1:
                return FakeInsertResult([first_id])
            second_started.set()
            await asyncio.Event().wait()
            raise AssertionError("cancelled batch resumed")

    collection = BlockingSecondBatchCollection()
    install_client(monkeypatch, collection)
    events = [
        Event(kind="first"),
        Event(kind="second"),
        Event(kind="third"),
    ]

    task = asyncio.create_task(Event.objects.abulk_create(events, batch_size=1))
    await second_started.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert len(collection.insert_many_calls) == 2
    assert [(event.pk, event._state.adding, event._state.db) for event in events] == [
        (first_id, False, "default"),
        (None, True, None),
        (None, True, None),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("driver_error", "expected_error"),
    [
        (
            OperationFailure("mongodb://user:secret@example.test"),
            DatabaseError,
        ),
        (
            BulkWriteError(
                {
                    "writeErrors": [
                        {
                            "code": 121,
                            "errmsg": "mongodb://user:secret@example.test",
                        }
                    ]
                }
            ),
            DatabaseError,
        ),
        (asyncio.CancelledError(), asyncio.CancelledError),
    ],
)
async def test_abulk_create_driver_failure_and_cancellation_close_client(
    monkeypatch,
    driver_error,
    expected_error,
) -> None:
    collection = FakeCollection(error=driver_error)
    lifecycle: list[str] = []

    @asynccontextmanager
    async def fake_client_for(alias):
        lifecycle.append(f"enter:{alias}")
        try:
            yield FakeClient(collection)
        finally:
            lifecycle.append(f"exit:{alias}")

    monkeypatch.setattr(async_queryset, "client_for", fake_client_for)
    event = Event(kind="failed")

    with pytest.raises(expected_error) as error:
        await Event.objects.abulk_create([event])

    assert "secret" not in str(error.value)
    if isinstance(error.value, DatabaseError):
        assert error.value.__suppress_context__ is True
    assert lifecycle == ["enter:default", "exit:default"]
    assert (event.pk, event._state.adding, event._state.db) == (None, True, None)


@pytest.mark.asyncio
async def test_abulk_create_groups_order_lookup_natively_in_one_query(
    monkeypatch,
) -> None:
    if not hasattr(django_query.QuerySet, "_handle_order_with_respect_to"):
        pytest.skip("Django 5.2 does not assign bulk order_with_respect_to values")

    first_account_id = ObjectId()
    second_account_id = ObjectId()
    account_column = SaveOrderedItem._meta.get_field("account").column
    order_column = SaveOrderedItem._meta.get_field("_order").column
    collection = FakeCollection(
        document_batches=[
            [
                {
                    account_column: first_account_id,
                    "_order__max": 5,
                }
            ],
        ]
    )
    install_client(monkeypatch, collection)

    def fail_sync_connection(*args, **kwargs):
        raise AssertionError("bulk order lookup opened the synchronous driver")

    monkeypatch.setattr(
        connections["default"],
        "ensure_connection",
        fail_sync_connection,
    )
    first = SaveOrderedItem(account_id=first_account_id, label="first")
    explicit = SaveOrderedItem(account_id=first_account_id, label="explicit")
    explicit._order = 50
    second = SaveOrderedItem(account_id=second_account_id, label="second")
    third = SaveOrderedItem(account_id=first_account_id, label="third")

    await SaveOrderedItem.objects.abulk_create(
        [first, explicit, second, third],
    )

    assert [first._order, explicit._order, second._order, third._order] == [
        5,
        50,
        0,
        6,
    ]
    assert len(collection.aggregate_calls) == 1
    assert "$group" in collection.aggregate_calls[0][0][1]
    inserted = collection.insert_many_calls[0][0]
    assert [document[order_column] for document in inserted] == [5, 50, 0, 6]


@pytest.mark.asyncio
async def test_abulk_update_preserves_validation_order_and_empty_short_circuit(
    monkeypatch,
) -> None:
    class FailBulkValidationRouter:
        def db_for_write(self, model, **hints):
            raise AssertionError("bulk validation routed before rejecting the field")

    collection = FakeCollection()
    aliases = install_client(monkeypatch, collection)

    for batch_size in (0, -1):
        with pytest.raises(ValueError, match="Batch size must be a positive integer"):
            await Event.objects.abulk_update(
                [Event(id=ObjectId(), kind="invalid")],
                ["kind"],
                batch_size=batch_size,
            )
    with pytest.raises(ValueError, match="Field names must be given"):
        await Event.objects.abulk_update([], [])
    with pytest.raises(ValueError, match="primary key set"):
        await Event.objects.abulk_update([Event(kind="missing-pk")], ["kind"])
    with pytest.raises(FieldDoesNotExist, match="missing"):
        await Event.objects.abulk_update(
            [Event(id=ObjectId(), kind="invalid")],
            ["missing"],
        )
    with pytest.raises(ValueError, match="concrete fields"):
        await SaveAccount.objects.abulk_update(
            [SaveAccount(id=ObjectId(), name="invalid")],
            ["profile"],
        )
    with (
        override_settings(DATABASE_ROUTERS=[FailBulkValidationRouter()]),
        pytest.raises(
            ValueError,
            match="bulk_update\\(\\) can only be used with concrete fields\\.",
        ),
    ):
        await BulkEntry.objects.abulk_update(
            [BulkEntry(id=ObjectId())],
            ["tags"],
        )
    with pytest.raises(ValueError, match="primary key fields"):
        await Event.objects.abulk_update(
            [Event(id=ObjectId(), kind="invalid")],
            ["id"],
        )
    child_id = ObjectId()
    child = WriteChild(
        id=child_id,
        writeparent_ptr_id=child_id,
        kind="parent",
        detail="child",
    )
    with pytest.raises(ValueError, match="primary key fields"):
        await WriteChild.objects.abulk_update([child], ["writeparent_ptr"])
    with pytest.raises(ValueError, match="primary key fields"):
        await WriteChild.objects.abulk_update([child], ["id"])

    assert await Event.objects.abulk_update([], ["kind"]) == 0
    assert aliases == []
    assert collection.update_many_calls == []


@pytest.mark.asyncio
async def test_abulk_update_batches_case_updates_with_one_client(
    monkeypatch,
) -> None:
    ids = [ObjectId(), ObjectId(), ObjectId()]
    collection = FakeCollection(matched_counts=[2, 1])
    aliases = install_client(monkeypatch, collection)
    events = [
        Event(id=ids[0], kind="first"),
        Event(id=ids[1], kind="second"),
        Event(id=ids[2], kind="third"),
    ]

    matched = await Event.objects.abulk_update(
        events,
        ["kind"],
        batch_size=2,
    )

    assert matched == 3
    assert aliases == ["default"]
    assert [call[0] for call in collection.update_many_calls] == [
        {"_id": {"$in": tuple(ids[:2])}},
        {"_id": {"$in": (ids[2],)}},
    ]
    first_update = collection.update_many_calls[0][1][0]["$set"]["kind"]
    assert first_update["$switch"]["branches"][0]["then"] == {"$literal": "first"}
    assert first_update["$switch"]["branches"][1]["then"] == {"$literal": "second"}


@pytest.mark.asyncio
async def test_abulk_update_compiles_expressions_and_duplicate_pk_batches(
    monkeypatch,
) -> None:
    duplicate_id = ObjectId()
    expression = Event(id=duplicate_id, kind=F("kind"))
    replacement = Event(id=duplicate_id, kind="replacement")
    same_batch_collection = FakeCollection(matched_counts=[1])
    install_client(monkeypatch, same_batch_collection)

    same_batch = await Event.objects.abulk_update(
        [expression, replacement],
        ["kind"],
    )

    assert same_batch == 1
    update = same_batch_collection.update_many_calls[0][1][0]["$set"]["kind"]
    assert update["$switch"]["branches"][0]["then"] == "$kind"
    assert update["$switch"]["branches"][1]["then"] == {"$literal": "replacement"}

    split_collection = FakeCollection(matched_counts=[1, 1])
    install_client(monkeypatch, split_collection)
    split = await Event.objects.abulk_update(
        [expression, replacement],
        ["kind"],
        batch_size=1,
    )

    assert split == 2
    assert len(split_collection.update_many_calls) == 2


@pytest.mark.asyncio
async def test_abulk_update_checks_relations_without_save_hooks_or_signals(
    monkeypatch,
) -> None:
    aliases = install_client(monkeypatch, FakeCollection())
    unsaved = SaveProfile(
        id=ObjectId(),
        account=SaveAccount(name="unsaved"),
    )
    with pytest.raises(ValueError, match="unsaved related object"):
        await SaveProfile.objects.abulk_update([unsaved], ["account"])
    assert aliases == []

    collection = FakeCollection(matched_count=1)
    install_client(monkeypatch, collection)
    signal_calls: list[str] = []

    def fail_save(*args, **kwargs):
        raise AssertionError("bulk_update called model save()")

    async def fail_asave(*args, **kwargs):
        raise AssertionError("bulk_update called model asave()")

    def receive_signal(**kwargs):
        signal_calls.append("save")

    monkeypatch.setattr(SaveLifecycleEvent, "save", fail_save)
    monkeypatch.setattr(SaveLifecycleEvent, "asave", fail_asave)
    pre_save.connect(
        receive_signal,
        sender=SaveLifecycleEvent,
        weak=False,
        dispatch_uid="asyncquire-bulk-update-pre",
    )
    post_save.connect(
        receive_signal,
        sender=SaveLifecycleEvent,
        weak=False,
        dispatch_uid="asyncquire-bulk-update-post",
    )
    event = SaveLifecycleEvent(
        id=ObjectId(),
        kind="updated",
        marker="unchanged",
    )
    try:
        await SaveLifecycleEvent.objects.abulk_update([event], ["marker"])
    finally:
        pre_save.disconnect(
            sender=SaveLifecycleEvent,
            dispatch_uid="asyncquire-bulk-update-pre",
        )
        post_save.disconnect(
            sender=SaveLifecycleEvent,
            dispatch_uid="asyncquire-bulk-update-post",
        )

    assert signal_calls == []
    assert not hasattr(event, "hook_pre_save_calls")
    assert not hasattr(event, "hook_db_prep_calls")


@pytest.mark.asyncio
async def test_abulk_update_routes_once_and_explicit_using_wins(
    monkeypatch,
) -> None:
    collection = FakeCollection(matched_count=1)
    aliases = install_client(monkeypatch, collection)
    event = Event(id=ObjectId(), kind="routed")

    with override_settings(DATABASE_ROUTERS=[OtherWriteRouter()]):
        await Event.objects.abulk_update([event], ["kind"])

    assert aliases == ["other"]

    aliases.clear()
    with override_settings(DATABASE_ROUTERS=[OtherWriteRouter()]):
        await Event.objects.using("default").abulk_update([event], ["kind"])

    assert aliases == ["default"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("driver_error", "expected_error"),
    [
        (
            DuplicateKeyError("mongodb://user:secret@example.test"),
            IntegrityError,
        ),
        (
            OperationFailure("mongodb://user:secret@example.test"),
            DatabaseError,
        ),
        (
            BulkWriteError(
                {
                    "writeErrors": [
                        {
                            "code": 121,
                            "errmsg": "mongodb://user:secret@example.test",
                        }
                    ]
                }
            ),
            DatabaseError,
        ),
        (asyncio.CancelledError(), asyncio.CancelledError),
    ],
)
async def test_abulk_update_stops_after_driver_error_and_closes_client(
    monkeypatch,
    driver_error,
    expected_error,
) -> None:
    collection = FakeCollection(
        matched_counts=[1],
        update_errors=[None, driver_error],
    )
    lifecycle: list[str] = []

    @asynccontextmanager
    async def fake_client_for(alias):
        lifecycle.append(f"enter:{alias}")
        try:
            yield FakeClient(collection)
        finally:
            lifecycle.append(f"exit:{alias}")

    monkeypatch.setattr(async_queryset, "client_for", fake_client_for)
    events = [
        Event(id=ObjectId(), kind="first"),
        Event(id=ObjectId(), kind="failed"),
        Event(id=ObjectId(), kind="never"),
    ]

    with pytest.raises(expected_error) as error:
        await Event.objects.abulk_update(events, ["kind"], batch_size=1)

    assert "secret" not in str(error.value)
    if isinstance(error.value, DatabaseError):
        assert error.value.__suppress_context__ is True
    assert len(collection.update_many_calls) == 2
    assert lifecycle == ["enter:default", "exit:default"]


@pytest.mark.asyncio
async def test_acreate_save_validates_reverse_relations_and_model_adoption(
    monkeypatch,
) -> None:
    def fail_sync_to_async(*args, **kwargs):
        raise AssertionError("manager-only create used Django's thread bridge")

    monkeypatch.setattr(django_query, "sync_to_async", fail_sync_to_async)

    with pytest.raises(ValueError, match="fields do not exist"):
        await SaveAccount.objects.acreate(
            name="account",
            profile=SaveProfile(),
        )

    with pytest.raises(TypeError, match="AsyncMongoModel"):
        await WriteParent.objects.acreate(kind="plain")


@pytest.mark.asyncio
async def test_asave_generated_object_id_is_confirmed_after_native_insert(
    monkeypatch,
) -> None:
    collection = FakeCollection()
    aliases, lifecycle = install_save_client(monkeypatch, collection)
    event = Event(kind="deploy")

    await event.asave(force_insert=True)

    assert isinstance(event.pk, ObjectId)
    assert event._state.adding is False
    assert event._state.db == "default"
    assert aliases == ["default"]
    assert lifecycle == ["enter", "exit"]
    assert collection.insert_many_calls == [([{"kind": "deploy"}], {})]


@pytest.mark.asyncio
async def test_asave_confirms_state_before_client_close_failure(
    monkeypatch,
) -> None:
    inserted_id = ObjectId()
    collection = FakeCollection(inserted_id_batches=[[inserted_id]])
    post_save_calls = 0

    @asynccontextmanager
    async def failing_client_for(alias):
        try:
            yield FakeClient(collection)
        finally:
            raise DatabaseError("client close failed")

    monkeypatch.setattr(async_models, "client_for", failing_client_for)
    event = Event(kind="deploy")

    async def receive_post_save(**kwargs):
        nonlocal post_save_calls
        post_save_calls += 1

    post_save.connect(
        receive_post_save,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-close-post",
    )
    try:
        with pytest.raises(DatabaseError, match="client close failed"):
            await event.asave(force_insert=True)
    finally:
        post_save.disconnect(sender=Event, dispatch_uid="asyncquire-close-post")

    assert event.pk == inserted_id
    assert event._state.adding is False
    assert event._state.db == "default"
    assert post_save_calls == 1


@pytest.mark.asyncio
async def test_asave_supplied_object_id_is_preserved_in_force_insert(
    monkeypatch,
) -> None:
    event_id = ObjectId()
    collection = FakeCollection()
    install_save_client(monkeypatch, collection)
    event = Event(id=event_id, kind="deploy")

    await event.asave(force_insert=True)

    assert event.pk == event_id
    assert collection.update_one_calls == []
    assert collection.update_many_calls == []
    assert collection.insert_many_calls == [([{"_id": event_id, "kind": "deploy"}], {})]


@pytest.mark.asyncio
async def test_asave_existing_object_updates_without_insert(monkeypatch) -> None:
    event_id = ObjectId()
    collection = FakeCollection(matched_count=1)
    install_save_client(monkeypatch, collection)
    event = Event(id=event_id, kind="done")
    event._state.adding = False
    event._state.db = "default"

    await event.asave()

    expected = (
        {"_id": event_id},
        [{"$set": {"kind": {"$literal": "done"}}}],
        {},
    )
    if hasattr(type(connections["default"]), "auto_encryption_opts"):
        assert collection.update_one_calls == [expected]
    else:
        assert collection.update_many_calls == [expected]
    assert collection.insert_many_calls == []
    assert event._state.adding is False
    assert event._state.db == "default"


@pytest.mark.asyncio
async def test_asave_zero_match_falls_back_to_insert_and_reports_created(
    monkeypatch,
) -> None:
    event_id = ObjectId()
    collection = FakeCollection(matched_count=0)
    install_save_client(monkeypatch, collection)
    event = Event(id=event_id, kind="created")
    event._state.adding = False
    event._state.db = "default"
    created_values: list[bool] = []

    async def receive_post_save(sender, instance, created, **kwargs):
        created_values.append(created)

    post_save.connect(
        receive_post_save,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-save-created",
    )
    try:
        await event.asave()
    finally:
        post_save.disconnect(
            sender=Event,
            dispatch_uid="asyncquire-save-created",
        )

    assert collection.insert_many_calls == [
        ([{"_id": event_id, "kind": "created"}], {})
    ]
    assert created_values == [True]


@pytest.mark.asyncio
async def test_asave_update_fields_filters_fields_and_validates_names(
    monkeypatch,
) -> None:
    event_id = ObjectId()
    collection = FakeCollection(matched_count=1)
    install_save_client(monkeypatch, collection)
    event = SaveLifecycleEvent(
        id=event_id,
        kind="changed",
        marker="unchanged",
    )
    event._state.adding = False
    event._state.db = "default"

    await event.asave(update_fields={"kind"})

    calls = collection.update_one_calls or collection.update_many_calls
    assert calls == [
        (
            {"_id": event_id},
            [{"$set": {"kind": {"$literal": "changed"}}}],
            {},
        )
    ]
    assert "updated_at" not in calls[0][1][0]["$set"]

    with pytest.raises(ValueError, match="primary keys"):
        await event.asave(update_fields={"id"})
    with pytest.raises(ValueError, match="do not exist"):
        await event.asave(update_fields={"missing"})

    relation_collection = FakeCollection(matched_count=1)
    install_save_client(monkeypatch, relation_collection)
    profile = SaveProfile(
        id=ObjectId(),
        account_id=ObjectId(),
    )
    profile._state.adding = False
    profile._state.db = "default"

    await profile.asave(update_fields={"account_id"})

    relation_calls = (
        relation_collection.update_one_calls or relation_collection.update_many_calls
    )
    account_field = SaveProfile._meta.get_field("account")
    assert account_field.column in relation_calls[0][1][0]["$set"]


@pytest.mark.asyncio
async def test_asave_empty_update_fields_is_signal_and_io_free(
    monkeypatch,
) -> None:
    event = Event(id=ObjectId(), kind="unchanged")
    event._state.adding = False
    event._state.db = "default"
    signal_calls: list[str] = []

    @asynccontextmanager
    async def fail_client_for(alias):
        raise AssertionError("empty update_fields opened a client")
        yield

    async def receive_pre_save(**kwargs):
        signal_calls.append("pre")

    async def receive_post_save(**kwargs):
        signal_calls.append("post")

    monkeypatch.setattr(async_models, "client_for", fail_client_for, raising=False)
    pre_save.connect(
        receive_pre_save,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-empty-pre",
    )
    post_save.connect(
        receive_post_save,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-empty-post",
    )
    try:
        result = await event.asave(update_fields=[])
    finally:
        pre_save.disconnect(sender=Event, dispatch_uid="asyncquire-empty-pre")
        post_save.disconnect(sender=Event, dispatch_uid="asyncquire-empty-post")

    assert result is None
    assert signal_calls == []
    assert event._state.adding is False
    assert event._state.db == "default"


@pytest.mark.asyncio
async def test_asave_force_flags_keep_django_validation_and_failures(
    monkeypatch,
) -> None:
    collection = FakeCollection(matched_count=0)
    install_save_client(monkeypatch, collection)
    event = Event(id=ObjectId(), kind="deploy")
    event._state.adding = False
    event._state.db = "default"

    with pytest.raises(ValueError, match="Cannot force both insert and updating"):
        await event.asave(force_insert=True, force_update=True)

    with pytest.raises(TypeError, match="force_insert must be a bool or tuple"):
        await event.asave(force_insert="yes")

    with pytest.raises(TypeError, match="must be a base"):
        await event.asave(force_insert=(SaveAccount,))

    not_updated = getattr(Event, "NotUpdated", DatabaseError)
    with pytest.raises(not_updated, match="Forced update did not affect any rows"):
        await event.asave(force_update=True)
    with pytest.raises(
        not_updated,
        match="Save with update_fields did not affect any rows",
    ):
        await event.asave(update_fields={"kind"})

    without_pk = Event(kind="deploy")
    with pytest.raises(ValueError, match="no primary key"):
        await without_pk.asave(force_update=True)


@pytest.mark.asyncio
async def test_asave_uses_official_insert_field_hooks_once_per_upstream_phase(
    monkeypatch,
) -> None:
    collection = FakeCollection()
    install_save_client(monkeypatch, collection)
    event = SaveLifecycleEvent()

    await event.asave(force_insert=True)

    document = collection.insert_many_calls[0][0][0]
    assert document["kind"] == "draft"
    assert document["marker"] == "ready"
    connection = connections["default"]
    assert document["created_at"] == SaveLifecycleEvent._meta.get_field(
        "created_at"
    ).get_db_prep_save(event.created_at, connection)
    assert document["updated_at"] == SaveLifecycleEvent._meta.get_field(
        "updated_at"
    ).get_db_prep_save(event.updated_at, connection)
    expected_pre_save_calls = (
        2 if hasattr(models.Model, "_assign_returned_values") else 1
    )
    assert event.hook_pre_save_calls == expected_pre_save_calls
    assert event.hook_db_prep_calls == 1


@pytest.mark.asyncio
async def test_asave_async_signals_mutate_before_write_and_follow_state_order(
    monkeypatch,
) -> None:
    collection = FakeCollection()
    _, lifecycle = install_save_client(monkeypatch, collection)
    event = Event(kind="before")
    observed: list[tuple[str, object]] = []
    sync_calls: list[str] = []

    async def receive_pre_save(sender, instance, using, update_fields, **kwargs):
        observed.append(("pre", (sender, using, update_fields)))
        instance.kind = "after"

    async def receive_post_save(sender, instance, created, using, **kwargs):
        observed.append(
            (
                "post",
                (
                    sender,
                    created,
                    using,
                    instance._state.adding,
                    instance._state.db,
                    list(lifecycle),
                ),
            )
        )

    def receive_sync_pre_save(**kwargs):
        sync_calls.append("pre")

    pre_save.connect(
        receive_pre_save,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-order-pre",
    )
    post_save.connect(
        receive_post_save,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-order-post",
    )
    pre_save.connect(
        receive_sync_pre_save,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-order-sync-pre",
    )
    try:
        await event.asave(force_insert=True)
    finally:
        pre_save.disconnect(sender=Event, dispatch_uid="asyncquire-order-pre")
        post_save.disconnect(sender=Event, dispatch_uid="asyncquire-order-post")
        pre_save.disconnect(
            sender=Event,
            dispatch_uid="asyncquire-order-sync-pre",
        )

    assert collection.insert_many_calls[0][0] == [{"kind": "after"}]
    assert observed == [
        ("pre", (Event, "default", None)),
        ("post", (Event, True, "default", False, "default", ["enter"])),
    ]
    assert lifecycle == ["enter", "exit"]
    assert sync_calls == ["pre"]


@pytest.mark.asyncio
async def test_asave_proxy_uses_proxy_signal_sender_and_concrete_collection(
    monkeypatch,
) -> None:
    collection = FakeCollection()
    install_save_client(monkeypatch, collection)
    instance = SaveEventProxy(kind="proxy")
    senders: list[type[models.Model]] = []

    async def receive_post_save(sender, **kwargs):
        senders.append(sender)

    post_save.connect(
        receive_post_save,
        sender=SaveEventProxy,
        weak=False,
        dispatch_uid="asyncquire-proxy-post",
    )
    try:
        await instance.asave(force_insert=True)
    finally:
        post_save.disconnect(
            sender=SaveEventProxy,
            dispatch_uid="asyncquire-proxy-post",
        )

    assert senders == [SaveEventProxy]
    assert collection.insert_many_calls == [([{"kind": "proxy"}], {})]


@pytest.mark.asyncio
async def test_asave_signal_failures_preserve_confirmed_state_only(
    monkeypatch,
) -> None:
    pre_collection = FakeCollection()
    pre_aliases, pre_lifecycle = install_save_client(monkeypatch, pre_collection)
    before = Event(kind="before")

    async def fail_pre_save(**kwargs):
        raise RuntimeError("pre failed")

    pre_save.connect(
        fail_pre_save,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-fail-pre",
    )
    try:
        with pytest.raises(RuntimeError, match="pre failed"):
            await before.asave(force_insert=True)
    finally:
        pre_save.disconnect(sender=Event, dispatch_uid="asyncquire-fail-pre")

    assert pre_aliases == []
    assert pre_lifecycle == []
    assert pre_collection.insert_many_calls == []
    assert before.pk is None
    assert before._state.adding is True
    assert before._state.db is None

    post_collection = FakeCollection()
    post_lifecycle: list[str] = []

    @asynccontextmanager
    async def close_failing_client_for(alias):
        post_lifecycle.append("enter")
        try:
            yield FakeClient(post_collection)
        except BaseException:
            post_lifecycle.append("exit")
            raise
        else:
            post_lifecycle.append("exit")
            raise DatabaseError("client close failed")

    monkeypatch.setattr(async_models, "client_for", close_failing_client_for)
    after = Event(kind="after")

    async def fail_post_save(**kwargs):
        raise RuntimeError("post failed")

    post_save.connect(
        fail_post_save,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-fail-post",
    )
    try:
        with pytest.raises(RuntimeError, match="post failed"):
            await after.asave(force_insert=True)
    finally:
        post_save.disconnect(sender=Event, dispatch_uid="asyncquire-fail-post")

    assert post_lifecycle == ["enter", "exit"]
    assert post_collection.insert_many_calls
    assert isinstance(after.pk, ObjectId)
    assert after._state.adding is False
    assert after._state.db == "default"


class SaveRouter:
    def __init__(self) -> None:
        self.calls: list[tuple[type[models.Model], models.Model | None]] = []

    def db_for_write(self, model, **hints):
        self.calls.append((model, hints.get("instance")))
        return "other"


@pytest.mark.asyncio
async def test_asave_router_and_explicit_alias_resolve_once_before_client(
    monkeypatch,
) -> None:
    collection = FakeCollection()
    aliases, _ = install_save_client(monkeypatch, collection)
    router = SaveRouter()
    routed = Event(kind="routed")

    with override_settings(DATABASE_ROUTERS=[router]):
        await routed.asave(force_insert=True)

    assert router.calls == [(Event, routed)]
    assert aliases == ["other"]
    assert routed._state.db == "other"

    explicit = Event(kind="explicit")
    router.calls.clear()
    aliases.clear()
    with override_settings(DATABASE_ROUTERS=[router]):
        await explicit.asave(force_insert=True, using="default")

    assert router.calls == []
    assert aliases == ["default"]
    assert explicit._state.db == "default"

    router.calls.clear()
    aliases.clear()
    with override_settings(DATABASE_ROUTERS=[router]):
        created = await Event.objects.acreate(kind="queryset")

    assert router.calls == [(Event, None)]
    assert aliases == ["other"]
    assert created._state.db == "other"


@pytest.mark.asyncio
async def test_asave_parents_share_one_client_and_propagate_generated_pk(
    monkeypatch,
) -> None:
    parent_collection = FakeCollection()
    child_collection = FakeCollection()
    operations: list[str] = []
    parent_insert = parent_collection.insert_many
    child_insert = child_collection.insert_many

    async def record_parent(*args, **kwargs):
        operations.append("parent")
        return await parent_insert(*args, **kwargs)

    async def record_child(*args, **kwargs):
        operations.append("child")
        return await child_insert(*args, **kwargs)

    monkeypatch.setattr(parent_collection, "insert_many", record_parent)
    monkeypatch.setattr(child_collection, "insert_many", record_child)
    aliases, lifecycle = install_save_client(
        monkeypatch,
        {
            SaveParent._meta.db_table: parent_collection,
            SaveChild._meta.db_table: child_collection,
        },
    )
    child = SaveChild(title="parent", detail="child")

    await child.asave(force_insert=(SaveParent,))

    assert operations == ["parent", "child"]
    assert aliases == ["default"]
    assert lifecycle == ["enter", "exit"]
    assert isinstance(child.pk, ObjectId)
    assert child.saveparent_ptr_id == child.pk
    assert child._state.adding is False
    assert child._state.db == "default"


@pytest.mark.asyncio
async def test_asave_pk_only_model_uses_native_existence_read(monkeypatch) -> None:
    object_id = ObjectId()
    collection = FakeCollection(documents=[{"_id": object_id}])
    install_save_client(monkeypatch, collection)
    instance = SaveOnlyId(id=object_id)
    instance._state.adding = False
    instance._state.db = "default"

    await instance.asave()

    assert len(collection.aggregate_calls) == 1
    assert collection.cursor.close_calls == 1
    assert collection.update_one_calls == []
    assert collection.update_many_calls == []
    assert collection.insert_many_calls == []


@pytest.mark.asyncio
async def test_asave_select_on_save_uses_native_before_and_after_reads(
    monkeypatch,
) -> None:
    object_id = ObjectId()
    document = {"_id": object_id, "kind": "before"}
    collection = FakeCollection(
        matched_count=0,
        document_batches=[[document], [document]],
    )
    install_save_client(monkeypatch, collection)
    instance = SaveSelectEvent(id=object_id, kind="after")
    instance._state.adding = False
    instance._state.db = "default"

    await instance.asave()

    assert len(collection.aggregate_calls) == 2
    assert all(cursor.close_calls == 1 for cursor in collection.cursors[1:])
    assert len(collection.update_one_calls or collection.update_many_calls) == 1
    assert collection.insert_many_calls == []


@pytest.mark.asyncio
async def test_asave_order_with_respect_to_uses_native_order_read(
    monkeypatch,
) -> None:
    account_id = ObjectId()
    prior_id = ObjectId()
    account_column = SaveOrderedItem._meta.get_field("account").column
    order_column = SaveOrderedItem._meta.get_field("_order").column
    prior = {
        "_id": prior_id,
        account_column: account_id,
        "label": "prior",
        order_column: 4,
    }
    collection = FakeCollection(document_batches=[[prior]])
    install_save_client(monkeypatch, collection)
    instance = SaveOrderedItem(account_id=account_id, label="next")

    await instance.asave(force_insert=True)

    assert instance._order == 5
    assert len(collection.aggregate_calls) == 1
    assert collection.insert_many_calls[0][0][0][order_column] == 5


@pytest.mark.asyncio
async def test_asave_deferred_same_database_updates_only_loaded_fields(
    monkeypatch,
) -> None:
    object_id = ObjectId()
    instance = SaveLifecycleEvent.from_db(
        "default",
        ["id", "kind"],
        [object_id, "loaded"],
    )
    collection = FakeCollection(matched_count=1)
    install_save_client(monkeypatch, collection)

    await instance.asave()

    calls = collection.update_one_calls or collection.update_many_calls
    assert calls[0][1] == [{"$set": {"kind": {"$literal": "loaded"}}}]


class DeferredSaveRouter:
    def __init__(self) -> None:
        self.read_calls: list[tuple[type[models.Model], models.Model]] = []
        self.write_calls: list[tuple[type[models.Model], models.Model]] = []

    def db_for_read(self, model, **hints):
        self.read_calls.append((model, hints["instance"]))
        return "default"

    def db_for_write(self, model, **hints):
        self.write_calls.append((model, hints["instance"]))
        return "other"


@pytest.mark.asyncio
async def test_asave_cross_database_deferred_fields_load_natively_after_signal(
    monkeypatch,
) -> None:
    original_deferred_get = DeferredAttribute.__get__

    def fail_missing_deferred(self, instance, cls=None):
        if instance is not None and self.field.attname not in instance.__dict__:
            raise AssertionError("native save entered DeferredAttribute loading")
        return original_deferred_get(self, instance, cls)

    def fail_refresh_from_db(*args, **kwargs):
        raise AssertionError("native save called synchronous refresh_from_db")

    def fail_sync_to_async(*args, **kwargs):
        raise AssertionError("native save used Django's thread bridge")

    monkeypatch.setattr(DeferredAttribute, "__get__", fail_missing_deferred)
    monkeypatch.setattr(
        SaveDeferredEvent,
        "refresh_from_db",
        fail_refresh_from_db,
    )
    monkeypatch.setattr(django_model_base, "sync_to_async", fail_sync_to_async)

    object_id = ObjectId()
    instance = SaveDeferredEvent.from_db(
        "default",
        ["id", "loaded"],
        [object_id, "loaded"],
    )
    source = FakeCollection(
        documents=[
            {
                "_id": object_id,
                "source_value": "source",
            }
        ]
    )
    destination = FakeCollection(matched_count=1)
    lifecycle = install_save_clients(
        monkeypatch,
        {
            "default": FakeClient(source),
            "other": FakeClient(destination),
        },
    )
    router = DeferredSaveRouter()
    signal_aliases: list[str] = []

    async def mutate_deferred_field(instance, using, **kwargs):
        signal_aliases.append(using)
        instance.signal_value = "signal"

    pre_save.connect(
        mutate_deferred_field,
        sender=SaveDeferredEvent,
        weak=False,
        dispatch_uid="asyncquire-cross-db-deferred",
    )
    try:
        with override_settings(DATABASE_ROUTERS=[router]):
            await instance.asave()
    finally:
        pre_save.disconnect(
            sender=SaveDeferredEvent,
            dispatch_uid="asyncquire-cross-db-deferred",
        )

    assert router.write_calls == [(SaveDeferredEvent, instance)]
    assert router.read_calls == [(SaveDeferredEvent, instance)]
    assert signal_aliases == ["other"]
    assert lifecycle == [
        ("enter", "default"),
        ("exit", "default"),
        ("enter", "other"),
        ("exit", "other"),
    ]
    assert len(source.aggregate_calls) == 1
    assert source.cursor.close_calls == 1
    calls = destination.update_one_calls or destination.update_many_calls
    assert calls[0][1] == [
        {
            "$set": {
                "loaded": {"$literal": "loaded"},
                "source_value": {"$literal": "source"},
                "signal_value": {"$literal": "signal"},
            }
        }
    ]
    assert destination.insert_many_calls == []
    assert instance._state.adding is False
    assert instance._state.db == "other"


@pytest.mark.asyncio
async def test_asave_update_returning_state_matches_installed_django_line(
    monkeypatch,
) -> None:
    instance = Event(id=ObjectId(), kind=F("kind"))
    instance._state.adding = False
    instance._state.db = "default"
    collection = FakeCollection(matched_count=1)
    install_save_client(monkeypatch, collection)

    await instance.asave()

    calls = collection.update_one_calls or collection.update_many_calls
    assert calls[0][1] == [{"$set": {"kind": "$kind"}}]
    if hasattr(models.Model, "_assign_returned_values"):
        assert "kind" not in instance.__dict__
    else:
        assert isinstance(instance.kind, F)


@pytest.mark.asyncio
async def test_asave_signature_matches_installed_django_line(monkeypatch) -> None:
    event = Event(kind="no-op")
    if hasattr(models.Model, "_parse_save_params"):
        warning = import_module("django.utils.deprecation").RemovedInDjango60Warning
        with pytest.warns(warning, match="positional arguments to asave"):
            await event.asave(False, False, None, [])
    else:
        with pytest.raises(TypeError, match="positional"):
            await event.asave(False, False, None, [])


@pytest.mark.asyncio
async def test_asave_redacts_driver_failures_and_preserves_cancellation(
    monkeypatch,
) -> None:
    duplicate = FakeCollection(
        error=DuplicateKeyError("mongodb://user:secret@example.test")
    )
    _, duplicate_lifecycle = install_save_client(monkeypatch, duplicate)
    duplicate_event = Event(kind="duplicate")

    with pytest.raises(IntegrityError, match="async insert failed") as error:
        await duplicate_event.asave(force_insert=True)

    assert "secret" not in str(error.value)
    assert duplicate_lifecycle == ["enter", "exit"]
    assert duplicate_event.pk is None
    assert duplicate_event._state.adding is True
    assert duplicate_event._state.db is None

    failed = FakeCollection(
        error=OperationFailure("mongodb://user:secret@example.test")
    )
    _, failed_lifecycle = install_save_client(monkeypatch, failed)
    failed_event = Event(kind="failed")

    with pytest.raises(DatabaseError, match="async insert failed") as error:
        await failed_event.asave(force_insert=True)

    assert "secret" not in str(error.value)
    assert failed_lifecycle == ["enter", "exit"]
    assert failed_event.pk is None
    assert failed_event._state.adding is True
    assert failed_event._state.db is None

    cancelled = FakeCollection(error=asyncio.CancelledError())
    _, cancelled_lifecycle = install_save_client(monkeypatch, cancelled)
    cancelled_event = Event(kind="cancelled")

    with pytest.raises(asyncio.CancelledError):
        await cancelled_event.asave(force_insert=True)

    assert cancelled_lifecycle == ["enter", "exit"]
    assert cancelled_event.pk is None
    assert cancelled_event._state.adding is True
    assert cancelled_event._state.db is None


@pytest.mark.asyncio
async def test_asave_custom_async_override_runs_without_sync_save_override(
    monkeypatch,
) -> None:
    async_collection = FakeCollection()
    install_save_client(monkeypatch, async_collection)
    async_event = SaveAsyncOverrideEvent(kind="async")

    await async_event.asave(force_insert=True)

    assert async_event.async_save_calls == 1

    sync_collection = FakeCollection()
    install_save_client(monkeypatch, sync_collection)
    sync_event = SaveSyncOverrideEvent(kind="sync")

    await sync_event.asave(force_insert=True)

    assert not hasattr(sync_event, "sync_save_calls")
    assert AsyncMongoModel.save is models.Model.save


@pytest.mark.asyncio
async def test_aupdate_literal_uses_native_pipeline_and_clears_cache(
    monkeypatch,
) -> None:
    collection = FakeCollection()
    aliases = install_client(monkeypatch, collection)

    def fail_sync_to_async(*args, **kwargs):
        raise AssertionError("native update used Django's thread bridge")

    async def fail_to_thread(*args, **kwargs):
        raise AssertionError("native update used asyncio.to_thread()")

    backend_prepare_calls: list[UpdateQuery] = []
    backend_execute_sql = SQLUpdateCompiler.execute_sql

    def record_backend_preparation(compiler, result_type):
        backend_prepare_calls.append(compiler.query)
        return backend_execute_sql(compiler, result_type)

    def fail_run_in_executor(*args, **kwargs):
        raise AssertionError("native update used an executor")

    monkeypatch.setattr(django_query, "sync_to_async", fail_sync_to_async)
    monkeypatch.setattr(asyncio, "to_thread", fail_to_thread)
    monkeypatch.setattr(
        type(asyncio.get_running_loop()),
        "run_in_executor",
        fail_run_in_executor,
    )
    monkeypatch.setattr(
        SQLUpdateCompiler,
        "execute_sql",
        record_backend_preparation,
    )
    queryset = Event.objects.filter(kind="pending")
    queryset._result_cache = [Event(kind="cached")]

    matched = await queryset.aupdate(kind="done")

    assert matched == 3
    assert backend_prepare_calls
    assert aliases == ["default"]
    assert collection.update_many_calls == [
        (
            {"kind": "pending"},
            [{"$set": {"kind": {"$literal": "done"}}}],
            {},
        )
    ]
    assert queryset._result_cache is None


@pytest.mark.asyncio
async def test_aupdate_clears_confirmed_cache_before_client_close_failure(
    monkeypatch,
) -> None:
    collection = FakeCollection(matched_count=1)

    @asynccontextmanager
    async def failing_client_for(alias):
        try:
            yield FakeClient(collection)
        finally:
            raise DatabaseError("client close failed")

    monkeypatch.setattr(async_queryset, "client_for", failing_client_for)
    queryset = Event.objects.filter(kind="pending")
    queryset._result_cache = [Event(kind="cached")]

    with pytest.raises(DatabaseError, match="client close failed"):
        await queryset.aupdate(kind="done")

    assert collection.update_many_calls
    assert queryset._result_cache is None


@pytest.mark.asyncio
async def test_aupdate_f_expression_uses_backend_expression_pipeline(
    monkeypatch,
) -> None:
    collection = FakeCollection(matched_count=2)
    install_client(monkeypatch, collection)

    matched = await Event.objects.filter(kind="pending").aupdate(kind=F("kind"))

    assert matched == 2
    assert collection.update_many_calls == [
        (
            {"kind": "pending"},
            [{"$set": {"kind": "$kind"}}],
            {},
        )
    ]


@pytest.mark.asyncio
async def test_aupdate_exact_object_id_uses_backend_line_write_method(
    monkeypatch,
) -> None:
    event_id = ObjectId()
    collection = FakeCollection(matched_count=1)
    install_client(monkeypatch, collection)

    matched = await Event.objects.filter(pk=event_id).aupdate(kind="done")

    assert matched == 1
    expected = (
        {"_id": event_id},
        [{"$set": {"kind": {"$literal": "done"}}}],
        {},
    )
    if hasattr(type(connections["default"]), "auto_encryption_opts"):
        assert collection.update_one_calls == [expected]
        assert collection.update_many_calls == []
    else:
        assert collection.update_many_calls == [expected]
        assert collection.update_one_calls == []


@pytest.mark.asyncio
async def test_aupdate_empty_match_skips_driver_call(monkeypatch) -> None:
    collection = FakeCollection()
    install_client(monkeypatch, collection)

    matched = await Event.objects.filter(pk__in=[]).aupdate(kind="done")

    assert matched == 0
    assert collection.update_one_calls == []
    assert collection.update_many_calls == []


class OtherWriteRouter:
    def db_for_write(self, model, **hints):
        if model is Event:
            return "other"
        return None


@pytest.mark.asyncio
async def test_aupdate_routes_for_write_before_resolving_database(
    monkeypatch,
) -> None:
    collection = FakeCollection()
    aliases = install_client(monkeypatch, collection)

    with override_settings(DATABASE_ROUTERS=[OtherWriteRouter()]):
        await Event.objects.filter(kind="pending").aupdate(kind="done")

    assert aliases == ["other"]


@pytest.mark.asyncio
async def test_aupdate_retains_sliced_and_combined_query_errors() -> None:
    with pytest.raises(TypeError, match="once a slice has been taken"):
        await Event.objects.all()[:1].aupdate(kind="done")

    combined = Event.objects.filter(kind="first").union(
        Event.objects.filter(kind="second")
    )
    with pytest.raises(NotSupportedError, match="union"):
        await combined.aupdate(kind="done")


@pytest.mark.asyncio
async def test_aupdate_retains_field_and_annotation_validation(
    monkeypatch,
) -> None:
    collection = FakeCollection()
    install_client(monkeypatch, collection)

    with pytest.raises(FieldDoesNotExist, match="no field named 'missing'"):
        await Event.objects.aupdate(missing="value")

    queryset = Event.objects.annotate(total=Count("id")).order_by("total")
    with pytest.raises(FieldError, match="ordering by an aggregate"):
        await queryset.aupdate(kind="done")


@pytest.mark.asyncio
async def test_aupdate_redacts_driver_errors(monkeypatch) -> None:
    collection = FakeCollection(
        error=OperationFailure("mongodb://user:secret@example.test")
    )
    install_client(monkeypatch, collection)

    with pytest.raises(DatabaseError, match="async update failed") as error:
        await Event.objects.filter(kind="pending").aupdate(kind="done")

    assert "secret" not in str(error.value)


@pytest.mark.asyncio
async def test_aupdate_retains_integrity_error_type_without_driver_details(
    monkeypatch,
) -> None:
    collection = FakeCollection(
        error=DuplicateKeyError("duplicate mongodb://user:secret@example.test")
    )
    install_client(monkeypatch, collection)

    with pytest.raises(IntegrityError, match="async update failed") as error:
        await Event.objects.filter(kind="pending").aupdate(kind="done")

    assert "secret" not in str(error.value)


@pytest.mark.asyncio
async def test_update_setup_delegates_non_related_planning_upstream() -> None:
    query = Event.objects.filter(kind="pending").query.chain(UpdateQuery)
    query.add_update_values({"kind": "done"})
    compiler = query.get_compiler(using="default")
    calls = []
    compiler.pre_sql_setup = lambda: calls.append(compiler.query)

    await async_compiler._apre_update_setup(
        compiler,
        FakeClient(FakeCollection()),
    )

    assert calls == [query]


@pytest.mark.asyncio
async def test_update_setup_retains_cross_collection_rejection_without_sync_io(
    monkeypatch,
) -> None:
    collection = FakeCollection(error=AssertionError("async driver was touched"))
    install_client(monkeypatch, collection)

    def fail_sync_connection(*args, **kwargs):
        raise AssertionError("update planning opened the synchronous driver")

    monkeypatch.setattr(
        connections["default"],
        "ensure_connection",
        fail_sync_connection,
    )

    with pytest.raises(
        NotSupportedError,
        match=(
            r"^Cannot use QuerySet\.update\(\) when querying across multiple "
            r"collections on MongoDB\.$"
        ),
    ):
        await WriteChild.objects.filter(kind="target").aupdate(detail="changed")

    assert collection.aggregate_calls == []
    assert collection.update_many_calls == []
    assert collection.update_one_calls == []


@pytest.mark.asyncio
async def test_aexecute_update_uses_first_nonempty_related_update_result() -> None:
    collection = FakeCollection(matched_count=4)
    primary = Event.objects.filter(kind="primary").query.chain(UpdateQuery)
    primary.add_update_values({})
    related = Event.objects.filter(kind="related").query.chain(UpdateQuery)
    related.add_update_values({"kind": "done"})
    primary.get_related_updates = lambda: [related]

    matched = await async_compiler.aexecute_update(
        primary,
        "default",
        FakeClient(collection),
    )

    assert matched == 4
    assert collection.update_many_calls == [
        (
            {"kind": "related"},
            [{"$set": {"kind": {"$literal": "done"}}}],
            {},
        )
    ]


@pytest.mark.asyncio
async def test_aupdate_mti_preselect_and_related_updates_are_driver_native(
    monkeypatch,
) -> None:
    event_id = ObjectId()
    child_pk_column = WriteChild._meta.pk.column
    child_collection = FakeCollection(
        matched_count=2,
        documents=[{child_pk_column: event_id}],
    )
    parent_collection = FakeCollection(matched_count=4)
    install_client(
        monkeypatch,
        {
            WriteChild._meta.db_table: child_collection,
            WriteParent._meta.db_table: parent_collection,
        },
    )

    def fail_sync_connection(*args, **kwargs):
        raise AssertionError("MTI update opened the synchronous driver")

    monkeypatch.setattr(
        connections["default"],
        "ensure_connection",
        fail_sync_connection,
    )

    matched = await WriteChild.objects.filter(detail="target").aupdate(
        detail="changed",
        kind="done",
    )

    assert matched == 2
    assert child_collection.aggregate_calls == [
        (
            [
                {"$match": {"detail": "target"}},
                {"$project": {child_pk_column: 1}},
            ],
            {},
        )
    ]
    assert child_collection.cursor.close_calls == 1
    assert child_collection.update_many_calls == [
        (
            {child_pk_column: {"$in": (event_id,)}},
            [{"$set": {"detail": {"$literal": "changed"}}}],
            {},
        )
    ]
    assert parent_collection.update_many_calls == [
        (
            {"_id": {"$in": (event_id,)}},
            [{"$set": {"kind": {"$literal": "done"}}}],
            {},
        )
    ]


@pytest.mark.asyncio
async def test_aexecute_update_keeps_queryable_encryption_update_shape(
    monkeypatch,
) -> None:
    connection = connections["default"]
    if not hasattr(type(connection), "auto_encryption_opts"):
        pytest.skip("backend line has no queryable-encryption update behavior")
    monkeypatch.setitem(
        connection.settings_dict["OPTIONS"],
        "auto_encryption_opts",
        object(),
    )
    collection = FakeCollection(matched_count=1)
    install_client(monkeypatch, collection)

    matched = await Event.objects.filter(pk=ObjectId()).aupdate(kind="done")

    assert matched == 1
    assert collection.update_one_calls[0][1] == {"$set": {"kind": "done"}}


@pytest.mark.asyncio
async def test_acreate_prepares_encrypted_field_without_sync_connection(
    monkeypatch,
) -> None:
    if EncryptedCharField is None:
        pytest.skip("backend line has no encrypted fields")
    connection = connections["default"]
    connection.__dict__.pop("auto_encryption_opts", None)
    monkeypatch.setitem(
        connection.settings_dict["OPTIONS"],
        "auto_encryption_opts",
        object(),
    )

    def fail_sync_connection() -> None:
        raise AssertionError("encrypted insert accessed the synchronous connection")

    monkeypatch.setattr(connection, "ensure_connection", fail_sync_connection)
    collection = FakeCollection()
    install_save_client(monkeypatch, collection)

    event = await EncryptedEvent.objects.acreate(secret="classified")

    assert event._state.adding is False
    assert event._state.db == "default"
    assert collection.insert_many_calls == [([{"secret": "classified"}], {})]


@pytest.mark.asyncio
async def test_acreate_retains_encrypted_field_configuration_validation(
    monkeypatch,
) -> None:
    if EncryptedCharField is None:
        pytest.skip("backend line has no encrypted fields")
    connection = connections["default"]
    connection.__dict__.pop("auto_encryption_opts", None)
    monkeypatch.delitem(
        connection.settings_dict["OPTIONS"],
        "auto_encryption_opts",
        raising=False,
    )

    def fail_sync_connection() -> None:
        raise AssertionError("encrypted insert accessed the synchronous connection")

    monkeypatch.setattr(connection, "ensure_connection", fail_sync_connection)
    collection = FakeCollection()
    install_save_client(monkeypatch, collection)

    with pytest.raises(
        ImproperlyConfigured,
        match="Cannot save encrypted field 'secret' in non-encrypted database",
    ):
        await EncryptedEvent.objects.acreate(secret="classified")

    assert collection.insert_many_calls == []


@pytest.mark.asyncio
async def test_aupdate_prepares_encrypted_field_without_sync_connection(
    monkeypatch,
) -> None:
    if EncryptedCharField is None:
        pytest.skip("backend line has no encrypted fields")
    connection = connections["default"]
    connection.__dict__.pop("auto_encryption_opts", None)
    monkeypatch.setitem(
        connection.settings_dict["OPTIONS"],
        "auto_encryption_opts",
        object(),
    )

    def fail_sync_connection() -> None:
        raise AssertionError("encrypted update accessed the synchronous connection")

    monkeypatch.setattr(connection, "ensure_connection", fail_sync_connection)
    collection = FakeCollection(matched_count=1)
    install_client(monkeypatch, collection)

    matched = await EncryptedEvent.objects.filter(pk=ObjectId()).aupdate(
        secret="classified"
    )

    assert matched == 1
    assert collection.update_one_calls[0][1] == {"$set": {"secret": "classified"}}


@pytest.mark.asyncio
async def test_aupdate_retains_encrypted_field_configuration_validation(
    monkeypatch,
) -> None:
    if EncryptedCharField is None:
        pytest.skip("backend line has no encrypted fields")
    connection = connections["default"]
    connection.__dict__.pop("auto_encryption_opts", None)
    monkeypatch.delitem(
        connection.settings_dict["OPTIONS"],
        "auto_encryption_opts",
        raising=False,
    )
    collection = FakeCollection()
    install_client(monkeypatch, collection)

    with pytest.raises(
        ImproperlyConfigured,
        match="Cannot save encrypted field 'secret' in non-encrypted database",
    ):
        await EncryptedEvent.objects.aupdate(secret="classified")

    assert collection.update_one_calls == []
    assert collection.update_many_calls == []


@pytest.mark.asyncio
async def test_aexecute_update_rejects_expression_with_queryable_encryption(
    monkeypatch,
) -> None:
    connection = connections["default"]
    if not hasattr(type(connection), "auto_encryption_opts"):
        pytest.skip("backend line has no queryable-encryption update behavior")
    monkeypatch.setitem(
        connection.settings_dict["OPTIONS"],
        "auto_encryption_opts",
        object(),
    )
    collection = FakeCollection()
    install_client(monkeypatch, collection)

    with pytest.raises(NotSupportedError, match="Queryable Encryption"):
        await Event.objects.aupdate(kind=F("kind"))

    assert collection.update_one_calls == []
    assert collection.update_many_calls == []


class HelperWriteRouter:
    def __init__(self) -> None:
        self.calls: list[str] = []

    def db_for_read(self, model, **hints):
        raise AssertionError("helper used read routing")

    def db_for_write(self, model, **hints):
        self.calls.append("write")
        if len(self.calls) > 1:
            raise AssertionError("helper resolved its write alias more than once")
        return "other"


@pytest.mark.asyncio
async def test_aget_or_create_existing_uses_write_alias_and_skips_defaults(
    monkeypatch,
) -> None:
    existing = Event(id=ObjectId(), kind="existing")
    aliases: list[str | None] = []
    default_calls = 0

    async def fake_aget(queryset, **kwargs):
        aliases.append(queryset._db)
        return existing

    async def fail_acreate(queryset, **kwargs):
        raise AssertionError("existing row entered the create branch")

    def default():
        nonlocal default_calls
        default_calls += 1
        return "unused"

    monkeypatch.setattr(async_queryset.AsyncMongoQuerySet, "aget", fake_aget)
    monkeypatch.setattr(async_queryset.AsyncMongoQuerySet, "acreate", fail_acreate)
    router = HelperWriteRouter()

    with override_settings(DATABASE_ROUTERS=[router]):
        result = await Event.objects.aget_or_create(
            defaults={"kind": default},
            pk=existing.pk,
        )

    assert result == (existing, False)
    assert aliases == ["other"]
    assert router.calls == ["write"]
    assert default_calls == 0


@pytest.mark.asyncio
async def test_aget_or_create_create_extracts_params_and_resolves_callables_once(
    monkeypatch,
) -> None:
    supplied_pk = ObjectId()
    created = Event(id=supplied_pk, kind="created")
    calls: list[str] = []
    create_calls: list[tuple[str | None, dict[str, object]]] = []

    async def fake_aget(queryset, **kwargs):
        raise Event.DoesNotExist

    async def fake_acreate(queryset, **kwargs):
        create_calls.append((queryset._db, kwargs))
        return created

    def pk_default():
        calls.append("pk")
        return supplied_pk

    def kind_default():
        calls.append("kind")
        return "created"

    monkeypatch.setattr(async_queryset.AsyncMongoQuerySet, "aget", fake_aget)
    monkeypatch.setattr(async_queryset.AsyncMongoQuerySet, "acreate", fake_acreate)

    result = await Event.objects.using("other").aget_or_create(
        pk=pk_default,
        kind="filter-value",
        kind__iexact="lookup-only",
        defaults={"kind": kind_default},
    )

    assert result == (created, True)
    assert calls == ["pk", "kind"]
    assert create_calls == [
        ("other", {"pk": supplied_pk, "kind": "created"}),
    ]


@pytest.mark.asyncio
async def test_aget_or_create_validates_defaults_only_after_miss(
    monkeypatch,
) -> None:
    existing = Event(id=ObjectId(), kind="existing")
    miss = False
    create_calls = 0

    async def fake_aget(queryset, **kwargs):
        if miss:
            raise Event.DoesNotExist
        return existing

    async def fail_acreate(queryset, **kwargs):
        nonlocal create_calls
        create_calls += 1
        raise AssertionError("invalid params reached create")

    monkeypatch.setattr(async_queryset.AsyncMongoQuerySet, "aget", fake_aget)
    monkeypatch.setattr(async_queryset.AsyncMongoQuerySet, "acreate", fail_acreate)

    assert await Event.objects.aget_or_create(
        defaults={"missing": "ignored"},
        pk=existing.pk,
    ) == (existing, False)

    miss = True
    with pytest.raises(FieldError) as exc_info:
        await Event.objects.aget_or_create(
            defaults={"missing": "invalid"},
            pk=existing.pk,
        )

    assert str(exc_info.value) == ("Invalid field name(s) for model Event: 'missing'.")
    assert create_calls == 0


@pytest.mark.asyncio
async def test_aget_or_create_retries_integrity_error_on_same_alias(
    monkeypatch,
) -> None:
    existing = Event(id=ObjectId(), kind="winner")
    aliases: list[str | None] = []

    async def fake_aget(queryset, **kwargs):
        aliases.append(queryset._db)
        if len(aliases) == 1:
            raise Event.DoesNotExist
        return existing

    async def fake_acreate(queryset, **kwargs):
        aliases.append(queryset._db)
        raise IntegrityError("duplicate")

    monkeypatch.setattr(async_queryset.AsyncMongoQuerySet, "aget", fake_aget)
    monkeypatch.setattr(async_queryset.AsyncMongoQuerySet, "acreate", fake_acreate)

    result = await Event.objects.using("other").aget_or_create(
        defaults={"kind": "loser"},
        pk=existing.pk,
    )

    assert result == (existing, False)
    assert aliases == ["other", "other", "other"]


@pytest.mark.asyncio
async def test_aget_or_create_reraises_original_integrity_error_after_retry_miss(
    monkeypatch,
) -> None:
    original = IntegrityError("original duplicate")
    read_calls = 0

    async def fake_aget(queryset, **kwargs):
        nonlocal read_calls
        read_calls += 1
        raise Event.DoesNotExist

    async def fake_acreate(queryset, **kwargs):
        raise original

    monkeypatch.setattr(async_queryset.AsyncMongoQuerySet, "aget", fake_aget)
    monkeypatch.setattr(async_queryset.AsyncMongoQuerySet, "acreate", fake_acreate)

    with pytest.raises(IntegrityError) as exc_info:
        await Event.objects.aget_or_create(pk=ObjectId())

    assert exc_info.value is original
    assert read_calls == 2


@pytest.mark.asyncio
async def test_aget_or_create_does_not_retry_non_integrity_errors(
    monkeypatch,
) -> None:
    original = DatabaseError("create failed")
    read_calls = 0

    async def fake_aget(queryset, **kwargs):
        nonlocal read_calls
        read_calls += 1
        raise Event.DoesNotExist

    async def fake_acreate(queryset, **kwargs):
        raise original

    monkeypatch.setattr(async_queryset.AsyncMongoQuerySet, "aget", fake_aget)
    monkeypatch.setattr(async_queryset.AsyncMongoQuerySet, "acreate", fake_acreate)

    with pytest.raises(DatabaseError) as exc_info:
        await Event.objects.aget_or_create(pk=ObjectId())

    assert exc_info.value is original
    assert read_calls == 1


@pytest.mark.asyncio
async def test_aupdate_or_create_create_branch_uses_separate_create_defaults(
    monkeypatch,
) -> None:
    created = Event(id=ObjectId(), kind="created")
    create_defaults = {"kind": "created"}
    update_calls = 0
    helper_calls: list[tuple[str | None, object, dict[str, object]]] = []

    def update_default():
        nonlocal update_calls
        update_calls += 1
        return "updated"

    async def fake_helper(queryset, defaults=None, **kwargs):
        helper_calls.append((queryset._db, defaults, kwargs))
        return created, True

    async def fail_asave(self, **kwargs):
        raise AssertionError("create branch saved twice")

    monkeypatch.setattr(
        async_queryset.AsyncMongoQuerySet,
        "aget_or_create",
        fake_helper,
    )
    monkeypatch.setattr(AsyncMongoModel, "asave", fail_asave)

    result = await Event.objects.using("other").aupdate_or_create(
        defaults={"kind": update_default},
        create_defaults=create_defaults,
        pk=created.pk,
    )

    assert result == (created, True)
    assert helper_calls == [("other", create_defaults, {"pk": created.pk})]
    assert update_calls == 0


@pytest.mark.asyncio
async def test_aupdate_or_create_uses_defaults_for_create_when_not_separate(
    monkeypatch,
) -> None:
    created = Event(id=ObjectId(), kind="created")
    defaults = {"kind": "created"}
    passed_defaults = None

    async def fake_helper(queryset, helper_defaults=None, **kwargs):
        nonlocal passed_defaults
        passed_defaults = helper_defaults
        return created, True

    monkeypatch.setattr(
        async_queryset.AsyncMongoQuerySet,
        "aget_or_create",
        fake_helper,
    )

    assert await Event.objects.aupdate_or_create(
        defaults=defaults,
        pk=created.pk,
    ) == (created, True)
    assert passed_defaults is defaults


@pytest.mark.asyncio
async def test_aupdate_or_create_existing_resolves_defaults_and_adds_field_hooks(
    monkeypatch,
) -> None:
    existing = SaveLifecycleEvent(id=ObjectId(), kind="before", marker="marker")
    default_calls = 0
    save_calls: list[tuple[models.Model, dict[str, object]]] = []

    async def fake_helper(queryset, defaults=None, **kwargs):
        return existing, False

    def kind_default():
        nonlocal default_calls
        default_calls += 1
        return "after"

    async def fake_asave(self, **kwargs):
        save_calls.append((self, kwargs))

    monkeypatch.setattr(
        async_queryset.AsyncMongoQuerySet,
        "aget_or_create",
        fake_helper,
    )
    monkeypatch.setattr(AsyncMongoModel, "asave", fake_asave)

    result = await SaveLifecycleEvent.objects.using("other").aupdate_or_create(
        defaults={"kind": kind_default},
        pk=existing.pk,
    )

    assert result == (existing, False)
    assert existing.kind == "after"
    assert default_calls == 1
    assert save_calls == [
        (
            existing,
            {
                "using": "other",
                "update_fields": {
                    "kind",
                    "marker",
                    "created_at",
                    "updated_at",
                },
            },
        ),
    ]


@pytest.mark.asyncio
async def test_aupdate_or_create_nonconcrete_default_uses_full_asave(
    monkeypatch,
) -> None:
    existing = SaveLifecycleEvent(id=ObjectId(), kind="before")
    save_calls: list[dict[str, object]] = []

    async def fake_helper(queryset, defaults=None, **kwargs):
        return existing, False

    async def fake_asave(self, **kwargs):
        save_calls.append(kwargs)

    monkeypatch.setattr(
        async_queryset.AsyncMongoQuerySet,
        "aget_or_create",
        fake_helper,
    )
    monkeypatch.setattr(AsyncMongoModel, "asave", fake_asave)

    result = await SaveLifecycleEvent.objects.using("other").aupdate_or_create(
        defaults={"virtual_kind": lambda: "after"},
        pk=existing.pk,
    )

    assert result == (existing, False)
    assert existing.kind == "after"
    assert save_calls == [{"using": "other"}]


@pytest.mark.asyncio
async def test_aupdate_or_create_never_bridges_manager_only_model_save(
    monkeypatch,
) -> None:
    existing = WriteParent(id=ObjectId(), kind="before")

    async def fake_helper(queryset, defaults=None, **kwargs):
        return existing, False

    def fail_sync_to_async(*args, **kwargs):
        raise AssertionError("manager-only helper reached Django's thread bridge")

    monkeypatch.setattr(
        async_queryset.AsyncMongoQuerySet,
        "aget_or_create",
        fake_helper,
    )
    monkeypatch.setattr(django_model_base, "sync_to_async", fail_sync_to_async)

    with pytest.raises(
        TypeError,
        match=(
            r"Native aupdate_or_create\(\) requires the model to inherit "
            r"AsyncMongoModel\."
        ),
    ):
        await WriteParent.objects.aupdate_or_create(
            defaults={"kind": "after"},
            pk=existing.pk,
        )

    assert existing.kind == "before"


def test_create_or_update_helper_metadata_and_manager_surface() -> None:
    assert async_queryset.AsyncMongoQuerySet.aget_or_create.alters_data is True
    assert async_queryset.AsyncMongoQuerySet.aupdate_or_create.alters_data is True
    assert callable(Event.objects.aget_or_create)
    assert callable(Event.objects.aupdate_or_create)


@pytest.mark.asyncio
async def test_create_or_update_helpers_never_use_sync_write_bridges(
    monkeypatch,
) -> None:
    existing_id = ObjectId()
    collection = FakeCollection(
        document_batches=[
            [],
            [{"_id": existing_id, "kind": "before"}],
        ],
        matched_count=1,
    )
    install_client(monkeypatch, collection)
    install_save_client(monkeypatch, collection)

    def fail_sync(*args, **kwargs):
        raise AssertionError("native helper used a synchronous write bridge")

    monkeypatch.setattr(django_query, "sync_to_async", fail_sync)
    monkeypatch.setattr(django_model_base, "sync_to_async", fail_sync)
    monkeypatch.setattr(django_query.QuerySet, "get_or_create", fail_sync)
    monkeypatch.setattr(django_query.QuerySet, "update_or_create", fail_sync)
    monkeypatch.setattr(django_query.QuerySet, "create", fail_sync)
    monkeypatch.setattr(models.Model, "save", fail_sync)

    created, was_created = await Event.objects.aget_or_create(
        defaults={"kind": "created"},
        pk=ObjectId(),
    )
    updated, was_updated = await Event.objects.aupdate_or_create(
        defaults={"kind": "after"},
        pk=existing_id,
    )

    assert was_created is True
    assert created.kind == "created"
    assert was_updated is False
    assert updated.kind == "after"
    assert collection.insert_many_calls
    assert collection.update_one_calls or collection.update_many_calls
