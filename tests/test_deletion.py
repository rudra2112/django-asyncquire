import asyncio
import gc
from contextlib import asynccontextmanager

import django
import pytest
from bson import ObjectId
from django.db import DatabaseError, NotSupportedError, connections, models
from django.db.models import base as django_model_base
from django.db.models import query as django_query
from django.db.models.deletion import ProtectedError, RestrictedError
from django.db.models.signals import post_delete, pre_delete
from django.db.models.sql import DeleteQuery
from django.test import override_settings
from django_mongodb_backend.compiler import SQLDeleteCompiler
from django_mongodb_backend.query import MongoQuery
from pymongo.errors import OperationFailure

import django_asyncquire.compiler as async_compiler
import django_asyncquire.models as async_models
import django_asyncquire.queryset as async_queryset
from tests.test_app.models import (
    ASYNC_DELETE_CALLABLE,
    DEFAULT_DELETE_PARENT_ID,
    DELETE_CPU_HANDLER_CALLS,
    DELETE_FILTERED_DEFAULT_TARGET_ID,
    DELETE_LAZY_SET_TARGET_ID,
    DELETE_SET_CALLS,
    DELETE_SET_TARGET_ID,
    DeleteAnnotatedChild,
    DeleteAnnotatedParent,
    DeleteAsyncCallableChild,
    DeleteAsyncCallableParent,
    DeleteAsyncHandlerChild,
    DeleteAsyncHandlerParent,
    DeleteAwaitableHandlerChild,
    DeleteAwaitableHandlerParent,
    DeleteCallableSetChild,
    DeleteCallableSetParent,
    DeleteCascadeChild,
    DeleteCascadeParent,
    DeleteCpuHandlerChild,
    DeleteCpuHandlerParent,
    DeleteDefaultChild,
    DeleteDefaultParent,
    DeleteDiamondLeft,
    DeleteDiamondRight,
    DeleteDiamondRoot,
    DeleteDiamondShared,
    DeleteEmptyCascadeChild,
    DeleteEmptyCascadeParent,
    DeleteFilteredDefaultChild,
    DeleteFilteredDefaultParent,
    DeleteKeepMtiChild,
    DeleteKeepMtiParent,
    DeleteKeepMtiProxyRelated,
    DeleteKnownChild,
    DeleteKnownParent,
    DeleteLazyConstantChild,
    DeleteLazyNullChild,
    DeleteLazyParent,
    DeleteMtiChild,
    DeleteMtiParent,
    DeleteNestedLeft,
    DeleteNestedLeftProtected,
    DeleteNestedParent,
    DeleteNestedRight,
    DeleteNestedRightProtected,
    DeleteNullableChild,
    DeleteNullableParent,
    DeleteOverlapBranch,
    DeleteOverlapRestricted,
    DeleteOverlapRoot,
    DeleteProtectChild,
    DeleteProtectParent,
    DeleteRecursiveChild,
    DeleteRecursiveParent,
    DeleteRestrictChild,
    DeleteRestrictParent,
    Event,
)


class FakeDeleteResult:
    def __init__(self, deleted_count: int) -> None:
        self.deleted_count = deleted_count


class TaggingIterable(django_query.ModelIterable):
    def __iter__(self):
        for instance in super().__iter__():
            instance.iterable_tag = "custom"
            yield instance


class FakeUpdateResult:
    def __init__(self, matched_count: int) -> None:
        self.matched_count = matched_count


class FakeDeleteCursor:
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


class FakeDeleteCollection:
    def __init__(
        self,
        deleted_count: int = 0,
        *,
        deleted_counts: list[int] | None = None,
        documents: list[dict[str, object]] | None = None,
        document_batches: list[list[dict[str, object]]] | None = None,
        delete_errors: list[BaseException | None] | None = None,
        error: BaseException | None = None,
        matched_count: int = 0,
        matched_counts: list[int] | None = None,
        name: str = "collection",
        operations: list[str] | None = None,
        update_errors: list[BaseException | None] | None = None,
    ) -> None:
        self.aggregate_calls: list[
            tuple[list[dict[str, object]], dict[str, object]]
        ] = []
        self.cursor = FakeDeleteCursor(documents or [])
        self.cursors = [self.cursor]
        self.delete_many_calls: list[tuple[dict[str, object], dict[str, object]]] = []
        self.deleted_count = deleted_count
        self.deleted_counts = list(deleted_counts or [])
        self.delete_errors = list(delete_errors or [])
        self.document_batches = list(document_batches or [])
        self.error = error
        self.matched_count = matched_count
        self.matched_counts = list(matched_counts or [])
        self.name = name
        self.operations = operations if operations is not None else []
        self.update_many_calls: list[
            tuple[dict[str, object], object, dict[str, object]]
        ] = []
        self.update_errors = list(update_errors or [])

    async def aggregate(self, pipeline, **kwargs):
        self.operations.append(f"aggregate:{self.name}")
        self.aggregate_calls.append((pipeline, kwargs))
        if self.document_batches:
            self.cursor = FakeDeleteCursor(self.document_batches.pop(0))
            self.cursors.append(self.cursor)
        if self.error is not None:
            raise self.error
        return self.cursor

    async def delete_many(self, criteria, **kwargs):
        self.operations.append(f"delete:{self.name}")
        self.delete_many_calls.append((criteria, kwargs))
        error = self.delete_errors.pop(0) if self.delete_errors else self.error
        if error is not None:
            raise error
        deleted_count = (
            self.deleted_counts.pop(0) if self.deleted_counts else self.deleted_count
        )
        return FakeDeleteResult(deleted_count)

    async def update_many(self, criteria, update, **kwargs):
        self.operations.append(f"update:{self.name}")
        self.update_many_calls.append((criteria, update, kwargs))
        error = self.update_errors.pop(0) if self.update_errors else self.error
        if error is not None:
            raise error
        matched_count = (
            self.matched_counts.pop(0) if self.matched_counts else self.matched_count
        )
        return FakeUpdateResult(matched_count)


class FakeDeleteDatabase:
    def __init__(
        self,
        collections: FakeDeleteCollection | dict[str, FakeDeleteCollection],
    ) -> None:
        self.collections = collections

    def __getitem__(self, name: str) -> FakeDeleteCollection:
        if isinstance(self.collections, dict):
            return self.collections[name]
        return self.collections


class FakeDeleteClient:
    def __init__(
        self,
        collections: FakeDeleteCollection | dict[str, FakeDeleteCollection],
    ) -> None:
        self.database = FakeDeleteDatabase(collections)

    def __getitem__(self, name: str) -> FakeDeleteDatabase:
        return self.database


def install_delete_client(
    monkeypatch,
    collections: FakeDeleteCollection | dict[str, FakeDeleteCollection],
    *,
    close_error: BaseException | None = None,
) -> tuple[list[str], list[tuple[str, str]]]:
    aliases: list[str] = []
    lifecycle: list[tuple[str, str]] = []
    client = FakeDeleteClient(collections)

    @asynccontextmanager
    async def fake_client_for(alias: str):
        aliases.append(alias)
        lifecycle.append(("enter", alias))
        try:
            yield client
        finally:
            lifecycle.append(("exit", alias))
            if close_error is not None:
                raise close_error

    monkeypatch.setattr(async_queryset, "client_for", fake_client_for)
    monkeypatch.setattr(async_models, "client_for", fake_client_for)
    return aliases, lifecycle


def install_native_delete_tripwires(monkeypatch) -> None:
    def fail_thread_bridge(*args, **kwargs):
        raise AssertionError("native delete used Django's thread bridge")

    def fail_sync_delete(*args, **kwargs):
        raise AssertionError("native delete used a synchronous delete boundary")

    original_fetch_all = django_query.QuerySet._fetch_all

    def reject_uncached_sync_fetch(queryset):
        if queryset._result_cache is None:
            raise AssertionError("native delete synchronously evaluated a QuerySet")
        return original_fetch_all(queryset)

    monkeypatch.setattr(django_query, "sync_to_async", fail_thread_bridge)
    monkeypatch.setattr(django_model_base, "sync_to_async", fail_thread_bridge)
    monkeypatch.setattr(django_query.QuerySet, "_raw_delete", fail_sync_delete)
    monkeypatch.setattr(
        django_query.QuerySet,
        "_fetch_all",
        reject_uncached_sync_fetch,
    )
    for connection in connections.all():
        monkeypatch.setattr(
            connection,
            "ensure_connection",
            fail_sync_delete,
        )


@pytest.mark.asyncio
async def test_aexecute_delete_reuses_backend_compiler_and_awaits_delete_many(
    monkeypatch,
) -> None:
    collection = FakeDeleteCollection(deleted_count=2)
    object_id = ObjectId()
    query = Event.objects.filter(id=object_id).query.chain(DeleteQuery)
    backend_build_query = SQLDeleteCompiler.build_query
    compiled_queries: list[DeleteQuery] = []

    def fail_backend_execute_sql(*args, **kwargs):
        raise AssertionError("native delete called the synchronous execution boundary")

    def fail_sync_delete(*args, **kwargs):
        raise AssertionError("native delete used the synchronous backend")

    def record_backend_compilation(compiler, columns=None):
        compiled_queries.append(compiler.query)
        return backend_build_query(compiler, columns)

    monkeypatch.setattr(
        SQLDeleteCompiler,
        "execute_sql",
        fail_backend_execute_sql,
    )
    monkeypatch.setattr(
        SQLDeleteCompiler,
        "build_query",
        record_backend_compilation,
    )
    monkeypatch.setattr(MongoQuery, "delete", fail_sync_delete)
    monkeypatch.setattr(connections["default"], "get_collection", fail_sync_delete)
    monkeypatch.setattr(connections["default"], "ensure_connection", fail_sync_delete)

    deleted = await async_compiler.aexecute_delete(
        query,
        "default",
        FakeDeleteClient(collection),
    )

    assert deleted == 2
    assert compiled_queries == [query]
    assert collection.delete_many_calls == [({"_id": object_id}, {})]


@pytest.mark.asyncio
async def test_delete_empty_and_unsupported_shapes_never_touch_driver() -> None:
    collection = FakeDeleteCollection(error=AssertionError("driver was touched"))
    client = FakeDeleteClient(collection)

    empty = Event.objects.none().query.chain(DeleteQuery)
    assert await async_compiler.aexecute_delete(empty, "default", client) == 0

    subquery = Event.objects.filter(
        pk__in=Event.objects.filter(kind="nested").values("pk")
    ).query.chain(DeleteQuery)
    with pytest.raises(
        NotSupportedError,
        match=r"^Cannot use QuerySet\.delete\(\) when a subquery is required\.$",
    ):
        await async_compiler.aexecute_delete(subquery, "default", client)

    cross_collection = DeleteCascadeChild.objects.filter(
        parent__name="cross-collection"
    ).query.chain(DeleteQuery)
    with pytest.raises(
        NotSupportedError,
        match=(
            r"^Cannot use QuerySet\.delete\(\) when querying across multiple "
            r"collections on MongoDB\.$"
        ),
    ):
        await async_compiler.aexecute_delete(cross_collection, "default", client)

    assert collection.aggregate_calls == []
    assert collection.delete_many_calls == []


@pytest.mark.asyncio
async def test_delete_redacts_driver_errors_and_preserves_cancellation() -> None:
    secret = "mongodb://delete-user:delete-password@localhost/private-query"
    query = Event.objects.filter(kind="private-query").query.chain(DeleteQuery)
    failed = FakeDeleteCollection(error=OperationFailure(secret))

    with pytest.raises(DatabaseError) as error:
        await async_compiler.aexecute_delete(
            query,
            "default",
            FakeDeleteClient(failed),
        )

    message = str(error.value)
    assert "DjangoAsyncQuire async delete failed." in message
    assert error.value.__suppress_context__ is True
    for private_value in (
        "delete-user",
        "delete-password",
        "private-query",
        secret,
    ):
        assert private_value not in message

    cancelled = FakeDeleteCollection(error=asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await async_compiler.aexecute_delete(
            query,
            "default",
            FakeDeleteClient(cancelled),
        )


@pytest.mark.asyncio
async def test_queryset_adelete_does_not_use_inherited_thread_bridge(
    monkeypatch,
) -> None:
    collection = FakeDeleteCollection(deleted_count=2)
    aliases, lifecycle = install_delete_client(monkeypatch, collection)

    install_native_delete_tripwires(monkeypatch)
    queryset = Event.objects.filter(kind="deploy")
    queryset._result_cache = [Event(id=ObjectId(), kind="cached")]

    deleted = await queryset.adelete()

    assert deleted == (2, {"test_app.Event": 2})
    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert queryset._result_cache is None
    assert collection.aggregate_calls == []
    assert collection.delete_many_calls == [({"kind": "deploy"}, {})]


@pytest.mark.asyncio
async def test_queryset_adelete_rejects_custom_iterable_before_io(
    monkeypatch,
) -> None:
    collection = FakeDeleteCollection(error=AssertionError("driver was touched"))
    aliases, lifecycle = install_delete_client(monkeypatch, collection)
    signal_calls: list[Event] = []
    queryset = Event.objects.filter(kind="deploy")
    queryset._iterable_class = TaggingIterable

    async def receive_pre_delete(instance, **kwargs):
        signal_calls.append(instance)

    pre_delete.connect(
        receive_pre_delete,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-custom-delete-iterable",
    )
    try:
        with pytest.raises(
            NotSupportedError,
            match=(
                "^Custom QuerySet iterable classes aren't supported by native "
                "async deletion\\.$"
            ),
        ):
            await queryset.adelete()
    finally:
        pre_delete.disconnect(
            sender=Event,
            dispatch_uid="asyncquire-custom-delete-iterable",
        )

    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert signal_calls == []
    assert collection.aggregate_calls == []
    assert collection.delete_many_calls == []


@pytest.mark.asyncio
async def test_queryset_adelete_allows_custom_iterable_for_fast_delete(
    monkeypatch,
) -> None:
    collection = FakeDeleteCollection(deleted_count=2)
    aliases, lifecycle = install_delete_client(monkeypatch, collection)
    queryset = Event.objects.filter(kind="deploy")
    queryset._iterable_class = TaggingIterable

    deleted = await queryset.adelete()

    assert deleted == (2, {"test_app.Event": 2})
    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert collection.aggregate_calls == []
    assert collection.delete_many_calls == [({"kind": "deploy"}, {})]


@pytest.mark.asyncio
async def test_queryset_adelete_ignores_prefetch_for_fast_delete(
    monkeypatch,
) -> None:
    child_id = ObjectId()
    collection = FakeDeleteCollection(deleted_count=1)
    aliases, lifecycle = install_delete_client(monkeypatch, collection)

    deleted = await (
        DeleteKnownChild.objects.filter(pk=child_id)
        .prefetch_related("parent")
        .adelete()
    )

    assert deleted == (1, {"test_app.DeleteKnownChild": 1})
    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert collection.aggregate_calls == []
    assert collection.delete_many_calls == [({"_id": child_id}, {})]


@pytest.mark.asyncio
async def test_queryset_adelete_rejects_materialized_prefetch_before_io(
    monkeypatch,
) -> None:
    collection = FakeDeleteCollection(error=AssertionError("driver was touched"))
    aliases, lifecycle = install_delete_client(monkeypatch, collection)

    with pytest.raises(
        NotSupportedError,
        match=r"^QuerySet\.prefetch_related\(\) is not supported on MongoDB\.$",
    ):
        await DeleteKnownParent.objects.prefetch_related("children").adelete()

    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert collection.aggregate_calls == []
    assert collection.delete_many_calls == []


@pytest.mark.asyncio
async def test_queryset_adelete_validates_shapes_before_client_acquisition(
    monkeypatch,
) -> None:
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        FakeDeleteCollection(error=AssertionError("driver was touched")),
    )
    cases = [
        (
            Event.objects.all().union(Event.objects.all()),
            NotSupportedError,
            r"Calling QuerySet\.delete\(\) after union\(\) is not supported\.",
        ),
        (
            Event.objects.all()[:1],
            TypeError,
            r"Cannot use 'limit' or 'offset' with delete\(\)\.",
        ),
        (
            Event.objects.distinct("kind"),
            TypeError,
            r"Cannot call delete\(\) after \.distinct\(\*fields\)\.",
        ),
        (
            Event.objects.values("kind"),
            TypeError,
            r"Cannot call delete\(\) after \.values\(\) or \.values_list\(\)",
        ),
        (
            Event.objects.values_list("kind"),
            TypeError,
            r"Cannot call delete\(\) after \.values\(\) or \.values_list\(\)",
        ),
    ]

    for queryset, error_type, message in cases:
        with pytest.raises(error_type, match=message):
            await queryset.adelete()

    assert aliases == []
    assert lifecycle == []


class DeleteWriteRouter:
    def __init__(self, alias: str = "other") -> None:
        self.alias = alias
        self.calls: list[tuple[type[Event], dict[str, object]]] = []

    def db_for_read(self, model, **hints):
        raise AssertionError("native delete used read routing")

    def db_for_write(self, model, **hints):
        self.calls.append((model, hints))
        return self.alias


@pytest.mark.asyncio
async def test_queryset_adelete_routes_for_write_and_explicit_alias_wins(
    monkeypatch,
) -> None:
    collection = FakeDeleteCollection(deleted_count=1)
    aliases, _lifecycle = install_delete_client(monkeypatch, collection)
    install_native_delete_tripwires(monkeypatch)
    router = DeleteWriteRouter()

    with override_settings(DATABASE_ROUTERS=[router]):
        routed = await Event.objects.filter(kind="routed").adelete()
        explicit = (
            await Event.objects.using("default").filter(kind="explicit").adelete()
        )

    assert routed == explicit == (1, {"test_app.Event": 1})
    assert aliases == ["other", "default"]
    assert router.calls == [(Event, {})]
    assert [call[0] for call in collection.delete_many_calls] == [
        {"kind": "routed"},
        {"kind": "explicit"},
    ]


@pytest.mark.asyncio
async def test_model_adelete_uses_native_zero_count_path_and_clears_pk(
    monkeypatch,
) -> None:
    collection = FakeDeleteCollection(deleted_count=0)
    aliases, lifecycle = install_delete_client(monkeypatch, collection)
    install_native_delete_tripwires(monkeypatch)
    object_id = ObjectId()
    instance = Event(id=object_id, kind="already-gone")

    deleted = await instance.adelete(using="other")

    assert deleted == (0, {"test_app.Event": 0})
    assert instance.pk is None
    assert aliases == ["other"]
    assert lifecycle == [("enter", "other"), ("exit", "other")]
    assert collection.delete_many_calls == [({"_id": {"$in": (object_id,)}}, {})]


@pytest.mark.asyncio
async def test_model_adelete_rejects_unsaved_instance_before_routing_or_client(
    monkeypatch,
) -> None:
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        FakeDeleteCollection(error=AssertionError("driver was touched")),
    )
    router = DeleteWriteRouter()

    with (
        override_settings(DATABASE_ROUTERS=[router]),
        pytest.raises(
            ValueError,
            match=(
                r"Event object can't be deleted because its id attribute "
                r"is set to None\."
            ),
        ),
    ):
        await Event(kind="unsaved").adelete()

    assert router.calls == []
    assert aliases == []
    assert lifecycle == []


@pytest.mark.asyncio
async def test_signal_bearing_queryset_delete_orders_signals_counts_and_state(
    monkeypatch,
) -> None:
    first_id = ObjectId("000000000000000000000010")
    second_id = ObjectId("000000000000000000000020")
    operations: list[str] = []
    collection = FakeDeleteCollection(
        deleted_count=2,
        documents=[
            {"_id": second_id, "kind": "signal"},
            {"_id": first_id, "kind": "signal"},
        ],
        name="event",
        operations=operations,
    )
    aliases, lifecycle = install_delete_client(monkeypatch, collection)
    install_native_delete_tripwires(monkeypatch)
    queryset = Event.objects.filter(kind="signal")
    observed: list[tuple[str, type[Event], Event, str, object, ObjectId | None]] = []

    async def receive_pre(sender, instance, using, origin, **kwargs):
        operations.append(f"pre:{instance.pk}")
        observed.append(("pre", sender, instance, using, origin, instance.pk))

    async def receive_post(sender, instance, using, origin, **kwargs):
        operations.append(f"post:{instance.pk}")
        observed.append(("post", sender, instance, using, origin, instance.pk))

    pre_delete.connect(
        receive_pre,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-delete-signal-pre",
    )
    post_delete.connect(
        receive_post,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-delete-signal-post",
    )
    try:
        deleted = await queryset.adelete()
    finally:
        pre_delete.disconnect(
            sender=Event,
            dispatch_uid="asyncquire-delete-signal-pre",
        )
        post_delete.disconnect(
            sender=Event,
            dispatch_uid="asyncquire-delete-signal-post",
        )

    assert deleted == (2, {"test_app.Event": 2})
    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert operations == [
        "aggregate:event",
        f"pre:{first_id}",
        f"pre:{second_id}",
        "delete:event",
        f"post:{second_id}",
        f"post:{first_id}",
    ]
    assert [(phase, pk) for phase, _, _, _, _, pk in observed] == [
        ("pre", first_id),
        ("pre", second_id),
        ("post", second_id),
        ("post", first_id),
    ]
    assert all(sender is Event for _, sender, _, _, _, _ in observed)
    assert all(using == "default" for _, _, _, using, _, _ in observed)
    assert all(origin is queryset for _, _, _, _, origin, _ in observed)
    assert all(instance.pk is None for _, _, instance, _, _, _ in observed)
    assert collection.cursor.close_calls == 1
    assert collection.delete_many_calls == [
        ({"_id": {"$in": (second_id, first_id)}}, {})
    ]


@pytest.mark.asyncio
async def test_cascade_uses_plain_base_manager_and_one_pinned_alias(
    monkeypatch,
) -> None:
    parent_id = ObjectId("000000000000000000000030")
    child_id = ObjectId("000000000000000000000031")
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        deleted_count=1,
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        deleted_count=1,
        document_batches=[
            [
                {
                    "_id": child_id,
                    "parent_id": parent_id,
                    "name": "child",
                }
            ],
            [
                {
                    "_id": child_id,
                    "parent_id": parent_id,
                    "name": "child",
                }
            ],
        ],
        name="child",
        operations=operations,
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteCascadeParent._meta.db_table: parent_collection,
            DeleteCascadeChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    parent = DeleteCascadeParent(id=parent_id, name="parent")
    observed_children: list[DeleteCascadeChild] = []
    signal_aliases: list[str] = []
    origins: list[object] = []

    async def receive_child_pre(instance, using, origin, **kwargs):
        observed_children.append(instance)
        signal_aliases.append(using)
        origins.append(origin)
        operations.append(f"pre-child:{instance.pk}")

    async def receive_child_post(instance, using, origin, **kwargs):
        signal_aliases.append(using)
        origins.append(origin)
        operations.append(f"post-child:{instance.pk}")

    pre_delete.connect(
        receive_child_pre,
        sender=DeleteCascadeChild,
        weak=False,
        dispatch_uid="asyncquire-cascade-child-pre",
    )
    post_delete.connect(
        receive_child_post,
        sender=DeleteCascadeChild,
        weak=False,
        dispatch_uid="asyncquire-cascade-child-post",
    )
    try:
        deleted = await parent.adelete(using="other")
    finally:
        pre_delete.disconnect(
            sender=DeleteCascadeChild,
            dispatch_uid="asyncquire-cascade-child-pre",
        )
        post_delete.disconnect(
            sender=DeleteCascadeChild,
            dispatch_uid="asyncquire-cascade-child-post",
        )

    assert deleted == (
        2,
        {
            "test_app.DeleteCascadeChild": 1,
            "test_app.DeleteCascadeParent": 1,
        },
    )
    assert aliases == ["other"]
    assert lifecycle == [("enter", "other"), ("exit", "other")]
    assert signal_aliases == ["other", "other"]
    assert origins == [parent, parent]
    assert operations == [
        "aggregate:child",
        f"pre-child:{child_id}",
        "delete:child",
        f"post-child:{child_id}",
        "delete:parent",
    ]
    assert parent.pk is None
    assert len(observed_children) == 1
    assert observed_children[0].pk is None
    assert child_collection.cursor.close_calls == 1
    assert child_collection.delete_many_calls == [({"_id": {"$in": (child_id,)}}, {})]
    assert parent_collection.delete_many_calls == [({"_id": {"$in": (parent_id,)}}, {})]


@pytest.mark.parametrize(
    ("parent_model", "child_model", "error_type", "objects_attribute"),
    [
        (
            DeleteProtectParent,
            DeleteProtectChild,
            ProtectedError,
            "protected_objects",
        ),
        (
            DeleteRestrictParent,
            DeleteRestrictChild,
            RestrictedError,
            "restricted_objects",
        ),
    ],
)
@pytest.mark.asyncio
async def test_protect_and_restrict_finish_collection_before_any_write(
    monkeypatch,
    parent_model,
    child_model,
    error_type,
    objects_attribute,
) -> None:
    parent_id = ObjectId()
    child_id = ObjectId()
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        deleted_count=1,
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        deleted_count=1,
        documents=[{"_id": child_id, "parent_id": parent_id}],
        name="child",
        operations=operations,
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            parent_model._meta.db_table: parent_collection,
            child_model._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    parent = parent_model(id=parent_id, name="parent")

    with pytest.raises(error_type) as error:
        await parent.adelete()

    blocked_objects = list(getattr(error.value, objects_attribute))
    assert [instance.pk for instance in blocked_objects] == [child_id]
    assert parent.pk == parent_id
    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert operations == ["aggregate:child"]
    assert child_collection.cursor.close_calls == 1
    assert child_collection.update_many_calls == []
    assert child_collection.delete_many_calls == []
    assert parent_collection.update_many_calls == []
    assert parent_collection.delete_many_calls == []


@pytest.mark.asyncio
async def test_set_null_updates_children_natively_before_parent_delete(
    monkeypatch,
) -> None:
    parent_id = ObjectId()
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        deleted_count=1,
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        matched_count=3,
        name="child",
        operations=operations,
    )
    aliases, _lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteNullableParent._meta.db_table: parent_collection,
            DeleteNullableChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    parent = DeleteNullableParent(id=parent_id, name="parent")

    deleted = await parent.adelete()

    assert deleted == (1, {"test_app.DeleteNullableParent": 1})
    assert aliases == ["default"]
    assert operations == ["update:child", "delete:parent"]
    assert child_collection.aggregate_calls == []
    assert child_collection.update_many_calls == [
        (
            {"parent_id": {"$in": (parent_id,)}},
            [{"$set": {"parent_id": {"$literal": None}}}],
            {},
        )
    ]
    assert child_collection.delete_many_calls == []
    assert parent_collection.delete_many_calls == [({"_id": {"$in": (parent_id,)}}, {})]
    assert parent.pk is None


@pytest.mark.asyncio
async def test_lazy_collector_update_uses_normal_annotated_query_preparation(
    monkeypatch,
) -> None:
    import django_asyncquire.deletion as async_deletion

    parent_id = ObjectId()
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        deleted_count=1,
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        matched_count=1,
        name="child",
        operations=operations,
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteAnnotatedParent._meta.db_table: parent_collection,
            DeleteAnnotatedChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    captured_clients: list[object] = []
    original_execute_update = async_deletion.aexecute_update

    async def inspect_prepared_update(query, using, client):
        captured_clients.append(client)
        assert using == "other"
        assert len(query.order_by) == 1
        ordering = query.order_by[0]
        assert not isinstance(ordering, str)
        assert ordering.descending is True
        assert query.select == ()
        assert query.default_cols is False
        assert query.select_related is False
        assert "delete_order" in query.annotations
        return await original_execute_update(query, using, client)

    monkeypatch.setattr(
        async_deletion,
        "aexecute_update",
        inspect_prepared_update,
    )
    parent = DeleteAnnotatedParent(id=parent_id, name="parent")

    deleted = await parent.adelete(using="other")

    assert deleted == (1, {"test_app.DeleteAnnotatedParent": 1})
    assert aliases == ["other"]
    assert lifecycle == [("enter", "other"), ("exit", "other")]
    assert len({id(client) for client in captured_clients}) == 1
    assert operations == ["update:child", "delete:parent"]
    assert child_collection.aggregate_calls == []
    assert child_collection.update_many_calls == [
        (
            {
                "$and": [
                    {"active": True},
                    {"parent_id": {"$in": (parent_id,)}},
                ]
            },
            [{"$set": {"parent_id": {"$literal": None}}}],
            {},
        )
    ]
    assert parent_collection.delete_many_calls == [({"_id": {"$in": (parent_id,)}}, {})]
    assert parent.pk is None


@pytest.mark.asyncio
async def test_set_default_evaluates_and_updates_materialized_children_natively(
    monkeypatch,
) -> None:
    parent_id = ObjectId()
    child_id = ObjectId()
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        deleted_count=1,
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        matched_count=1,
        documents=[{"_id": child_id, "parent_id": parent_id}],
        name="child",
        operations=operations,
    )
    aliases, _lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteDefaultParent._meta.db_table: parent_collection,
            DeleteDefaultChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    parent = DeleteDefaultParent(id=parent_id, name="parent")

    deleted = await parent.adelete()

    assert deleted == (1, {"test_app.DeleteDefaultParent": 1})
    assert aliases == ["default"]
    assert operations == [
        "aggregate:child",
        "update:child",
        "delete:parent",
    ]
    assert child_collection.cursor.close_calls == 1
    assert child_collection.update_many_calls == [
        (
            {"_id": {"$in": (child_id,)}},
            [
                {
                    "$set": {
                        "parent_id": {
                            "$literal": DEFAULT_DELETE_PARENT_ID,
                        }
                    }
                }
            ],
            {},
        )
    ]
    assert parent_collection.delete_many_calls == [({"_id": {"$in": (parent_id,)}}, {})]
    assert parent.pk is None


@pytest.mark.asyncio
async def test_queryset_cache_clears_after_delete_even_when_client_close_fails(
    monkeypatch,
) -> None:
    collection = FakeDeleteCollection(deleted_count=1)
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        collection,
        close_error=DatabaseError("client close failed"),
    )
    install_native_delete_tripwires(monkeypatch)
    queryset = Event.objects.filter(kind="confirmed")
    queryset._result_cache = [Event(id=ObjectId(), kind="confirmed")]

    with pytest.raises(DatabaseError, match="client close failed"):
        await queryset.adelete()

    assert queryset._result_cache is None
    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert collection.delete_many_calls == [({"kind": "confirmed"}, {})]


@pytest.mark.parametrize(
    ("parent_model", "child_model"),
    [
        (DeleteAsyncHandlerParent, DeleteAsyncHandlerChild),
        (DeleteAwaitableHandlerParent, DeleteAwaitableHandlerChild),
    ],
)
@pytest.mark.asyncio
async def test_async_on_delete_handlers_fail_without_writes_or_coroutine_warning(
    monkeypatch,
    recwarn,
    parent_model,
    child_model,
) -> None:
    parent_id = ObjectId()
    child_id = ObjectId()
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        deleted_count=1,
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        deleted_count=1,
        documents=[{"_id": child_id, "parent_id": parent_id}],
        name="child",
        operations=operations,
    )
    install_delete_client(
        monkeypatch,
        {
            parent_model._meta.db_table: parent_collection,
            child_model._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    parent = parent_model(id=parent_id, name="parent")

    with pytest.raises(
        NotSupportedError,
        match=(
            r"^Async on_delete handlers aren't supported by native async "
            r"deletion\.$"
        ),
    ):
        await parent.adelete()

    gc.collect()
    coroutine_warnings = [
        warning
        for warning in recwarn
        if issubclass(warning.category, RuntimeWarning)
        and "was never awaited" in str(warning.message)
    ]
    assert coroutine_warnings == []
    assert parent.pk == parent_id
    assert not any(
        operation.startswith(("update:", "delete:")) for operation in operations
    )
    assert parent_collection.update_many_calls == []
    assert parent_collection.delete_many_calls == []
    assert child_collection.update_many_calls == []
    assert child_collection.delete_many_calls == []


@pytest.mark.parametrize(
    ("parent_model", "child_model"),
    [
        (DeleteAsyncHandlerParent, DeleteAsyncHandlerChild),
        (DeleteAwaitableHandlerParent, DeleteAwaitableHandlerChild),
    ],
)
@pytest.mark.asyncio
async def test_non_lazy_async_on_delete_is_not_invoked_for_empty_relation(
    monkeypatch,
    recwarn,
    parent_model,
    child_model,
) -> None:
    parent_id = ObjectId()
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        deleted_count=1,
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        documents=[],
        name="child",
        operations=operations,
    )
    install_delete_client(
        monkeypatch,
        {
            parent_model._meta.db_table: parent_collection,
            child_model._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    parent = parent_model(id=parent_id, name="parent")

    deleted = await parent.adelete()

    gc.collect()
    assert [
        warning
        for warning in recwarn
        if issubclass(warning.category, RuntimeWarning)
        and "was never awaited" in str(warning.message)
    ] == []
    assert deleted == (1, {parent_model._meta.label: 1})
    assert operations == ["aggregate:child", "delete:parent"]
    assert child_collection.cursor.close_calls == 1
    assert child_collection.update_many_calls == []
    assert child_collection.delete_many_calls == []
    assert parent.pk is None


@pytest.mark.asyncio
async def test_scheduled_task_returned_by_on_delete_is_cancelled(
    monkeypatch,
) -> None:
    parent_id = ObjectId()
    child_id = ObjectId()
    ran: list[str] = []
    tasks: list[asyncio.Task] = []

    async def side_effect() -> None:
        ran.append("side-effect")

    def task_handler(collector, field, sub_objs, using):
        task = asyncio.create_task(side_effect())
        tasks.append(task)
        return task

    field = DeleteAwaitableHandlerChild._meta.get_field("parent")
    original_on_delete = field.remote_field.on_delete
    field.remote_field.on_delete = task_handler
    parent_collection = FakeDeleteCollection(deleted_count=1)
    child_collection = FakeDeleteCollection(
        documents=[{"_id": child_id, "parent_id": parent_id}],
    )
    install_delete_client(
        monkeypatch,
        {
            DeleteAwaitableHandlerParent._meta.db_table: parent_collection,
            DeleteAwaitableHandlerChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    parent = DeleteAwaitableHandlerParent(id=parent_id, name="parent")

    try:
        with pytest.raises(
            NotSupportedError,
            match=(
                r"^Async on_delete handlers aren't supported by native async "
                r"deletion\.$"
            ),
        ):
            await parent.adelete()
        await asyncio.sleep(0)
        await asyncio.sleep(0)
    finally:
        field.remote_field.on_delete = original_on_delete

    assert len(tasks) == 1
    assert tasks[0].cancelled()
    assert ran == []
    assert parent_collection.delete_many_calls == []
    assert child_collection.update_many_calls == []
    assert child_collection.delete_many_calls == []
    assert parent.pk == parent_id


@pytest.mark.asyncio
async def test_recursive_custom_on_delete_fails_before_any_write(
    monkeypatch,
) -> None:
    parent_id = ObjectId()
    child_id = ObjectId()
    parent_collection = FakeDeleteCollection(deleted_count=1)
    child_collection = FakeDeleteCollection(
        deleted_count=1,
        documents=[{"_id": child_id, "parent_id": parent_id}],
    )
    install_delete_client(
        monkeypatch,
        {
            DeleteRecursiveParent._meta.db_table: parent_collection,
            DeleteRecursiveChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    parent = DeleteRecursiveParent(id=parent_id, name="parent")

    with pytest.raises(
        NotSupportedError,
        match=(
            r"^Custom on_delete handlers that call Collector\.collect\(\) "
            r"aren't supported by native async deletion\.$"
        ),
    ):
        await parent.adelete()

    assert parent.pk == parent_id
    assert parent_collection.update_many_calls == []
    assert parent_collection.delete_many_calls == []
    assert child_collection.update_many_calls == []
    assert child_collection.delete_many_calls == []


@pytest.mark.asyncio
async def test_nested_sibling_cascade_protect_aggregates_like_django(
    monkeypatch,
) -> None:
    parent_id = ObjectId()
    left_id = ObjectId()
    right_id = ObjectId()
    left_protected_id = ObjectId()
    right_protected_id = ObjectId()
    operations: list[str] = []

    def collection(name, documents=None):
        return FakeDeleteCollection(
            deleted_count=1,
            documents=documents,
            name=name,
            operations=operations,
        )

    collections = {
        DeleteNestedParent._meta.db_table: collection("parent"),
        DeleteNestedLeft._meta.db_table: collection(
            "left",
            [{"_id": left_id, "parent_id": parent_id}],
        ),
        DeleteNestedRight._meta.db_table: collection(
            "right",
            [{"_id": right_id, "parent_id": parent_id}],
        ),
        DeleteNestedLeftProtected._meta.db_table: collection(
            "left-protected",
            [{"_id": left_protected_id, "branch_id": left_id}],
        ),
        DeleteNestedRightProtected._meta.db_table: collection(
            "right-protected",
            [{"_id": right_protected_id, "branch_id": right_id}],
        ),
    }
    install_delete_client(monkeypatch, collections)
    install_native_delete_tripwires(monkeypatch)
    parent = DeleteNestedParent(id=parent_id, name="parent")

    with pytest.raises(ProtectedError) as error:
        await parent.adelete()

    assert error.value.args[0] == (
        "Cannot delete some instances of model 'DeleteNestedParent' because "
        "they are referenced through protected foreign keys: "
        "'DeleteNestedLeft.parent', 'DeleteNestedRight.parent'."
    )
    assert {instance.pk for instance in error.value.protected_objects} == {
        left_protected_id,
        right_protected_id,
    }
    assert parent.pk == parent_id
    assert operations == [
        "aggregate:left",
        "aggregate:left-protected",
        "aggregate:right",
        "aggregate:right-protected",
    ]
    assert all(
        fake.update_many_calls == [] and fake.delete_many_calls == []
        for fake in collections.values()
    )


@pytest.mark.asyncio
async def test_deferred_mti_parent_is_loaded_natively_by_parent_link_pk(
    monkeypatch,
) -> None:
    object_id = ObjectId()
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        deleted_count=1,
        documents=[{"_id": object_id, "name": "parent"}],
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        deleted_count=1,
        name="child",
        operations=operations,
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteMtiParent._meta.db_table: parent_collection,
            DeleteMtiChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    parent_link = DeleteMtiChild._meta.get_ancestor_link(DeleteMtiParent)
    child = DeleteMtiChild.from_db(
        "other",
        [parent_link.attname, "detail"],
        [object_id, "child"],
    )
    loaded_parents: list[DeleteMtiParent] = []

    async def receive_parent_pre(instance, **kwargs):
        loaded_parents.append(instance)

    pre_delete.connect(
        receive_parent_pre,
        sender=DeleteMtiParent,
        weak=False,
        dispatch_uid="asyncquire-deferred-mti-parent",
    )
    try:
        deleted = await child.adelete(using="other")
    finally:
        pre_delete.disconnect(
            sender=DeleteMtiParent,
            dispatch_uid="asyncquire-deferred-mti-parent",
        )

    assert deleted == (
        2,
        {
            "test_app.DeleteMtiChild": 1,
            "test_app.DeleteMtiParent": 1,
        },
    )
    assert aliases == ["other"]
    assert lifecycle == [("enter", "other"), ("exit", "other")]
    assert operations[0] == "aggregate:parent"
    assert [
        operation for operation in operations if operation.startswith("delete:")
    ] == ["delete:child", "delete:parent"]
    assert parent_collection.aggregate_calls
    assert parent_collection.cursor.close_calls == 1
    assert child.pk is None
    assert len(loaded_parents) == 1
    assert loaded_parents[0].pk is None


@pytest.mark.asyncio
async def test_mti_only_pk_queryset_loads_parent_natively_on_one_alias(
    monkeypatch,
) -> None:
    object_id = ObjectId()
    operations: list[str] = []
    parent_link = DeleteMtiChild._meta.get_ancestor_link(DeleteMtiParent)
    parent_collection = FakeDeleteCollection(
        deleted_count=1,
        documents=[{"_id": object_id, "name": "parent"}],
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        deleted_count=1,
        documents=[{parent_link.column: object_id}],
        name="child",
        operations=operations,
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteMtiParent._meta.db_table: parent_collection,
            DeleteMtiChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    queryset = DeleteMtiChild.objects.using("other").only("pk").filter(pk=object_id)
    collected: list[object] = []

    async def receive_pre(instance, **kwargs):
        collected.append(instance)

    pre_delete.connect(
        receive_pre,
        sender=DeleteMtiChild,
        weak=False,
        dispatch_uid="asyncquire-mti-only-child",
    )
    pre_delete.connect(
        receive_pre,
        sender=DeleteMtiParent,
        weak=False,
        dispatch_uid="asyncquire-mti-only-parent",
    )
    try:
        deleted = await queryset.adelete()
    finally:
        pre_delete.disconnect(
            sender=DeleteMtiChild,
            dispatch_uid="asyncquire-mti-only-child",
        )
        pre_delete.disconnect(
            sender=DeleteMtiParent,
            dispatch_uid="asyncquire-mti-only-parent",
        )

    assert deleted == (
        2,
        {
            "test_app.DeleteMtiChild": 1,
            "test_app.DeleteMtiParent": 1,
        },
    )
    assert aliases == ["other"]
    assert lifecycle == [("enter", "other"), ("exit", "other")]
    assert operations[:2] == ["aggregate:child", "aggregate:parent"]
    assert [
        operation for operation in operations if operation.startswith("delete:")
    ] == ["delete:child", "delete:parent"]
    assert child_collection.cursor.close_calls == 1
    assert parent_collection.cursor.close_calls == 1
    assert queryset._result_cache is None
    assert len(collected) == 2
    assert all(instance.pk is None for instance in collected)


@pytest.mark.asyncio
async def test_deferred_mti_parent_load_preserves_first_seen_key_order(
    monkeypatch,
) -> None:
    import django_asyncquire.deletion as async_deletion

    object_ids = [ObjectId(f"{value:024x}") for value in range(16, 28)]
    parent_link = DeleteMtiChild._meta.get_ancestor_link(DeleteMtiParent)
    parent_collection = FakeDeleteCollection(
        deleted_count=len(object_ids),
        documents=[
            {"_id": object_id, "name": f"parent-{index}"}
            for index, object_id in enumerate(object_ids)
        ],
    )
    child_collection = FakeDeleteCollection(
        deleted_count=len(object_ids),
        documents=[{parent_link.column: object_id} for object_id in object_ids],
    )
    aliases, _lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteMtiParent._meta.db_table: parent_collection,
            DeleteMtiChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    original_iterate_models = async_deletion.aiterate_models
    parent_lookup_order: list[ObjectId] = []

    def inspect_parent_lookup(queryset, client, chunk_size):
        if queryset.model is DeleteMtiParent:
            parent_lookup_order.extend(queryset.query.where.children[0].rhs)
        return original_iterate_models(queryset, client, chunk_size)

    monkeypatch.setattr(
        async_deletion,
        "aiterate_models",
        inspect_parent_lookup,
    )

    deleted = await (
        DeleteMtiChild.objects.using("other")
        .only("pk")
        .filter(pk__in=object_ids)
        .adelete()
    )

    assert deleted == (
        2 * len(object_ids),
        {
            "test_app.DeleteMtiChild": len(object_ids),
            "test_app.DeleteMtiParent": len(object_ids),
        },
    )
    assert aliases == ["other"]
    assert parent_lookup_order == object_ids


@pytest.mark.asyncio
async def test_fully_loaded_mti_child_constructs_parent_without_read(
    monkeypatch,
) -> None:
    object_id = ObjectId()
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        deleted_count=1,
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        deleted_count=1,
        name="child",
        operations=operations,
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteMtiParent._meta.db_table: parent_collection,
            DeleteMtiChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    parent_link = DeleteMtiChild._meta.get_ancestor_link(DeleteMtiParent)
    child = DeleteMtiChild(
        id=object_id,
        name="parent",
        detail="child",
        **{parent_link.attname: object_id},
    )

    deleted = await child.adelete(using="other")

    assert deleted == (
        2,
        {
            "test_app.DeleteMtiChild": 1,
            "test_app.DeleteMtiParent": 1,
        },
    )
    assert aliases == ["other"]
    assert lifecycle == [("enter", "other"), ("exit", "other")]
    assert parent_collection.aggregate_calls == []
    assert child_collection.aggregate_calls == []
    assert operations == ["delete:child", "delete:parent"]
    assert child.pk is None


@pytest.mark.asyncio
async def test_mti_parent_private_extension_is_skipped_without_related_collection(
    monkeypatch,
) -> None:
    class ParentPrivateExtension(models.Field):
        called = False

        def bulk_related_objects(self, objects, using):
            self.called = True
            raise AssertionError("parent private extension was called")

    object_id = ObjectId()
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        deleted_count=1,
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        deleted_count=1,
        name="child",
        operations=operations,
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteMtiParent._meta.db_table: parent_collection,
            DeleteMtiChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    extension = ParentPrivateExtension()
    extension.set_attributes_from_name("parent_private_extension")
    extension.model = DeleteMtiParent
    extension.concrete = False
    options = DeleteMtiParent._meta
    original_private_fields = options.private_fields
    options.private_fields = [*original_private_fields, extension]
    options.apps.clear_cache()
    parent_link = DeleteMtiChild._meta.get_ancestor_link(DeleteMtiParent)
    child = DeleteMtiChild(
        id=object_id,
        name="parent",
        detail="child",
        **{parent_link.attname: object_id},
    )

    try:
        deleted = await child.adelete(using="other")
    finally:
        options.private_fields = original_private_fields
        options.apps.clear_cache()

    assert deleted == (
        2,
        {
            "test_app.DeleteMtiChild": 1,
            "test_app.DeleteMtiParent": 1,
        },
    )
    assert extension.called is False
    assert aliases == ["other"]
    assert lifecycle == [("enter", "other"), ("exit", "other")]
    assert parent_collection.aggregate_calls == []
    assert child_collection.aggregate_calls == []
    assert operations == ["delete:child", "delete:parent"]
    assert child.pk is None


@pytest.mark.asyncio
async def test_missing_deferred_mti_parent_raises_before_any_write(
    monkeypatch,
) -> None:
    object_id = ObjectId()
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        documents=[],
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        deleted_count=1,
        name="child",
        operations=operations,
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteMtiParent._meta.db_table: parent_collection,
            DeleteMtiChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    parent_link = DeleteMtiChild._meta.get_ancestor_link(DeleteMtiParent)
    child = DeleteMtiChild.from_db(
        "other",
        [parent_link.attname, "detail"],
        [object_id, "child"],
    )

    with pytest.raises(
        DeleteMtiParent.DoesNotExist,
        match=r"^DeleteMtiParent matching query does not exist\.$",
    ):
        await child.adelete(using="other")

    assert aliases == ["other"]
    assert lifecycle == [("enter", "other"), ("exit", "other")]
    assert operations == ["aggregate:parent"]
    assert parent_collection.cursor.close_calls == 1
    assert parent_collection.delete_many_calls == []
    assert child_collection.delete_many_calls == []
    assert child.pk == object_id


@pytest.mark.parametrize("keep_parents", [True, False])
@pytest.mark.asyncio
async def test_mti_keep_parents_matches_installed_django_proxy_behavior(
    monkeypatch,
    keep_parents,
) -> None:
    object_id = ObjectId()
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        deleted_count=1,
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        deleted_count=1,
        name="child",
        operations=operations,
    )
    related_collection = FakeDeleteCollection(
        deleted_count=1,
        name="proxy-related",
        operations=operations,
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteKeepMtiParent._meta.db_table: parent_collection,
            DeleteKeepMtiChild._meta.db_table: child_collection,
            DeleteKeepMtiProxyRelated._meta.db_table: related_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    parent_link = DeleteKeepMtiChild._meta.get_ancestor_link(DeleteKeepMtiParent)
    child = DeleteKeepMtiChild(
        id=object_id,
        name="parent",
        detail="child",
        **{parent_link.attname: object_id},
    )

    deleted = await child.adelete(
        using="other",
        keep_parents=keep_parents,
    )

    if not keep_parents:
        expected_result = (
            3,
            {
                "test_app.DeleteKeepMtiProxyRelated": 1,
                "test_app.DeleteKeepMtiChild": 1,
                "test_app.DeleteKeepMtiParent": 1,
            },
        )
        expected_operations = [
            "delete:proxy-related",
            "delete:child",
            "delete:parent",
        ]
    elif django.VERSION >= (6, 0):
        expected_result = (1, {"test_app.DeleteKeepMtiChild": 1})
        expected_operations = ["delete:child"]
    else:
        expected_result = (
            2,
            {
                "test_app.DeleteKeepMtiProxyRelated": 1,
                "test_app.DeleteKeepMtiChild": 1,
            },
        )
        expected_operations = ["delete:proxy-related", "delete:child"]

    assert deleted == expected_result
    assert aliases == ["other"]
    assert lifecycle == [("enter", "other"), ("exit", "other")]
    assert operations == expected_operations
    assert parent_collection.aggregate_calls == []
    assert child_collection.aggregate_calls == []
    assert child.pk is None
    if keep_parents:
        assert parent_collection.delete_many_calls == []
        assert child.id == object_id
        assert bool(related_collection.delete_many_calls) is (django.VERSION < (6, 0))
    else:
        assert parent_collection.delete_many_calls
        assert related_collection.delete_many_calls


@pytest.mark.asyncio
async def test_internal_materialization_repins_custom_related_queryset_alias(
    monkeypatch,
) -> None:
    import django_asyncquire.deletion as async_deletion

    parent_id = ObjectId()
    child_id = ObjectId()
    parent_collection = FakeDeleteCollection(deleted_count=1)
    child_collection = FakeDeleteCollection(
        documents=[{"_id": child_id, "parent_id": parent_id}],
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteProtectParent._meta.db_table: parent_collection,
            DeleteProtectChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    original_related_objects = async_deletion.AsyncCollector.related_objects
    original_iterate_models = async_deletion.aiterate_models
    materialized_aliases: list[str] = []
    materialized_clients: list[object] = []

    def wrong_alias_related_objects(collector, *args, **kwargs):
        return original_related_objects(collector, *args, **kwargs).using("other")

    def inspect_pinned_materialization(queryset, client, chunk_size):
        materialized_aliases.append(queryset.db)
        materialized_clients.append(client)
        return original_iterate_models(queryset, client, chunk_size)

    monkeypatch.setattr(
        async_deletion.AsyncCollector,
        "related_objects",
        wrong_alias_related_objects,
    )
    monkeypatch.setattr(
        async_deletion,
        "aiterate_models",
        inspect_pinned_materialization,
    )
    parent = DeleteProtectParent(id=parent_id, name="parent")

    with pytest.raises(ProtectedError) as error:
        await parent.adelete(using="default")

    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert materialized_aliases == ["default"]
    assert len({id(client) for client in materialized_clients}) == 1
    assert {instance._state.db for instance in error.value.protected_objects} == {
        "default"
    }
    assert parent.pk == parent_id
    assert parent_collection.delete_many_calls == []
    assert child_collection.delete_many_calls == []


@pytest.mark.asyncio
async def test_related_manager_delete_preserves_known_parent_identity(
    monkeypatch,
) -> None:
    parent_id = ObjectId()
    child_id = ObjectId()
    operations: list[str] = []
    child_collection = FakeDeleteCollection(
        deleted_count=1,
        documents=[
            {
                "_id": child_id,
                "parent_id": parent_id,
                "name": "child",
            }
        ],
        name="child",
        operations=operations,
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {DeleteKnownChild._meta.db_table: child_collection},
    )
    install_native_delete_tripwires(monkeypatch)
    parent = DeleteKnownParent(id=parent_id, name="parent")
    parent._state.adding = False
    parent._state.db = "other"
    queryset = parent.children.only("id", "name").using("other")
    relation = DeleteKnownChild._meta.get_field("parent")
    assert queryset._known_related_objects == {
        relation: {parent_id: parent},
    }
    observed: list[DeleteKnownChild] = []

    async def receive_pre(instance, **kwargs):
        assert relation.is_cached(instance)
        assert instance.parent is parent
        observed.append(instance)

    pre_delete.connect(
        receive_pre,
        sender=DeleteKnownChild,
        weak=False,
        dispatch_uid="asyncquire-known-related-parent",
    )
    try:
        deleted = await queryset.adelete()
    finally:
        pre_delete.disconnect(
            sender=DeleteKnownChild,
            dispatch_uid="asyncquire-known-related-parent",
        )

    assert deleted == (1, {"test_app.DeleteKnownChild": 1})
    assert aliases == ["other"]
    assert lifecycle == [("enter", "other"), ("exit", "other")]
    assert operations == ["aggregate:child", "delete:child"]
    assert child_collection.cursor.close_calls == 1
    assert len(observed) == 1
    assert observed[0].pk is None
    assert parent.pk == parent_id


@pytest.mark.parametrize("fail_parent_delete", [False, True])
@pytest.mark.asyncio
async def test_diamond_cascade_deduplicates_and_clears_only_after_total_success(
    monkeypatch,
    fail_parent_delete,
) -> None:
    root_id = ObjectId()
    left_id = ObjectId()
    right_id = ObjectId()
    shared_id = ObjectId()
    operations: list[str] = []
    shared_document = {
        "_id": shared_id,
        "left_id": left_id,
        "right_id": right_id,
    }
    root_collection = FakeDeleteCollection(
        deleted_count=1,
        error=(
            OperationFailure("late parent delete failed")
            if fail_parent_delete
            else None
        ),
        name="root",
        operations=operations,
    )
    left_collection = FakeDeleteCollection(
        deleted_count=1,
        documents=[{"_id": left_id, "root_id": root_id}],
        name="left",
        operations=operations,
    )
    right_collection = FakeDeleteCollection(
        deleted_count=1,
        documents=[{"_id": right_id, "root_id": root_id}],
        name="right",
        operations=operations,
    )
    shared_collection = FakeDeleteCollection(
        deleted_count=1,
        document_batches=[[shared_document], [shared_document]],
        name="shared",
        operations=operations,
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteDiamondRoot._meta.db_table: root_collection,
            DeleteDiamondLeft._meta.db_table: left_collection,
            DeleteDiamondRight._meta.db_table: right_collection,
            DeleteDiamondShared._meta.db_table: shared_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    root = DeleteDiamondRoot(id=root_id, name="root")
    captured: list[object] = []
    post_signal_pks: list[ObjectId] = []
    senders = (
        DeleteDiamondRoot,
        DeleteDiamondLeft,
        DeleteDiamondRight,
        DeleteDiamondShared,
    )

    async def receive_pre(instance, **kwargs):
        captured.append(instance)

    async def receive_post(instance, **kwargs):
        assert instance.pk is not None
        post_signal_pks.append(instance.pk)

    for sender in senders:
        pre_delete.connect(
            receive_pre,
            sender=sender,
            weak=False,
            dispatch_uid=f"asyncquire-diamond-pre-{sender.__name__}",
        )
        post_delete.connect(
            receive_post,
            sender=sender,
            weak=False,
            dispatch_uid=f"asyncquire-diamond-post-{sender.__name__}",
        )
    try:
        if fail_parent_delete:
            with pytest.raises(
                DatabaseError,
                match=r"^DjangoAsyncQuire async delete failed\.$",
            ):
                await root.adelete(using="other")
        else:
            deleted = await root.adelete(using="other")
    finally:
        for sender in senders:
            pre_delete.disconnect(
                sender=sender,
                dispatch_uid=f"asyncquire-diamond-pre-{sender.__name__}",
            )
            post_delete.disconnect(
                sender=sender,
                dispatch_uid=f"asyncquire-diamond-post-{sender.__name__}",
            )

    assert aliases == ["other"]
    assert lifecycle == [("enter", "other"), ("exit", "other")]
    assert len([obj for obj in captured if isinstance(obj, DeleteDiamondShared)]) == 1
    delete_operations = [
        operation for operation in operations if operation.startswith("delete:")
    ]
    assert delete_operations[0] == "delete:shared"
    assert set(delete_operations[1:3]) == {"delete:left", "delete:right"}
    assert delete_operations[3] == "delete:root"
    assert len(shared_collection.aggregate_calls) == 2
    assert len(captured) == 4
    if fail_parent_delete:
        assert all(instance.pk is not None for instance in captured)
        assert post_signal_pks[0] == shared_id
        assert set(post_signal_pks[1:]) == {left_id, right_id}
    else:
        assert deleted == (
            4,
            {
                "test_app.DeleteDiamondShared": 1,
                "test_app.DeleteDiamondLeft": 1,
                "test_app.DeleteDiamondRight": 1,
                "test_app.DeleteDiamondRoot": 1,
            },
        )
        assert all(instance.pk is None for instance in captured)
        assert post_signal_pks[0] == shared_id
        assert set(post_signal_pks[1:3]) == {left_id, right_id}
        assert post_signal_pks[3] == root_id


@pytest.mark.parametrize("overlap", [False, True])
@pytest.mark.asyncio
async def test_restrict_overlap_with_cascade_fast_delete_matches_django(
    monkeypatch,
    overlap,
) -> None:
    root_id = ObjectId()
    branch_id = ObjectId()
    restricted_id = ObjectId()
    operations: list[str] = []
    restricted_document = {
        "_id": restricted_id,
        "root_id": root_id,
        "branch_id": branch_id,
    }
    root_collection = FakeDeleteCollection(
        deleted_count=1,
        name="root",
        operations=operations,
    )
    branch_collection = FakeDeleteCollection(
        deleted_count=1,
        documents=([{"_id": branch_id, "root_id": root_id}] if overlap else []),
        name="branch",
        operations=operations,
    )
    restricted_collection = FakeDeleteCollection(
        deleted_count=1,
        document_batches=(
            [[restricted_document], [restricted_document]]
            if overlap
            else [[restricted_document]]
        ),
        name="restricted",
        operations=operations,
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteOverlapRoot._meta.db_table: root_collection,
            DeleteOverlapBranch._meta.db_table: branch_collection,
            DeleteOverlapRestricted._meta.db_table: restricted_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    root = DeleteOverlapRoot(id=root_id, name="root")

    if overlap:
        deleted = await root.adelete()
    else:
        with pytest.raises(RestrictedError) as error:
            await root.adelete()

    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    if overlap:
        assert deleted == (
            3,
            {
                "test_app.DeleteOverlapRestricted": 1,
                "test_app.DeleteOverlapBranch": 1,
                "test_app.DeleteOverlapRoot": 1,
            },
        )
        assert [
            operation for operation in operations if operation.startswith("delete:")
        ] == ["delete:restricted", "delete:branch", "delete:root"]
        assert len(restricted_collection.aggregate_calls) == 2
        assert root.pk is None
    else:
        assert {instance.pk for instance in error.value.restricted_objects} == {
            restricted_id
        }
        assert not any(
            operation.startswith(("update:", "delete:")) for operation in operations
        )
        assert root.pk == root_id


@pytest.mark.asyncio
async def test_set_callable_evaluates_once_and_updates_child_natively(
    monkeypatch,
) -> None:
    parent_id = ObjectId()
    child_id = ObjectId()
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        deleted_count=1,
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        matched_count=1,
        documents=[{"_id": child_id, "parent_id": parent_id}],
        name="child",
        operations=operations,
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteCallableSetParent._meta.db_table: parent_collection,
            DeleteCallableSetChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    DELETE_SET_CALLS.clear()
    parent = DeleteCallableSetParent(id=parent_id, name="parent")

    try:
        deleted = await parent.adelete()
    finally:
        calls = list(DELETE_SET_CALLS)
        DELETE_SET_CALLS.clear()

    assert deleted == (1, {"test_app.DeleteCallableSetParent": 1})
    assert calls == [DELETE_SET_TARGET_ID]
    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert operations == ["aggregate:child", "update:child", "delete:parent"]
    assert child_collection.update_many_calls == [
        (
            {"_id": {"$in": (child_id,)}},
            [
                {
                    "$set": {
                        "parent_id": {
                            "$literal": DELETE_SET_TARGET_ID,
                        }
                    }
                }
            ],
            {},
        )
    ]
    assert parent.pk is None


@pytest.mark.asyncio
async def test_lazy_set_updates_avoid_hydration_and_combine_or_queries(
    monkeypatch,
) -> None:
    import django_asyncquire.deletion as async_deletion

    parent_ids = [ObjectId(), ObjectId()]
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        deleted_count=2,
        documents=[
            {"_id": object_id, "name": f"parent-{index}"}
            for index, object_id in enumerate(parent_ids)
        ],
        name="parent",
        operations=operations,
    )
    constant_collection = FakeDeleteCollection(
        matched_count=2,
        name="constant",
        operations=operations,
    )
    null_collection = FakeDeleteCollection(
        matched_count=2,
        name="null",
        operations=operations,
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteLazyParent._meta.db_table: parent_collection,
            DeleteLazyConstantChild._meta.db_table: constant_collection,
            DeleteLazyNullChild._meta.db_table: null_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    original_get_batches = async_deletion.AsyncCollector.get_del_batches
    lazy_fields = {
        DeleteLazyConstantChild._meta.get_field("parent"),
        DeleteLazyNullChild._meta.get_field("parent"),
    }

    def split_lazy_batches(collector, objects, fields):
        if fields[0] in lazy_fields:
            return [[obj] for obj in objects]
        return original_get_batches(collector, objects, fields)

    monkeypatch.setattr(
        async_deletion.AsyncCollector,
        "get_del_batches",
        split_lazy_batches,
    )

    deleted = await DeleteLazyParent.objects.filter(pk__in=parent_ids).adelete()

    assert deleted == (2, {"test_app.DeleteLazyParent": 2})
    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert constant_collection.aggregate_calls == []
    assert null_collection.aggregate_calls == []
    assert len(constant_collection.update_many_calls) == 1
    assert len(null_collection.update_many_calls) == 1
    expected_criteria = {
        "$or": [
            {"parent_id": {"$in": (parent_ids[0],)}},
            {"parent_id": {"$in": (parent_ids[1],)}},
        ]
    }
    assert constant_collection.update_many_calls == [
        (
            expected_criteria,
            [
                {
                    "$set": {
                        "parent_id": {
                            "$literal": DELETE_LAZY_SET_TARGET_ID,
                        }
                    }
                }
            ],
            {},
        )
    ]
    assert null_collection.update_many_calls == [
        (
            expected_criteria,
            [{"$set": {"parent_id": {"$literal": None}}}],
            {},
        )
    ]
    assert operations == [
        "aggregate:parent",
        "update:constant",
        "update:null",
        "delete:parent",
    ]


@pytest.mark.asyncio
async def test_empty_nonfast_nullable_cascade_has_no_child_write(
    monkeypatch,
) -> None:
    parent_id = ObjectId()
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        deleted_count=1,
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        name="child",
        operations=operations,
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteEmptyCascadeParent._meta.db_table: parent_collection,
            DeleteEmptyCascadeChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    child_signals: list[object] = []

    async def receive_child_pre(instance, **kwargs):
        child_signals.append(instance)

    pre_delete.connect(
        receive_child_pre,
        sender=DeleteEmptyCascadeChild,
        weak=False,
        dispatch_uid="asyncquire-empty-cascade-child",
    )
    parent = DeleteEmptyCascadeParent(id=parent_id, name="parent")
    try:
        deleted = await parent.adelete()
    finally:
        pre_delete.disconnect(
            sender=DeleteEmptyCascadeChild,
            dispatch_uid="asyncquire-empty-cascade-child",
        )

    assert deleted == (1, {"test_app.DeleteEmptyCascadeParent": 1})
    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert operations == ["aggregate:child", "delete:parent"]
    assert child_signals == []
    assert child_collection.aggregate_calls
    assert child_collection.update_many_calls == []
    assert child_collection.delete_many_calls == []
    assert parent.pk is None


@pytest.mark.asyncio
async def test_201_filtered_set_default_children_update_in_bare_pk_batches(
    monkeypatch,
) -> None:
    parent_id = ObjectId()
    child_ids = [ObjectId(f"{value:024x}") for value in range(1_000, 1_201)]
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        deleted_count=1,
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        documents=[
            {
                "_id": child_id,
                "parent_id": parent_id,
                "active": True,
            }
            for child_id in child_ids
        ],
        matched_counts=[100, 100, 1],
        name="child",
        operations=operations,
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteFilteredDefaultParent._meta.db_table: parent_collection,
            DeleteFilteredDefaultChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    parent = DeleteFilteredDefaultParent(id=parent_id, name="parent")

    deleted = await parent.adelete(using="other")

    assert deleted == (1, {"test_app.DeleteFilteredDefaultParent": 1})
    assert aliases == ["other"]
    assert lifecycle == [("enter", "other"), ("exit", "other")]
    assert child_collection.aggregate_calls[0][0][0] == {
        "$match": {
            "$and": [
                {"active": True},
                {"parent_id": {"$in": (parent_id,)}},
            ]
        }
    }
    assert len(child_collection.update_many_calls) == 3
    update_batches = [
        call[0]["_id"]["$in"] for call in child_collection.update_many_calls
    ]
    assert [len(batch) for batch in update_batches] == [100, 100, 1]
    assert {object_id for batch in update_batches for object_id in batch} == set(
        child_ids
    )
    assert all(
        set(criteria) == {"_id"}
        for criteria, _update, _options in child_collection.update_many_calls
    )
    assert all(
        update
        == [
            {
                "$set": {
                    "parent_id": {
                        "$literal": DELETE_FILTERED_DEFAULT_TARGET_ID,
                    }
                }
            }
        ]
        for _criteria, update, _options in child_collection.update_many_calls
    )
    assert child_collection.delete_many_calls == []
    assert operations == [
        "aggregate:child",
        "update:child",
        "update:child",
        "update:child",
        "delete:parent",
    ]
    assert parent.pk is None


@pytest.mark.asyncio
async def test_201_collected_children_delete_in_exact_native_batches(
    monkeypatch,
) -> None:
    parent_id = ObjectId()
    child_ids = [ObjectId(f"{value:024x}") for value in range(2_000, 2_201)]
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        deleted_count=1,
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        deleted_counts=[100, 100, 1],
        documents=[
            {
                "_id": child_id,
                "parent_id": parent_id,
                "name": f"child-{index}",
            }
            for index, child_id in enumerate(child_ids)
        ],
        name="child",
        operations=operations,
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteCascadeParent._meta.db_table: parent_collection,
            DeleteCascadeChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    parent = DeleteCascadeParent(id=parent_id, name="parent")
    pre_signal_pks: list[ObjectId] = []
    collected_children: list[DeleteCascadeChild] = []

    async def receive_child_pre(instance, **kwargs):
        pre_signal_pks.append(instance.pk)
        collected_children.append(instance)

    pre_delete.connect(
        receive_child_pre,
        sender=DeleteCascadeChild,
        weak=False,
        dispatch_uid="asyncquire-201-collected-children",
    )
    try:
        deleted = await parent.adelete(using="other")
    finally:
        pre_delete.disconnect(
            sender=DeleteCascadeChild,
            dispatch_uid="asyncquire-201-collected-children",
        )

    assert deleted == (
        202,
        {
            "test_app.DeleteCascadeChild": 201,
            "test_app.DeleteCascadeParent": 1,
        },
    )
    assert aliases == ["other"]
    assert lifecycle == [("enter", "other"), ("exit", "other")]
    assert pre_signal_pks == child_ids
    assert len(child_collection.delete_many_calls) == 3
    child_batches = [
        criteria["_id"]["$in"]
        for criteria, _options in child_collection.delete_many_calls
    ]
    assert [len(batch) for batch in child_batches] == [100, 100, 1]
    assert [object_id for batch in child_batches for object_id in batch] == list(
        reversed(child_ids)
    )
    assert operations[-4:] == [
        "delete:child",
        "delete:child",
        "delete:child",
        "delete:parent",
    ]
    assert all(child.pk is None for child in collected_children)
    assert parent.pk is None


@pytest.mark.asyncio
async def test_zero_fast_queryset_delete_returns_empty_model_counts(
    monkeypatch,
) -> None:
    collection = FakeDeleteCollection(deleted_count=0)
    aliases, lifecycle = install_delete_client(monkeypatch, collection)
    install_native_delete_tripwires(monkeypatch)

    deleted = await Event.objects.filter(kind="missing").adelete()

    assert deleted == (0, {})
    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert collection.aggregate_calls == []
    assert collection.delete_many_calls == [({"kind": "missing"}, {})]


@pytest.mark.asyncio
async def test_zero_related_fast_delete_omits_related_model_label(
    monkeypatch,
) -> None:
    parent_id = ObjectId()
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        deleted_count=1,
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        deleted_count=0,
        name="child",
        operations=operations,
    )
    install_delete_client(
        monkeypatch,
        {
            DeleteCascadeParent._meta.db_table: parent_collection,
            DeleteCascadeChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    parent = DeleteCascadeParent(id=parent_id, name="parent")

    deleted = await parent.adelete()

    assert deleted == (1, {"test_app.DeleteCascadeParent": 1})
    assert operations == ["delete:child", "delete:parent"]
    assert child_collection.aggregate_calls == []
    assert parent.pk is None


@pytest.mark.asyncio
async def test_zero_general_delete_still_posts_and_clears_collected_pks(
    monkeypatch,
) -> None:
    first_id = ObjectId("000000000000000000001000")
    second_id = ObjectId("000000000000000000002000")
    collection = FakeDeleteCollection(
        deleted_count=0,
        documents=[
            {"_id": first_id, "kind": "zero"},
            {"_id": second_id, "kind": "zero"},
        ],
    )
    install_delete_client(monkeypatch, collection)
    install_native_delete_tripwires(monkeypatch)
    post_pks: list[ObjectId] = []
    posted: list[Event] = []

    async def receive_post(instance, **kwargs):
        post_pks.append(instance.pk)
        posted.append(instance)

    post_delete.connect(
        receive_post,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-zero-general-post",
    )
    try:
        deleted = await Event.objects.filter(kind="zero").adelete()
    finally:
        post_delete.disconnect(
            sender=Event,
            dispatch_uid="asyncquire-zero-general-post",
        )

    assert deleted == (0, {})
    assert post_pks == [second_id, first_id]
    assert all(instance.pk is None for instance in posted)
    assert collection.delete_many_calls == [
        ({"_id": {"$in": (second_id, first_id)}}, {})
    ]


@pytest.mark.asyncio
async def test_cross_model_signal_order_wraps_confirmed_native_writes(
    monkeypatch,
) -> None:
    parent_id = ObjectId("000000000000000000003000")
    first_child_id = ObjectId("000000000000000000003001")
    second_child_id = ObjectId("000000000000000000003002")
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        deleted_count=1,
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        deleted_count=2,
        documents=[
            {
                "_id": second_child_id,
                "parent_id": parent_id,
                "name": "second",
            },
            {
                "_id": first_child_id,
                "parent_id": parent_id,
                "name": "first",
            },
        ],
        name="child",
        operations=operations,
    )
    aliases, _lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteCascadeParent._meta.db_table: parent_collection,
            DeleteCascadeChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    parent = DeleteCascadeParent(id=parent_id, name="parent")
    payloads: list[tuple[str, type[object], str, object]] = []

    async def receive_pre(sender, instance, using, origin, **kwargs):
        operations.append(f"pre:{sender.__name__}:{instance.pk}")
        payloads.append(("pre", sender, using, origin))

    async def receive_post(sender, instance, using, origin, **kwargs):
        operations.append(f"post:{sender.__name__}:{instance.pk}")
        payloads.append(("post", sender, using, origin))

    senders = (DeleteCascadeParent, DeleteCascadeChild)
    for sender in senders:
        pre_delete.connect(
            receive_pre,
            sender=sender,
            weak=False,
            dispatch_uid=f"asyncquire-order-pre-{sender.__name__}",
        )
        post_delete.connect(
            receive_post,
            sender=sender,
            weak=False,
            dispatch_uid=f"asyncquire-order-post-{sender.__name__}",
        )
    try:
        deleted = await parent.adelete(using="other")
    finally:
        for sender in senders:
            pre_delete.disconnect(
                sender=sender,
                dispatch_uid=f"asyncquire-order-pre-{sender.__name__}",
            )
            post_delete.disconnect(
                sender=sender,
                dispatch_uid=f"asyncquire-order-post-{sender.__name__}",
            )

    assert deleted == (
        3,
        {
            "test_app.DeleteCascadeChild": 2,
            "test_app.DeleteCascadeParent": 1,
        },
    )
    assert operations == [
        "aggregate:child",
        f"pre:DeleteCascadeChild:{first_child_id}",
        f"pre:DeleteCascadeChild:{second_child_id}",
        f"pre:DeleteCascadeParent:{parent_id}",
        "delete:child",
        f"post:DeleteCascadeChild:{second_child_id}",
        f"post:DeleteCascadeChild:{first_child_id}",
        "delete:parent",
        f"post:DeleteCascadeParent:{parent_id}",
    ]
    assert aliases == ["other"]
    assert all(using == "other" for _, _, using, _ in payloads)
    assert all(origin is parent for _, _, _, origin in payloads)


@pytest.mark.asyncio
async def test_pre_delete_pk_mutation_changes_compiled_delete_batch(
    monkeypatch,
) -> None:
    original_id = ObjectId()
    mutated_id = ObjectId()
    collection = FakeDeleteCollection(deleted_count=1)
    install_delete_client(monkeypatch, collection)
    install_native_delete_tripwires(monkeypatch)
    instance = Event(id=original_id, kind="mutate")
    post_pks: list[ObjectId] = []

    async def mutate_pk(instance, **kwargs):
        instance.pk = mutated_id

    async def receive_post(instance, **kwargs):
        post_pks.append(instance.pk)

    pre_delete.connect(
        mutate_pk,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-mutate-delete-pk",
    )
    post_delete.connect(
        receive_post,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-mutate-delete-post",
    )
    try:
        deleted = await instance.adelete(using="other")
    finally:
        pre_delete.disconnect(
            sender=Event,
            dispatch_uid="asyncquire-mutate-delete-pk",
        )
        post_delete.disconnect(
            sender=Event,
            dispatch_uid="asyncquire-mutate-delete-post",
        )

    assert deleted == (1, {"test_app.Event": 1})
    assert collection.delete_many_calls == [({"_id": {"$in": (mutated_id,)}}, {})]
    assert post_pks == [mutated_id]
    assert instance.pk is None


@pytest.mark.asyncio
async def test_later_delete_batch_failure_stops_and_preserves_all_collected_pks(
    monkeypatch,
) -> None:
    object_ids = [ObjectId(f"{value:024x}") for value in range(3_000, 3_201)]
    secret = "mongodb://batch-user:batch-password@localhost/private-delete"
    collection = FakeDeleteCollection(
        deleted_counts=[100],
        delete_errors=[None, OperationFailure(secret), None],
        documents=[{"_id": object_id, "kind": "batch"} for object_id in object_ids],
    )
    aliases, lifecycle = install_delete_client(monkeypatch, collection)
    install_native_delete_tripwires(monkeypatch)
    collected: list[Event] = []
    post_calls: list[Event] = []

    async def receive_pre(instance, **kwargs):
        collected.append(instance)

    async def receive_post(instance, **kwargs):
        post_calls.append(instance)

    pre_delete.connect(
        receive_pre,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-later-batch-pre",
    )
    post_delete.connect(
        receive_post,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-later-batch-post",
    )
    try:
        with pytest.raises(DatabaseError) as error:
            await Event.objects.filter(kind="batch").adelete()
    finally:
        pre_delete.disconnect(
            sender=Event,
            dispatch_uid="asyncquire-later-batch-pre",
        )
        post_delete.disconnect(
            sender=Event,
            dispatch_uid="asyncquire-later-batch-post",
        )

    assert str(error.value) == "DjangoAsyncQuire async delete failed."
    assert "batch-user" not in str(error.value)
    assert "batch-password" not in str(error.value)
    assert "private-delete" not in str(error.value)
    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert len(collection.delete_many_calls) == 2
    assert [
        len(criteria["_id"]["$in"])
        for criteria, _options in collection.delete_many_calls
    ] == [100, 100]
    assert len(collected) == 201
    assert all(instance.pk is not None for instance in collected)
    assert post_calls == []


@pytest.mark.asyncio
async def test_private_collector_extension_rejected_before_discovery_or_writes(
    monkeypatch,
) -> None:
    class PrivateCollectorExtension(models.Field):
        called = False

        def bulk_related_objects(self, objects, using):
            self.called = True
            raise AssertionError("private collector extension was called")

    parent_id = ObjectId()
    extension = PrivateCollectorExtension()
    extension.set_attributes_from_name("private_extension")
    extension.model = DeleteProtectParent
    options = DeleteProtectParent._meta
    original_private_fields = options.private_fields
    options.private_fields = [*original_private_fields, extension]
    options.apps.clear_cache()
    parent_collection = FakeDeleteCollection(deleted_count=1)
    child_collection = FakeDeleteCollection()
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteProtectParent._meta.db_table: parent_collection,
            DeleteProtectChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    parent = DeleteProtectParent(id=parent_id, name="parent")

    try:
        with pytest.raises(
            NotSupportedError,
            match=(
                r"^Private relation collector extensions aren't supported by "
                r"native async deletion\.$"
            ),
        ):
            await parent.adelete()
    finally:
        options.private_fields = original_private_fields
        options.apps.clear_cache()

    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert extension.called is False
    assert child_collection.aggregate_calls == []
    assert child_collection.update_many_calls == []
    assert child_collection.delete_many_calls == []
    assert parent_collection.delete_many_calls == []
    assert parent.pk == parent_id


@pytest.mark.asyncio
async def test_private_extension_queryset_rejected_before_materialization(
    monkeypatch,
) -> None:
    class PrivateCollectorExtension(models.Field):
        called = False

        def bulk_related_objects(self, objects, using):
            self.called = True
            raise AssertionError("private collector extension was called")

    parent_id = ObjectId()
    extension = PrivateCollectorExtension()
    extension.set_attributes_from_name("private_extension")
    extension.model = DeleteProtectParent
    extension.concrete = False
    options = DeleteProtectParent._meta
    original_private_fields = options.private_fields
    options.private_fields = [*original_private_fields, extension]
    options.apps.clear_cache()
    parent_collection = FakeDeleteCollection(
        documents=[{"_id": parent_id, "name": "parent"}],
    )
    child_collection = FakeDeleteCollection(
        documents=[{"_id": ObjectId(), "parent_id": parent_id}],
    )
    install_delete_client(
        monkeypatch,
        {
            DeleteProtectParent._meta.db_table: parent_collection,
            DeleteProtectChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)

    try:
        with pytest.raises(
            NotSupportedError,
            match=(
                r"^Private relation collector extensions aren't supported by "
                r"native async deletion\.$"
            ),
        ):
            await DeleteProtectParent.objects.filter(pk=parent_id).adelete()
    finally:
        options.private_fields = original_private_fields
        options.apps.clear_cache()

    assert extension.called is False
    assert parent_collection.aggregate_calls == []
    assert child_collection.aggregate_calls == []
    assert parent_collection.delete_many_calls == []
    assert child_collection.update_many_calls == []
    assert child_collection.delete_many_calls == []


@pytest.mark.asyncio
async def test_cpu_only_custom_on_delete_schedules_native_field_update(
    monkeypatch,
) -> None:
    parent_id = ObjectId()
    child_id = ObjectId()
    operations: list[str] = []
    parent_collection = FakeDeleteCollection(
        deleted_count=1,
        name="parent",
        operations=operations,
    )
    child_collection = FakeDeleteCollection(
        matched_count=1,
        documents=[{"_id": child_id, "parent_id": parent_id}],
        name="child",
        operations=operations,
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteCpuHandlerParent._meta.db_table: parent_collection,
            DeleteCpuHandlerChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    DELETE_CPU_HANDLER_CALLS.clear()
    parent = DeleteCpuHandlerParent(id=parent_id, name="parent")

    try:
        deleted = await parent.adelete(using="other")
    finally:
        calls = list(DELETE_CPU_HANDLER_CALLS)
        DELETE_CPU_HANDLER_CALLS.clear()

    assert deleted == (1, {"test_app.DeleteCpuHandlerParent": 1})
    assert calls == ["other"]
    assert aliases == ["other"]
    assert lifecycle == [("enter", "other"), ("exit", "other")]
    assert operations == ["aggregate:child", "update:child", "delete:parent"]
    assert child_collection.update_many_calls == [
        (
            {"_id": {"$in": (child_id,)}},
            [{"$set": {"parent_id": {"$literal": None}}}],
            {},
        )
    ]
    assert child_collection.delete_many_calls == []
    assert parent.pk is None


@pytest.mark.asyncio
async def test_callable_object_with_async_call_is_rejected_without_invocation(
    monkeypatch,
    recwarn,
) -> None:
    parent_id = ObjectId()
    child_collection = FakeDeleteCollection(
        documents=[{"_id": ObjectId(), "parent_id": parent_id}],
    )
    parent_collection = FakeDeleteCollection(deleted_count=1)
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteAsyncCallableParent._meta.db_table: parent_collection,
            DeleteAsyncCallableChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)
    type(ASYNC_DELETE_CALLABLE).calls = 0
    parent = DeleteAsyncCallableParent(id=parent_id, name="parent")

    with pytest.raises(
        NotSupportedError,
        match=(
            r"^Async on_delete handlers aren't supported by native async "
            r"deletion\.$"
        ),
    ):
        await parent.adelete()

    gc.collect()
    coroutine_warnings = [
        warning
        for warning in recwarn
        if issubclass(warning.category, RuntimeWarning)
        and "was never awaited" in str(warning.message)
    ]
    assert coroutine_warnings == []
    assert type(ASYNC_DELETE_CALLABLE).calls == 0
    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert len(child_collection.aggregate_calls) == 1
    assert child_collection.cursor.close_calls == 1
    assert child_collection.update_many_calls == []
    assert child_collection.delete_many_calls == []
    assert parent_collection.delete_many_calls == []
    assert parent.pk == parent_id
