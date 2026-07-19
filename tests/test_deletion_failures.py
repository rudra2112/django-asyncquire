import asyncio

import pytest
from bson import ObjectId
from django.db import DatabaseError
from django.db.models.signals import post_delete, pre_delete

from tests.test_app.models import (
    DeleteCascadeChild,
    DeleteCascadeParent,
    DeleteNullableChild,
    DeleteNullableParent,
    Event,
)
from tests.test_deletion import (
    FakeDeleteCollection,
    FakeDeleteCursor,
    install_delete_client,
    install_native_delete_tripwires,
)


class CancellingDeleteCursor(FakeDeleteCursor):
    async def __anext__(self) -> dict[str, object]:
        raise asyncio.CancelledError


class CloseCancellingDeleteCursor(FakeDeleteCursor):
    async def close(self) -> None:
        self.close_calls += 1
        raise asyncio.CancelledError


@pytest.fixture
def connect_delete_signal():
    connections = []

    def connect(signal, receiver, *, sender, dispatch_uid):
        signal.connect(
            receiver,
            sender=sender,
            weak=False,
            dispatch_uid=dispatch_uid,
        )
        connections.append((signal, sender, dispatch_uid))

    yield connect

    for signal, sender, dispatch_uid in reversed(connections):
        signal.disconnect(sender=sender, dispatch_uid=dispatch_uid)


def cached_event_queryset(object_id: ObjectId, kind: str):
    queryset = Event.objects.filter(kind=kind)
    cached = Event(id=object_id, kind=kind)
    cache = [cached]
    queryset._result_cache = cache
    return queryset, cached, cache


@pytest.mark.asyncio
async def test_pre_delete_exception_preserves_state_and_prevents_writes(
    monkeypatch,
    connect_delete_signal,
) -> None:
    object_id = ObjectId()
    collection = FakeDeleteCollection(
        deleted_count=1,
        documents=[{"_id": object_id, "kind": "pre-failure"}],
    )
    aliases, lifecycle = install_delete_client(monkeypatch, collection)
    install_native_delete_tripwires(monkeypatch)
    queryset, cached, cache = cached_event_queryset(object_id, "pre-failure")
    collected = []

    async def fail_pre_delete(instance, **kwargs):
        collected.append(instance)
        raise RuntimeError("pre_delete failed")

    connect_delete_signal(
        pre_delete,
        fail_pre_delete,
        sender=Event,
        dispatch_uid="asyncquire-failure-pre-exception",
    )

    with pytest.raises(RuntimeError, match="pre_delete failed"):
        await queryset.adelete()

    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert collection.cursor.close_calls == 1
    assert collection.delete_many_calls == []
    assert collection.update_many_calls == []
    assert queryset._result_cache is cache
    assert cached.pk == object_id
    assert len(collected) == 1
    assert collected[0] is not cached
    assert collected[0].pk == object_id


@pytest.mark.asyncio
async def test_post_delete_exception_preserves_state_after_confirmed_delete(
    monkeypatch,
    connect_delete_signal,
) -> None:
    object_id = ObjectId()
    collection = FakeDeleteCollection(
        deleted_count=1,
        documents=[{"_id": object_id, "kind": "post-failure"}],
    )
    aliases, lifecycle = install_delete_client(monkeypatch, collection)
    install_native_delete_tripwires(monkeypatch)
    queryset, cached, cache = cached_event_queryset(object_id, "post-failure")
    collected = []

    async def fail_post_delete(instance, **kwargs):
        collected.append(instance)
        raise RuntimeError("post_delete failed")

    connect_delete_signal(
        post_delete,
        fail_post_delete,
        sender=Event,
        dispatch_uid="asyncquire-failure-post-exception",
    )

    with pytest.raises(RuntimeError, match="post_delete failed"):
        await queryset.adelete()

    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert collection.cursor.close_calls == 1
    assert collection.delete_many_calls == [({"_id": {"$in": (object_id,)}}, {})]
    assert queryset._result_cache is cache
    assert cached.pk == object_id
    assert len(collected) == 1
    assert collected[0] is not cached
    assert collected[0].pk == object_id


@pytest.mark.asyncio
async def test_relation_hydration_cancellation_closes_cursor_without_writes(
    monkeypatch,
    connect_delete_signal,
) -> None:
    parent_id = ObjectId()
    parent = DeleteCascadeParent(id=parent_id, name="parent")
    parent_collection = FakeDeleteCollection(name="parent")
    child_collection = FakeDeleteCollection(name="child")
    cancelling_cursor = CancellingDeleteCursor([])
    child_collection.cursor = cancelling_cursor
    child_collection.cursors = [cancelling_cursor]
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteCascadeParent._meta.db_table: parent_collection,
            DeleteCascadeChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)

    async def receive_child_pre_delete(**kwargs):
        return None

    connect_delete_signal(
        pre_delete,
        receive_child_pre_delete,
        sender=DeleteCascadeChild,
        dispatch_uid="asyncquire-failure-relation-hydration-cancel",
    )

    with pytest.raises(asyncio.CancelledError):
        await parent.adelete()

    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert cancelling_cursor.close_calls == 1
    assert child_collection.aggregate_calls
    assert child_collection.delete_many_calls == []
    assert parent_collection.delete_many_calls == []
    assert parent.pk == parent_id


@pytest.mark.asyncio
async def test_cursor_close_cancellation_remains_cancellation_without_writes(
    monkeypatch,
    connect_delete_signal,
) -> None:
    object_id = ObjectId()
    collection = FakeDeleteCollection(
        documents=[{"_id": object_id, "kind": "cursor-close-cancel"}],
    )
    cursor = CloseCancellingDeleteCursor(
        [{"_id": object_id, "kind": "cursor-close-cancel"}]
    )
    collection.cursor = cursor
    collection.cursors = [cursor]
    aliases, lifecycle = install_delete_client(monkeypatch, collection)
    install_native_delete_tripwires(monkeypatch)

    async def receive_pre_delete(**kwargs):
        return None

    connect_delete_signal(
        pre_delete,
        receive_pre_delete,
        sender=Event,
        dispatch_uid="asyncquire-failure-cursor-close-cancel",
    )

    with pytest.raises(asyncio.CancelledError):
        await Event.objects.filter(kind="cursor-close-cancel").adelete()

    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert cursor.close_calls == 1
    assert collection.delete_many_calls == []


@pytest.mark.asyncio
async def test_field_update_cancellation_stops_before_collected_delete(
    monkeypatch,
) -> None:
    parent_id = ObjectId()
    parent = DeleteNullableParent(id=parent_id, name="parent")
    parent_collection = FakeDeleteCollection(name="parent")
    child_collection = FakeDeleteCollection(
        name="child",
        update_errors=[asyncio.CancelledError()],
    )
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        {
            DeleteNullableParent._meta.db_table: parent_collection,
            DeleteNullableChild._meta.db_table: child_collection,
        },
    )
    install_native_delete_tripwires(monkeypatch)

    with pytest.raises(asyncio.CancelledError):
        await parent.adelete()

    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert len(child_collection.update_many_calls) == 1
    assert child_collection.delete_many_calls == []
    assert parent_collection.delete_many_calls == []
    assert parent.pk == parent_id


@pytest.mark.asyncio
async def test_fast_delete_cancellation_preserves_queryset_cache(
    monkeypatch,
) -> None:
    object_id = ObjectId()
    collection = FakeDeleteCollection(
        delete_errors=[asyncio.CancelledError()],
    )
    aliases, lifecycle = install_delete_client(monkeypatch, collection)
    install_native_delete_tripwires(monkeypatch)
    queryset, cached, cache = cached_event_queryset(object_id, "fast-cancel")

    with pytest.raises(asyncio.CancelledError):
        await queryset.adelete()

    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert collection.aggregate_calls == []
    assert len(collection.delete_many_calls) == 1
    assert queryset._result_cache is cache
    assert cached.pk == object_id


@pytest.mark.asyncio
async def test_collected_delete_cancellation_preserves_all_local_state(
    monkeypatch,
    connect_delete_signal,
) -> None:
    object_id = ObjectId()
    collection = FakeDeleteCollection(
        documents=[{"_id": object_id, "kind": "collected-cancel"}],
        delete_errors=[asyncio.CancelledError()],
    )
    aliases, lifecycle = install_delete_client(monkeypatch, collection)
    install_native_delete_tripwires(monkeypatch)
    queryset, cached, cache = cached_event_queryset(object_id, "collected-cancel")
    collected = []

    async def receive_pre_delete(instance, **kwargs):
        collected.append(instance)

    connect_delete_signal(
        pre_delete,
        receive_pre_delete,
        sender=Event,
        dispatch_uid="asyncquire-failure-collected-delete-cancel",
    )

    with pytest.raises(asyncio.CancelledError):
        await queryset.adelete()

    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert collection.cursor.close_calls == 1
    assert len(collection.delete_many_calls) == 1
    assert queryset._result_cache is cache
    assert cached.pk == object_id
    assert len(collected) == 1
    assert collected[0].pk == object_id


@pytest.mark.asyncio
async def test_pre_delete_cancellation_preserves_state_and_prevents_writes(
    monkeypatch,
    connect_delete_signal,
) -> None:
    object_id = ObjectId()
    collection = FakeDeleteCollection(
        documents=[{"_id": object_id, "kind": "pre-cancel"}],
    )
    aliases, lifecycle = install_delete_client(monkeypatch, collection)
    install_native_delete_tripwires(monkeypatch)
    queryset, cached, cache = cached_event_queryset(object_id, "pre-cancel")
    collected = []

    async def cancel_pre_delete(instance, **kwargs):
        collected.append(instance)
        raise asyncio.CancelledError

    connect_delete_signal(
        pre_delete,
        cancel_pre_delete,
        sender=Event,
        dispatch_uid="asyncquire-failure-pre-signal-cancel",
    )

    with pytest.raises(asyncio.CancelledError):
        await queryset.adelete()

    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert collection.cursor.close_calls == 1
    assert collection.delete_many_calls == []
    assert queryset._result_cache is cache
    assert cached.pk == object_id
    assert len(collected) == 1
    assert collected[0].pk == object_id


@pytest.mark.asyncio
async def test_post_delete_cancellation_preserves_state_after_confirmed_delete(
    monkeypatch,
    connect_delete_signal,
) -> None:
    object_id = ObjectId()
    collection = FakeDeleteCollection(
        deleted_count=1,
        documents=[{"_id": object_id, "kind": "post-cancel"}],
    )
    aliases, lifecycle = install_delete_client(monkeypatch, collection)
    install_native_delete_tripwires(monkeypatch)
    queryset, cached, cache = cached_event_queryset(object_id, "post-cancel")
    collected = []

    async def cancel_post_delete(instance, **kwargs):
        collected.append(instance)
        raise asyncio.CancelledError

    connect_delete_signal(
        post_delete,
        cancel_post_delete,
        sender=Event,
        dispatch_uid="asyncquire-failure-post-signal-cancel",
    )

    with pytest.raises(asyncio.CancelledError):
        await queryset.adelete()

    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert collection.cursor.close_calls == 1
    assert collection.delete_many_calls == [({"_id": {"$in": (object_id,)}}, {})]
    assert queryset._result_cache is cache
    assert cached.pk == object_id
    assert len(collected) == 1
    assert collected[0].pk == object_id


@pytest.mark.asyncio
async def test_success_clears_only_collector_owned_instances_and_original_cache(
    monkeypatch,
    connect_delete_signal,
) -> None:
    object_id = ObjectId()
    collection = FakeDeleteCollection(
        deleted_count=1,
        documents=[{"_id": object_id, "kind": "success"}],
    )
    aliases, lifecycle = install_delete_client(monkeypatch, collection)
    install_native_delete_tripwires(monkeypatch)
    queryset, cached, cache = cached_event_queryset(object_id, "success")
    collected = []

    async def receive_pre_delete(instance, **kwargs):
        collected.append(instance)

    connect_delete_signal(
        pre_delete,
        receive_pre_delete,
        sender=Event,
        dispatch_uid="asyncquire-failure-success-state",
    )

    deleted = await queryset.adelete()

    assert deleted == (1, {"test_app.Event": 1})
    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert collection.cursor.close_calls == 1
    assert queryset._result_cache is None
    assert cache == [cached]
    assert cached.pk == object_id
    assert len(collected) == 1
    assert collected[0] is not cached
    assert collected[0].pk is None


@pytest.mark.asyncio
async def test_single_fast_delete_state_survives_owned_client_close_failure(
    monkeypatch,
) -> None:
    object_id = ObjectId()
    instance = Event(id=object_id, kind="close-failure")
    collection = FakeDeleteCollection(deleted_count=1)
    aliases, lifecycle = install_delete_client(
        monkeypatch,
        collection,
        close_error=DatabaseError("client close failed"),
    )
    install_native_delete_tripwires(monkeypatch)

    with pytest.raises(DatabaseError, match="client close failed"):
        await instance.adelete()

    assert aliases == ["default"]
    assert lifecycle == [("enter", "default"), ("exit", "default")]
    assert collection.delete_many_calls == [({"_id": {"$in": (object_id,)}}, {})]
    assert instance.pk is None
