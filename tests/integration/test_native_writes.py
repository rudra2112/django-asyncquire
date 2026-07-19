import asyncio
import json
import os

import pytest
from asgiref.sync import async_to_sync
from asgiref.testing import ApplicationCommunicator
from bson import ObjectId
from django.core.asgi import get_asgi_application
from django.db import IntegrityError, NotSupportedError, connections
from django.db.models import F
from django.db.models import query as django_query
from django.db.models.deletion import ProtectedError, RestrictedError
from django.db.models.signals import post_delete, post_save, pre_delete, pre_save
from django.http import JsonResponse
from django.test import override_settings
from django.urls import path
from django_mongodb_backend import transaction

import django_asyncquire.clients as async_clients
import django_asyncquire.deletion as async_deletion
import django_asyncquire.models as async_models
import django_asyncquire.queryset as async_queryset
from tests.test_app.models import (
    DEFAULT_DELETE_PARENT_ID,
    DeleteCascadeChild,
    DeleteCascadeParent,
    DeleteDefaultChild,
    DeleteDefaultParent,
    DeleteNullableChild,
    DeleteNullableParent,
    DeleteProtectChild,
    DeleteProtectParent,
    DeleteRestrictChild,
    DeleteRestrictParent,
    Event,
)
from tests.test_writes import SaveAccount, SaveLifecycleEvent, SaveOrderedItem

if not os.environ.get("MONGODB_URI"):
    pytest.skip(
        "Set MONGODB_URI to run real-MongoDB integration tests.",
        allow_module_level=True,
    )

pytestmark = [
    pytest.mark.integration,
    pytest.mark.django_db(transaction=True, databases=["default", "other"]),
]


class TrackedAsyncClient:
    def __init__(self, client) -> None:
        self.client = client
        self.closed = False

    def __getitem__(self, key):
        return self.client[key]

    def __getattr__(self, name: str):
        return getattr(self.client, name)

    async def close(self) -> None:
        try:
            await self.client.close()
        finally:
            self.closed = True


def track_async_clients(monkeypatch) -> list[TrackedAsyncClient]:
    original_create_client = async_clients._create_client
    tracked: list[TrackedAsyncClient] = []

    def create_client(connection):
        client = TrackedAsyncClient(original_create_client(connection))
        tracked.append(client)
        return client

    monkeypatch.setattr(async_clients, "_create_client", create_client)
    return tracked


async def native_read_view(request):
    event = await Event.objects.aget(pk=ObjectId(request.GET["pk"]))
    return JsonResponse({"kind": event.kind})


urlpatterns = [path("native-read/", native_read_view)]


def run_with_asyncio(factory) -> None:
    asyncio.run(factory())


def run_with_async_to_sync(factory) -> None:
    async_to_sync(factory)()


@pytest.fixture(autouse=True)
def empty_event_collection():
    Event.objects.all().delete()
    Event.objects.using("other").all().delete()
    yield
    Event.objects.all().delete()
    Event.objects.using("other").all().delete()


@pytest.fixture
def write_events() -> dict[str, object]:
    literal = Event.objects.create(kind="literal-before")
    expression = Event.objects.create(kind="expression")
    return {"literal": literal.pk, "expression": expression.pk}


@pytest.fixture
def empty_ordered_collections():
    SaveOrderedItem.objects.all().delete()
    SaveAccount.objects.all().delete()
    yield
    SaveOrderedItem.objects.all().delete()
    SaveAccount.objects.all().delete()


@pytest.fixture
def empty_lifecycle_collection():
    SaveLifecycleEvent.objects.all().delete()
    yield
    SaveLifecycleEvent.objects.all().delete()


@pytest.fixture
def active_sync_session():
    connection = connections["default"]
    connection.ensure_connection()
    session = connection.connection.start_session()
    try:
        yield session
    finally:
        session.end_session()


def test_native_read_under_asyncio_run_closes_owned_client(monkeypatch) -> None:
    existing = Event.objects.create(kind="asyncio-run")
    tracked = track_async_clients(monkeypatch)

    found = asyncio.run(Event.objects.aget(pk=existing.pk))

    assert found.pk == existing.pk
    assert len(tracked) == 1
    assert tracked[0].closed is True


@pytest.mark.asyncio
async def test_native_read_through_bare_django_asgi_closes_owned_client(
    monkeypatch,
) -> None:
    existing = await Event.objects.acreate(kind="bare-asgi")
    tracked = track_async_clients(monkeypatch)
    with override_settings(ROOT_URLCONF=__name__):
        application = get_asgi_application()
        communicator = ApplicationCommunicator(
            application,
            {
                "type": "http",
                "asgi": {"version": "3.0"},
                "http_version": "1.1",
                "method": "GET",
                "scheme": "http",
                "path": "/native-read/",
                "raw_path": b"/native-read/",
                "query_string": f"pk={existing.pk}".encode(),
                "headers": [],
                "server": ("testserver", 80),
                "client": ("127.0.0.1", 12345),
            },
        )
        await communicator.send_input(
            {"type": "http.request", "body": b"", "more_body": False}
        )
        response_start = await communicator.receive_output()
        response_body = await communicator.receive_output()
        await communicator.wait()

    assert response_start["status"] == 200
    assert json.loads(response_body["body"]) == {"kind": "bare-asgi"}
    assert len(tracked) == 1
    assert tracked[0].closed is True


@pytest.mark.parametrize(
    "runner",
    [run_with_asyncio, run_with_async_to_sync],
    ids=["asyncio-run", "async-to-sync"],
)
def test_actual_backend_atomic_rejects_native_read_before_async_client(
    monkeypatch,
    runner,
) -> None:
    async def native_read() -> None:
        await Event.objects.aget(pk=ObjectId())

    monkeypatch.setattr(
        async_clients,
        "_create_client",
        lambda connection: pytest.fail("transaction created an async client"),
    )

    with transaction.atomic():
        assert connections["default"].session is not None
        with pytest.raises(
            NotSupportedError,
            match="active django-mongodb-backend transaction",
        ):
            runner(native_read)


@pytest.mark.parametrize(
    "runner",
    [run_with_asyncio, run_with_async_to_sync],
    ids=["asyncio-run", "async-to-sync"],
)
def test_actual_backend_atomic_rejects_native_write_before_async_client(
    monkeypatch,
    runner,
) -> None:
    existing = Event.objects.create(kind="before-atomic")

    async def native_write() -> None:
        await Event.objects.filter(pk=existing.pk).aupdate(kind="inside-atomic")

    monkeypatch.setattr(
        async_clients,
        "_create_client",
        lambda connection: pytest.fail("transaction created an async client"),
    )

    with transaction.atomic():
        assert connections["default"].session is not None
        with pytest.raises(
            NotSupportedError,
            match="active django-mongodb-backend transaction",
        ):
            runner(native_write)

    assert Event.objects.get(pk=existing.pk).kind == "before-atomic"


@pytest.fixture
def empty_delete_collections():
    models = (
        DeleteCascadeChild,
        DeleteProtectChild,
        DeleteRestrictChild,
        DeleteNullableChild,
        DeleteDefaultChild,
        DeleteCascadeParent,
        DeleteProtectParent,
        DeleteRestrictParent,
        DeleteNullableParent,
        DeleteDefaultParent,
    )
    for model in models:
        model.objects.all().delete()
    yield
    for model in models:
        model.objects.all().delete()


@pytest.mark.asyncio
async def test_native_literal_update_changes_real_document(write_events) -> None:
    matched = await Event.objects.filter(pk=write_events["literal"]).aupdate(
        kind="literal-after"
    )
    event = await Event.objects.aget(pk=write_events["literal"])

    assert matched == 1
    assert event.kind == "literal-after"


@pytest.mark.asyncio
async def test_native_f_update_changes_real_document(write_events) -> None:
    matched = await Event.objects.filter(pk=write_events["expression"]).aupdate(
        kind=F("kind")
    )
    event = await Event.objects.aget(pk=write_events["expression"])

    assert matched == 1
    assert event.kind == "expression"


@pytest.mark.asyncio
async def test_native_bulk_create_preserves_mixed_order_state_and_signals() -> None:
    supplied_id = ObjectId()
    signal_calls: list[str] = []

    def receive_signal(**kwargs):
        signal_calls.append("save")

    pre_save.connect(
        receive_signal,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-integration-bulk-pre",
    )
    post_save.connect(
        receive_signal,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-integration-bulk-post",
    )
    events = [
        Event(kind="generated-first"),
        Event(id=supplied_id, kind="supplied"),
        Event(kind="generated-second"),
    ]
    try:
        result = await Event.objects.abulk_create(events, batch_size=1)
    finally:
        pre_save.disconnect(
            sender=Event,
            dispatch_uid="asyncquire-integration-bulk-pre",
        )
        post_save.disconnect(
            sender=Event,
            dispatch_uid="asyncquire-integration-bulk-post",
        )

    assert all(
        actual is expected for actual, expected in zip(result, events, strict=True)
    )
    assert signal_calls == []
    assert [event.kind async for event in Event.objects.order_by("kind")] == [
        "generated-first",
        "generated-second",
        "supplied",
    ]
    assert all(isinstance(event.pk, ObjectId) for event in events)
    assert events[1].pk == supplied_id
    assert all(not event._state.adding for event in events)
    assert all(event._state.db == "default" for event in events)


@pytest.mark.asyncio
async def test_native_bulk_create_duplicate_stops_ordered_batch() -> None:
    duplicate_id = ObjectId()
    events = [
        Event(id=duplicate_id, kind="first"),
        Event(id=duplicate_id, kind="duplicate"),
        Event(kind="never"),
    ]

    with pytest.raises(IntegrityError):
        await Event.objects.abulk_create(events, batch_size=2)

    stored = await Event.objects.aget(pk=duplicate_id)
    assert stored.kind == "first"
    with pytest.raises(Event.DoesNotExist):
        await Event.objects.aget(kind="never")
    assert all(event._state.adding for event in events)


@pytest.mark.asyncio
async def test_native_bulk_update_counts_matched_rows_and_expressions() -> None:
    events = await Event.objects.abulk_create(
        [
            Event(kind="change"),
            Event(kind="unchanged"),
        ]
    )
    missing = Event(id=ObjectId(), kind="missing")
    events[0].kind = "changed"
    events[1].kind = F("kind")

    matched = await Event.objects.abulk_update(
        [*events, missing],
        ["kind"],
        batch_size=1,
    )

    assert matched == 2
    assert (await Event.objects.aget(pk=events[0].pk)).kind == "changed"
    assert (await Event.objects.aget(pk=events[1].pk)).kind == "unchanged"


@pytest.mark.asyncio
async def test_native_bulk_update_duplicate_pk_same_and_split_batches() -> None:
    event = await Event.objects.acreate(kind="original")
    first = Event(id=event.pk, kind="first")
    second = Event(id=event.pk, kind="second")

    same_batch = await Event.objects.abulk_update([first, second], ["kind"])

    assert same_batch == 1
    assert (await Event.objects.aget(pk=event.pk)).kind == "first"

    split_batches = await Event.objects.abulk_update(
        [first, second],
        ["kind"],
        batch_size=1,
    )

    assert split_batches == 2
    assert (await Event.objects.aget(pk=event.pk)).kind == "second"


@pytest.mark.asyncio
async def test_native_bulk_create_assigns_order_with_respect_to(
    empty_ordered_collections,
) -> None:
    if not hasattr(django_query.QuerySet, "_handle_order_with_respect_to"):
        pytest.skip("Django 5.2 does not assign bulk order_with_respect_to values")

    account = await SaveAccount.objects.acreate(name="bulk-order")
    prior = await SaveOrderedItem.objects.acreate(
        account_id=account.pk,
        label="prior",
    )
    first = SaveOrderedItem(account_id=account.pk, label="first")
    second = SaveOrderedItem(account_id=account.pk, label="second")

    await SaveOrderedItem.objects.abulk_create([first, second])

    assert prior._order == 0
    assert [first._order, second._order] == [1, 2]


@pytest.mark.asyncio
async def test_native_get_or_create_preserves_existing_and_create_branches() -> None:
    existing = await Event.objects.acreate(kind="existing")
    default_calls = 0

    def unused_default() -> str:
        nonlocal default_calls
        default_calls += 1
        return "unused"

    found, found_created = await Event.objects.aget_or_create(
        pk=existing.pk,
        defaults={"kind": unused_default},
    )
    created, was_created = await Event.objects.aget_or_create(
        pk=ObjectId(),
        defaults={"kind": "created"},
    )

    assert (found.pk, found.kind, found_created) == (
        existing.pk,
        "existing",
        False,
    )
    assert default_calls == 0
    assert created.kind == "created"
    assert was_created is True
    assert created._state.adding is False
    assert created._state.db == "default"


@pytest.mark.asyncio
async def test_active_sync_session_rejects_read_first_native_helper(
    monkeypatch,
    active_sync_session,
) -> None:
    connection = connections["default"]
    original_session = connection.session

    def fail_async_client(**kwargs):
        raise AssertionError("active sync session created an async client")

    monkeypatch.setattr(async_clients, "AsyncMongoClient", fail_async_client)
    connection.session = active_sync_session
    try:
        with pytest.raises(
            NotSupportedError,
            match="active django-mongodb-backend transaction",
        ):
            await Event.objects.aget_or_create(kind="session-guard")
    finally:
        connection.session = original_session


@pytest.mark.asyncio
async def test_native_get_or_create_duplicate_race_retries_unique_lookup(
    monkeypatch,
) -> None:
    shared_pk = ObjectId()
    both_inserting = asyncio.Event()
    insert_attempts = 0
    original_execute_insert = async_models.aexecute_insert

    async def synchronized_insert(*args, **kwargs):
        nonlocal insert_attempts
        insert_attempts += 1
        if insert_attempts == 1:
            await asyncio.wait_for(both_inserting.wait(), timeout=5)
        else:
            both_inserting.set()
        return await original_execute_insert(*args, **kwargs)

    monkeypatch.setattr(async_models, "aexecute_insert", synchronized_insert)

    first, second = await asyncio.gather(
        Event.objects.aget_or_create(
            pk=shared_pk,
            defaults={"kind": "first"},
        ),
        Event.objects.aget_or_create(
            pk=shared_pk,
            defaults={"kind": "second"},
        ),
    )
    stored = [event async for event in Event.objects.filter(pk=shared_pk)]

    assert insert_attempts == 2
    assert sorted([first[1], second[1]]) == [False, True]
    assert first[0].pk == second[0].pk == shared_pk
    assert first[0].kind == second[0].kind
    assert len(stored) == 1
    assert stored[0].kind in {"first", "second"}


@pytest.mark.asyncio
async def test_native_update_or_create_preserves_branch_defaults_and_hooks(
    empty_lifecycle_collection,
) -> None:
    shared_pk = ObjectId()
    update_default_calls = 0

    def update_default() -> str:
        nonlocal update_default_calls
        update_default_calls += 1
        return "updated"

    created, was_created = await SaveLifecycleEvent.objects.aupdate_or_create(
        pk=shared_pk,
        defaults={"kind": update_default},
        create_defaults={"kind": "created", "marker": "created-marker"},
    )
    updated, was_updated = await SaveLifecycleEvent.objects.aupdate_or_create(
        pk=shared_pk,
        defaults={"kind": update_default, "marker": "updated-marker"},
        create_defaults={"kind": "must-not-run"},
    )
    stored = await SaveLifecycleEvent.objects.aget(pk=shared_pk)

    assert was_created is True
    assert created.kind == "created"
    assert created.marker == "created-marker"
    assert update_default_calls == 1
    assert was_updated is False
    assert updated.kind == "updated"
    assert updated.marker == "updated-marker"
    assert updated.updated_at >= created.updated_at
    assert updated.hook_pre_save_calls == 1
    assert stored.kind == "updated"
    assert stored.marker == "updated-marker"


@pytest.mark.asyncio
async def test_native_update_or_create_concurrent_existing_updates_are_valid(
    monkeypatch,
) -> None:
    existing = await Event.objects.acreate(kind="before")
    both_loaded = asyncio.Event()
    loaded_count = 0
    original_get_or_create = async_queryset.AsyncMongoQuerySet.aget_or_create

    async def synchronized_get_or_create(queryset, *args, **kwargs):
        nonlocal loaded_count
        result = await original_get_or_create(queryset, *args, **kwargs)
        if result[1]:
            raise AssertionError("existing update unexpectedly entered create branch")
        loaded_count += 1
        if loaded_count == 1:
            await asyncio.wait_for(both_loaded.wait(), timeout=5)
        else:
            both_loaded.set()
        return result

    monkeypatch.setattr(
        async_queryset.AsyncMongoQuerySet,
        "aget_or_create",
        synchronized_get_or_create,
    )

    first, second = await asyncio.gather(
        Event.objects.aupdate_or_create(
            pk=existing.pk,
            defaults={"kind": "first"},
        ),
        Event.objects.aupdate_or_create(
            pk=existing.pk,
            defaults={"kind": "second"},
        ),
    )
    stored = [event async for event in Event.objects.filter(pk=existing.pk)]

    assert loaded_count == 2
    assert first[1] is second[1] is False
    assert {first[0].kind, second[0].kind} == {"first", "second"}
    assert len(stored) == 1
    assert stored[0].kind in {"first", "second"}


class OtherWriteRouter:
    def __init__(self) -> None:
        self.calls = 0

    def db_for_read(self, model, **hints):
        raise AssertionError("helper used read routing")

    def db_for_write(self, model, **hints):
        self.calls += 1
        if self.calls > 1:
            raise AssertionError("helper resolved the write alias more than once")
        return "other"


@pytest.mark.asyncio
async def test_native_get_or_create_honors_explicit_secondary_alias() -> None:
    shared_pk = ObjectId()

    created, was_created = await Event.objects.using("other").aget_or_create(
        pk=shared_pk,
        defaults={"kind": "explicit-other"},
    )

    assert was_created is True
    assert created._state.db == "other"
    assert (await Event.objects.using("other").aget(pk=shared_pk)).kind == (
        "explicit-other"
    )
    with pytest.raises(Event.DoesNotExist):
        await Event.objects.using("default").aget(pk=shared_pk)


@pytest.mark.asyncio
async def test_native_get_or_create_honors_write_router() -> None:
    shared_pk = ObjectId()
    router = OtherWriteRouter()

    with override_settings(DATABASE_ROUTERS=[router]):
        created, was_created = await Event.objects.aget_or_create(
            pk=shared_pk,
            defaults={"kind": "routed-other"},
        )

    assert was_created is True
    assert created._state.db == "other"
    assert router.calls == 1
    assert (await Event.objects.using("other").aget(pk=shared_pk)).kind == (
        "routed-other"
    )
    with pytest.raises(Event.DoesNotExist):
        await Event.objects.using("default").aget(pk=shared_pk)


@pytest.mark.asyncio
async def test_native_fast_queryset_delete_removes_only_real_matches() -> None:
    await Event.objects.abulk_create(
        [
            Event(kind="delete"),
            Event(kind="keep"),
            Event(kind="delete"),
        ]
    )

    deleted = await Event.objects.filter(kind="delete").adelete()

    assert deleted == (2, {Event._meta.label: 2})
    assert [event.kind async for event in Event.objects.all()] == ["keep"]


@pytest.mark.asyncio
async def test_native_instance_delete_reports_zero_and_clears_pk_after_real_noop() -> (
    None
):
    event = await Event.objects.acreate(kind="already-removed")
    event_pk = event.pk

    assert await Event.objects.filter(pk=event_pk).adelete() == (
        1,
        {Event._meta.label: 1},
    )
    assert event.pk == event_pk

    deleted = await event.adelete()

    assert deleted == (0, {Event._meta.label: 0})
    assert event.pk is None
    assert not await Event.objects.filter(pk=event_pk).aexists()


@pytest.mark.asyncio
async def test_native_delete_cascades_to_plain_related_model(
    empty_delete_collections,
) -> None:
    parent = await DeleteCascadeParent.objects.acreate(name="parent")
    await DeleteCascadeChild.objects.acreate(parent_id=parent.pk, name="child")

    deleted = await parent.adelete()

    assert deleted == (
        2,
        {
            DeleteCascadeChild._meta.label: 1,
            DeleteCascadeParent._meta.label: 1,
        },
    )
    assert parent.pk is None
    assert await DeleteCascadeChild.objects.acount() == 0
    assert await DeleteCascadeParent.objects.acount() == 0


@pytest.mark.parametrize(
    ("parent_model", "child_model", "error_type"),
    [
        (DeleteProtectParent, DeleteProtectChild, ProtectedError),
        (DeleteRestrictParent, DeleteRestrictChild, RestrictedError),
    ],
)
@pytest.mark.asyncio
async def test_native_delete_protection_leaves_real_documents_unchanged(
    empty_delete_collections,
    parent_model,
    child_model,
    error_type,
) -> None:
    parent = await parent_model.objects.acreate(name="parent")
    child = await child_model.objects.acreate(parent_id=parent.pk)
    parent_pk = parent.pk

    with pytest.raises(error_type):
        await parent.adelete()

    assert parent.pk == parent_pk
    assert await parent_model.objects.filter(pk=parent_pk).aexists()
    assert await child_model.objects.filter(pk=child.pk).aexists()


@pytest.mark.asyncio
async def test_native_delete_set_null_retains_and_updates_real_child(
    empty_delete_collections,
) -> None:
    parent = await DeleteNullableParent.objects.acreate(name="nullable")
    child = await DeleteNullableChild.objects.acreate(parent_id=parent.pk)

    deleted = await parent.adelete()
    stored_child = await DeleteNullableChild.objects.aget(pk=child.pk)

    assert deleted == (1, {DeleteNullableParent._meta.label: 1})
    assert parent.pk is None
    assert stored_child.parent_id is None


@pytest.mark.asyncio
async def test_native_delete_set_default_retains_and_updates_real_child(
    empty_delete_collections,
) -> None:
    default_parent = await DeleteDefaultParent.objects.acreate(
        id=DEFAULT_DELETE_PARENT_ID,
        name="default",
    )
    deleted_parent = await DeleteDefaultParent.objects.acreate(name="delete")
    child = await DeleteDefaultChild.objects.acreate(parent_id=deleted_parent.pk)

    deleted = await deleted_parent.adelete()
    stored_child = await DeleteDefaultChild.objects.aget(pk=child.pk)

    assert deleted == (1, {DeleteDefaultParent._meta.label: 1})
    assert deleted_parent.pk is None
    assert stored_child.parent_id == default_parent.pk == DEFAULT_DELETE_PARENT_ID
    assert await DeleteDefaultParent.objects.filter(pk=default_parent.pk).aexists()


@pytest.mark.asyncio
async def test_native_delete_signals_observe_real_database_boundary() -> None:
    event = await Event.objects.acreate(kind="signals")
    event_pk = event.pk
    queryset = Event.objects.filter(pk=event_pk)
    observations: list[tuple[str, object, bool, str, bool]] = []
    captured_instances: list[Event] = []

    async def receive_pre_delete(sender, instance, using, origin, **kwargs):
        captured_instances.append(instance)
        observations.append(
            (
                "pre",
                instance.pk,
                await Event.objects.using(using).filter(pk=instance.pk).aexists(),
                using,
                origin is queryset,
            )
        )

    async def receive_post_delete(sender, instance, using, origin, **kwargs):
        observations.append(
            (
                "post",
                instance.pk,
                await Event.objects.using(using).filter(pk=instance.pk).aexists(),
                using,
                origin is queryset,
            )
        )

    pre_delete.connect(
        receive_pre_delete,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-integration-delete-pre",
    )
    post_delete.connect(
        receive_post_delete,
        sender=Event,
        weak=False,
        dispatch_uid="asyncquire-integration-delete-post",
    )
    try:
        deleted = await queryset.adelete()
    finally:
        pre_delete.disconnect(
            sender=Event,
            dispatch_uid="asyncquire-integration-delete-pre",
        )
        post_delete.disconnect(
            sender=Event,
            dispatch_uid="asyncquire-integration-delete-post",
        )

    assert deleted == (1, {Event._meta.label: 1})
    assert observations == [
        ("pre", event_pk, True, "default", True),
        ("post", event_pk, False, "default", True),
    ]
    assert len(captured_instances) == 1
    assert captured_instances[0].pk is None


@pytest.mark.asyncio
async def test_native_delete_batches_201_collected_children(
    empty_delete_collections,
    monkeypatch,
) -> None:
    parent = await DeleteCascadeParent.objects.acreate(name="batch-parent")
    await DeleteCascadeChild.objects.abulk_create(
        [
            DeleteCascadeChild(parent_id=parent.pk, name=f"child-{index}")
            for index in range(201)
        ],
        batch_size=100,
    )
    child_batch_sizes: list[int] = []
    delete_order: list[type] = []
    original_execute_delete = async_deletion.aexecute_delete

    async def record_delete(query, using, client):
        delete_order.append(query.model)
        if query.model is DeleteCascadeChild:
            child_batch_sizes.append(len(query.where.children[0].rhs))
        return await original_execute_delete(query, using, client)

    async def disable_fast_delete(**kwargs):
        return None

    monkeypatch.setattr(async_deletion, "aexecute_delete", record_delete)
    pre_delete.connect(
        disable_fast_delete,
        sender=DeleteCascadeChild,
        weak=False,
        dispatch_uid="asyncquire-integration-delete-batches",
    )
    try:
        deleted = await parent.adelete()
    finally:
        pre_delete.disconnect(
            sender=DeleteCascadeChild,
            dispatch_uid="asyncquire-integration-delete-batches",
        )

    assert deleted == (
        202,
        {
            DeleteCascadeChild._meta.label: 201,
            DeleteCascadeParent._meta.label: 1,
        },
    )
    assert child_batch_sizes == [100, 100, 1]
    assert delete_order == [
        DeleteCascadeChild,
        DeleteCascadeChild,
        DeleteCascadeChild,
        DeleteCascadeParent,
    ]
    assert await DeleteCascadeChild.objects.acount() == 0
    assert await DeleteCascadeParent.objects.acount() == 0


@pytest.mark.asyncio
async def test_native_delete_honors_explicit_secondary_alias() -> None:
    shared_pk = ObjectId()
    await Event.objects.using("default").acreate(id=shared_pk, kind="default")
    await Event.objects.using("other").acreate(id=shared_pk, kind="other")

    deleted = await Event.objects.using("other").filter(pk=shared_pk).adelete()

    assert deleted == (1, {Event._meta.label: 1})
    assert await Event.objects.using("default").filter(pk=shared_pk).aexists()
    assert not await Event.objects.using("other").filter(pk=shared_pk).aexists()


@pytest.mark.asyncio
async def test_native_delete_honors_write_router() -> None:
    event = await Event.objects.using("other").acreate(kind="routed-delete")
    router = OtherWriteRouter()

    with override_settings(DATABASE_ROUTERS=[router]):
        deleted = await Event.objects.filter(pk=event.pk).adelete()

    assert deleted == (1, {Event._meta.label: 1})
    assert router.calls == 1
    assert not await Event.objects.using("other").filter(pk=event.pk).aexists()
