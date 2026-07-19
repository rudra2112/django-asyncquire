import asyncio
from weakref import WeakKeyDictionary

import pytest
from asgiref.sync import async_to_sync
from django.db import DatabaseError, NotSupportedError, connections
from django.db.utils import ConnectionDoesNotExist

import django_asyncquire.clients as clients
from tests.fakes import FakeClient, FakeConnection, FakeSQLConnection


@pytest.fixture(autouse=True)
def isolate_client_registry(monkeypatch) -> None:
    monkeypatch.setattr(clients, "_clients", WeakKeyDictionary())


@pytest.mark.asyncio
async def test_client_for_owns_client_without_lifespan(monkeypatch) -> None:
    created_clients: list[FakeClient] = []

    def make_client(**kwargs: object) -> FakeClient:
        client = FakeClient(**kwargs)
        created_clients.append(client)
        return client

    monkeypatch.setattr(
        clients,
        "connections",
        {"analytics": FakeConnection()},
        raising=False,
    )
    monkeypatch.setattr(clients, "AsyncMongoClient", make_client)

    async with clients.client_for("analytics") as client:
        assert client is created_clients[0]
        assert client.close_calls == 0

    assert client.close_calls == 1
    assert client.kwargs == {
        "host": "mongodb://example.test",
        "username": "reader",
        "driver": "driver-info",
    }


@pytest.mark.asyncio
async def test_client_for_rejects_non_mongodb_alias(monkeypatch) -> None:
    monkeypatch.setattr(
        clients,
        "connections",
        {"archive": FakeSQLConnection()},
        raising=False,
    )

    with pytest.raises(NotSupportedError, match="archive"):
        async with clients.client_for("archive"):
            pass


@pytest.mark.asyncio
async def test_client_for_retains_unknown_alias_error_before_client_access(
    monkeypatch,
) -> None:
    monkeypatch.setattr(
        clients,
        "AsyncMongoClient",
        lambda **kwargs: pytest.fail("unknown alias created an async client"),
    )

    with pytest.raises(ConnectionDoesNotExist, match="missing"):
        async with clients.client_for("missing"):
            pytest.fail("unknown alias yielded an async client")


def test_bridged_client_for_rejects_non_mongodb_alias(monkeypatch) -> None:
    monkeypatch.setattr(
        clients,
        "connections",
        {"archive": FakeSQLConnection()},
        raising=False,
    )

    async def acquire_client() -> None:
        async with clients.client_for("archive"):
            pytest.fail("non-MongoDB alias yielded a client")

    with pytest.raises(NotSupportedError, match="archive"):
        async_to_sync(acquire_client)()


@pytest.mark.asyncio
async def test_client_for_rejects_active_sync_session_before_client_access(
    monkeypatch,
) -> None:
    class ActiveSessionConnection(FakeConnection):
        session = object()

        def get_connection_params(self) -> dict[str, object]:
            raise AssertionError("active transaction read connection parameters")

    def fail_client(**kwargs: object) -> FakeClient:
        raise AssertionError("active transaction created an async client")

    monkeypatch.setattr(
        clients,
        "connections",
        {"default": ActiveSessionConnection()},
    )
    monkeypatch.setattr(clients, "AsyncMongoClient", fail_client)

    with pytest.raises(
        NotSupportedError,
        match="active django-mongodb-backend transaction",
    ) as error:
        async with clients.client_for():
            pass

    assert "object at" not in str(error.value)


def test_client_for_rejects_active_session_across_async_to_sync(monkeypatch) -> None:
    outer_connection = connections["default"]
    original_session = outer_connection.session
    outer_connection.session = object()
    monkeypatch.setattr(
        clients,
        "AsyncMongoClient",
        lambda **kwargs: pytest.fail("active transaction created an async client"),
    )

    async def acquire_client() -> None:
        assert connections["default"] is not outer_connection
        async with clients.client_for():
            pytest.fail("active transaction yielded an async client")

    try:
        with pytest.raises(
            NotSupportedError,
            match="active django-mongodb-backend transaction",
        ):
            async_to_sync(acquire_client)()
    finally:
        outer_connection.session = original_session


def test_client_for_rejects_active_session_across_asyncio_run(monkeypatch) -> None:
    outer_connection = connections["default"]
    original_session = outer_connection.session
    outer_connection.session = object()
    monkeypatch.setattr(
        clients,
        "AsyncMongoClient",
        lambda **kwargs: pytest.fail("active transaction created an async client"),
    )

    async def acquire_client() -> None:
        assert connections["default"] is not outer_connection
        async with clients.client_for():
            pytest.fail("active transaction yielded an async client")

    try:
        with pytest.raises(
            NotSupportedError,
            match="active django-mongodb-backend transaction",
        ):
            asyncio.run(acquire_client())
    finally:
        outer_connection.session = original_session


@pytest.mark.asyncio
async def test_client_for_rechecks_active_session_before_pooled_client(
    monkeypatch,
) -> None:
    class ActiveSessionConnection(FakeConnection):
        session = object()

    pooled_client = FakeClient()
    loop = asyncio.get_running_loop()
    clients._clients[loop] = {"default": pooled_client}
    monkeypatch.setattr(
        clients,
        "connections",
        {"default": ActiveSessionConnection()},
    )
    monkeypatch.setattr(
        clients,
        "AsyncMongoClient",
        lambda **kwargs: pytest.fail("pooled acquisition created a client"),
    )

    with pytest.raises(
        NotSupportedError,
        match="active django-mongodb-backend transaction",
    ):
        async with clients.client_for():
            pytest.fail("pooled client was yielded")

    assert pooled_client.close_calls == 0
    assert await clients._close_clients(clients._clients.pop(loop).values()) is False
    assert pooled_client.close_calls == 1


@pytest.mark.asyncio
async def test_client_for_allows_autocommit_owned_and_pooled(
    monkeypatch,
) -> None:
    created_clients: list[FakeClient] = []

    def make_client(**kwargs: object) -> FakeClient:
        client = FakeClient(**kwargs)
        created_clients.append(client)
        return client

    monkeypatch.setattr(
        clients,
        "connections",
        {"default": FakeConnection()},
    )
    monkeypatch.setattr(clients, "AsyncMongoClient", make_client)

    async with clients.client_for() as owned:
        pass

    loop = asyncio.get_running_loop()
    clients._clients[loop] = {}
    async with clients.client_for() as first:
        pass
    async with clients.client_for() as second:
        pass

    assert owned.close_calls == 1
    assert first is second
    assert first.close_calls == 0
    assert await clients._close_clients(clients._clients.pop(loop).values()) is False
    assert first.close_calls == 1


@pytest.mark.asyncio
async def test_operation_close_does_not_mask_query_failure(
    monkeypatch,
) -> None:
    client = FakeClient(RuntimeError("close leaked a secret"))
    monkeypatch.setattr(
        clients,
        "connections",
        {"default": FakeConnection()},
    )
    monkeypatch.setattr(
        clients,
        "AsyncMongoClient",
        lambda **kwargs: client,
    )

    with pytest.raises(RuntimeError, match="query failed"):
        async with clients.client_for():
            raise RuntimeError("query failed")

    assert client.close_calls == 1


@pytest.mark.asyncio
async def test_operation_close_failure_is_redacted(monkeypatch) -> None:
    client = FakeClient(RuntimeError("mongodb://user:secret@example.test"))
    monkeypatch.setattr(
        clients,
        "connections",
        {"default": FakeConnection()},
    )
    monkeypatch.setattr(
        clients,
        "AsyncMongoClient",
        lambda **kwargs: client,
    )

    with pytest.raises(DatabaseError, match="client shutdown failed") as error:
        async with clients.client_for():
            pass

    assert "secret" not in str(error.value)


@pytest.mark.asyncio
async def test_cancellation_waits_for_operation_close(monkeypatch) -> None:
    close_started = asyncio.Event()
    allow_close = asyncio.Event()

    class BlockingClient(FakeClient):
        async def close(self) -> None:
            close_started.set()
            await allow_close.wait()
            self.close_calls += 1

    client = BlockingClient()
    monkeypatch.setattr(
        clients,
        "connections",
        {"default": FakeConnection()},
    )
    monkeypatch.setattr(
        clients,
        "AsyncMongoClient",
        lambda **kwargs: client,
    )

    async def operation() -> None:
        async with clients.client_for():
            pass

    task = asyncio.create_task(operation())
    await close_started.wait()
    task.cancel()
    await asyncio.sleep(0)

    assert not task.done()

    allow_close.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert client.close_calls == 1


@pytest.mark.asyncio
async def test_close_returned_cancellation_remains_cancellation(
    monkeypatch,
) -> None:
    client = FakeClient(asyncio.CancelledError())
    monkeypatch.setattr(
        clients,
        "connections",
        {"default": FakeConnection()},
    )
    monkeypatch.setattr(
        clients,
        "AsyncMongoClient",
        lambda **kwargs: client,
    )

    with pytest.raises(asyncio.CancelledError):
        async with clients.client_for():
            pass

    assert client.close_calls == 1


@pytest.mark.asyncio
async def test_close_returned_cancellation_does_not_mask_body_error(
    monkeypatch,
) -> None:
    client = FakeClient(asyncio.CancelledError())
    monkeypatch.setattr(
        clients,
        "connections",
        {"default": FakeConnection()},
    )
    monkeypatch.setattr(
        clients,
        "AsyncMongoClient",
        lambda **kwargs: client,
    )

    with pytest.raises(RuntimeError, match="write failed"):
        async with clients.client_for():
            raise RuntimeError("write failed")

    assert client.close_calls == 1


@pytest.mark.asyncio
async def test_pooled_close_cancellation_still_attempts_every_client() -> None:
    cancelled = FakeClient(asyncio.CancelledError())
    ordinary = FakeClient()

    with pytest.raises(asyncio.CancelledError):
        await clients._close_clients([cancelled, ordinary])

    assert cancelled.close_calls == 1
    assert ordinary.close_calls == 1
