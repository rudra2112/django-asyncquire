import asyncio
from weakref import WeakKeyDictionary

import pytest
from django.db import DatabaseError, NotSupportedError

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
