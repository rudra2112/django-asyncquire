import asyncio
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Lock
from weakref import WeakKeyDictionary

import pytest

import django_asyncquire.asgi as asgi
import django_asyncquire.clients as clients
from tests.fakes import FakeClient, FakeConnection


@pytest.fixture(autouse=True)
def isolate_client_registry(monkeypatch) -> None:
    monkeypatch.setattr(clients, "_clients", WeakKeyDictionary())


@pytest.mark.asyncio
@pytest.mark.parametrize("scope_type", ["http", "websocket"])
async def test_non_lifespan_scope_is_forwarded_unchanged(
    scope_type: str,
) -> None:
    scope = {"type": scope_type}
    calls: list[tuple[object, object, object]] = []

    async def downstream(received_scope, receive, send) -> None:
        calls.append((received_scope, receive, send))

    async def receive() -> dict[str, str]:
        return {"type": "unused"}

    async def send(message: dict[str, str]) -> None:
        raise AssertionError("unexpected response")

    await asgi.AsyncQuireLifespanMiddleware(downstream)(
        scope,
        receive,
        send,
    )

    assert calls == [(scope, receive, send)]


@pytest.mark.asyncio
async def test_lifespan_reuses_client_until_shutdown(monkeypatch) -> None:
    created_clients: list[FakeClient] = []
    acquired: list[FakeClient] = []
    sent: list[dict[str, str]] = []

    def make_client(**kwargs: object) -> FakeClient:
        client = FakeClient(**kwargs)
        created_clients.append(client)
        return client

    async def downstream(*args: object) -> None:
        raise AssertionError("lifespan was forwarded to Django")

    messages = [
        {"type": "lifespan.startup"},
        {"type": "lifespan.shutdown"},
    ]

    async def receive() -> dict[str, str]:
        message = messages.pop(0)
        if message["type"] == "lifespan.shutdown":
            async with clients.client_for() as first:
                acquired.append(first)
            async with clients.client_for() as second:
                acquired.append(second)
        return message

    async def send(message: dict[str, str]) -> None:
        sent.append(message)

    monkeypatch.setattr(
        clients,
        "connections",
        {"default": FakeConnection()},
        raising=False,
    )
    monkeypatch.setattr(clients, "AsyncMongoClient", make_client)

    await asgi.AsyncQuireLifespanMiddleware(downstream)(
        {"type": "lifespan"},
        receive,
        send,
    )

    assert acquired == [created_clients[0], created_clients[0]]
    assert created_clients[0].close_calls == 1
    assert sent == [
        {"type": "lifespan.startup.complete"},
        {"type": "lifespan.shutdown.complete"},
    ]


def test_lifespan_isolates_clients_between_overlapping_event_loops(
    monkeypatch,
) -> None:
    created_clients: list[FakeClient] = []
    acquired: list[FakeClient] = []
    loops: list[asyncio.AbstractEventLoop] = []
    registry_sizes: list[int] = []
    lock = Lock()
    both_acquired = Barrier(
        2,
        action=lambda: registry_sizes.append(len(clients._clients)),
    )

    def make_client(**kwargs: object) -> FakeClient:
        client = FakeClient(**kwargs)
        with lock:
            created_clients.append(client)
        return client

    async def run_lifespan() -> None:
        messages = [
            {"type": "lifespan.startup"},
            {"type": "lifespan.shutdown"},
        ]

        async def receive() -> dict[str, str]:
            message = messages.pop(0)
            if message["type"] == "lifespan.shutdown":
                async with clients.client_for() as client:
                    with lock:
                        loops.append(asyncio.get_running_loop())
                        acquired.append(client)
                    both_acquired.wait(timeout=5)
            return message

        async def send(message: dict[str, str]) -> None:
            pass

        await asgi.AsyncQuireLifespanMiddleware(
            lambda *args: pytest.fail("lifespan was forwarded to Django")
        )({"type": "lifespan"}, receive, send)

    monkeypatch.setattr(clients, "connections", {"default": FakeConnection()})
    monkeypatch.setattr(clients, "AsyncMongoClient", make_client)

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(asyncio.run, run_lifespan()) for _ in range(2)]
        for future in futures:
            future.result(timeout=10)

    assert loops[0] is not loops[1]
    assert registry_sizes == [2]
    assert {id(client) for client in acquired} == {
        id(client) for client in created_clients
    }
    assert len(created_clients) == 2
    assert [client.close_calls for client in created_clients] == [1, 1]
    assert not clients._clients


@pytest.mark.asyncio
async def test_lifespan_cancellation_closes_and_removes_pool(monkeypatch) -> None:
    client = FakeClient()
    acquired = asyncio.Event()
    blocked = asyncio.Event()
    receive_calls = 0

    async def receive() -> dict[str, str]:
        nonlocal receive_calls
        receive_calls += 1
        if receive_calls == 1:
            return {"type": "lifespan.startup"}
        async with clients.client_for() as pooled:
            assert pooled is client
        acquired.set()
        await blocked.wait()
        raise AssertionError("cancelled lifespan receive resumed")

    async def send(message: dict[str, str]) -> None:
        pass

    monkeypatch.setattr(clients, "connections", {"default": FakeConnection()})
    monkeypatch.setattr(clients, "AsyncMongoClient", lambda **kwargs: client)
    middleware = asgi.AsyncQuireLifespanMiddleware(
        lambda *args: pytest.fail("lifespan was forwarded to Django")
    )
    task = asyncio.create_task(middleware({"type": "lifespan"}, receive, send))
    await acquired.wait()

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert client.close_calls == 1
    assert not clients._clients


@pytest.mark.asyncio
async def test_lifespan_failure_before_startup_leaves_no_pool() -> None:
    async def downstream(*args: object) -> None:
        raise AssertionError("lifespan was forwarded to Django")

    async def receive() -> dict[str, str]:
        raise RuntimeError("receive failed")

    async def send(message: dict[str, str]) -> None:
        raise AssertionError("unexpected lifespan response")

    with pytest.raises(RuntimeError, match="receive failed"):
        await asgi.AsyncQuireLifespanMiddleware(downstream)(
            {"type": "lifespan"},
            receive,
            send,
        )

    assert not clients._clients


@pytest.mark.asyncio
async def test_lifespan_failure_after_startup_closes_pool(
    monkeypatch,
) -> None:
    client = FakeClient()
    receive_calls = 0

    async def downstream(*args: object) -> None:
        raise AssertionError("lifespan was forwarded to Django")

    async def receive() -> dict[str, str]:
        nonlocal receive_calls
        receive_calls += 1
        if receive_calls == 1:
            return {"type": "lifespan.startup"}
        async with clients.client_for():
            pass
        raise RuntimeError("receive failed")

    async def send(message: dict[str, str]) -> None:
        pass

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

    with pytest.raises(RuntimeError, match="receive failed"):
        await asgi.AsyncQuireLifespanMiddleware(downstream)(
            {"type": "lifespan"},
            receive,
            send,
        )

    assert client.close_calls == 1
    assert not clients._clients


@pytest.mark.asyncio
async def test_shutdown_attempts_every_close_and_redacts_failure(
    monkeypatch,
) -> None:
    pending_clients = [
        FakeClient(RuntimeError("mongodb://user:secret@example.test")),
        FakeClient(),
    ]
    created_clients = pending_clients.copy()
    sent: list[dict[str, str]] = []
    messages = [
        {"type": "lifespan.startup"},
        {"type": "lifespan.shutdown"},
    ]

    async def downstream(*args: object) -> None:
        raise AssertionError("lifespan was forwarded to Django")

    async def receive() -> dict[str, str]:
        message = messages.pop(0)
        if message["type"] == "lifespan.shutdown":
            async with clients.client_for("default"):
                pass
            async with clients.client_for("analytics"):
                pass
        return message

    async def send(message: dict[str, str]) -> None:
        sent.append(message)

    monkeypatch.setattr(
        clients,
        "connections",
        {
            "default": FakeConnection(),
            "analytics": FakeConnection(),
        },
    )
    monkeypatch.setattr(
        clients,
        "AsyncMongoClient",
        lambda **kwargs: pending_clients.pop(0),
    )

    await asgi.AsyncQuireLifespanMiddleware(downstream)(
        {"type": "lifespan"},
        receive,
        send,
    )

    assert [client.close_calls for client in created_clients] == [1, 1]
    assert sent[-1]["type"] == "lifespan.shutdown.failed"
    assert "secret" not in sent[-1]["message"]
    assert not clients._clients
