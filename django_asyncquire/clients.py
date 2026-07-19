"""Async MongoDB client lifecycle management."""

from asyncio import (
    AbstractEventLoop,
    CancelledError,
    gather,
    get_running_loop,
    shield,
)
from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager
from sys import exc_info
from weakref import WeakKeyDictionary

from asgiref.sync import AsyncToSync, sync_to_async
from django.db import (
    DEFAULT_DB_ALIAS,
    DatabaseError,
    NotSupportedError,
    connections,
)
from django.db.backends.base.base import BaseDatabaseWrapper
from pymongo import AsyncMongoClient

AsyncClient = AsyncMongoClient[dict[str, object]]

_clients: WeakKeyDictionary[AbstractEventLoop, dict[str, AsyncClient]] = (
    WeakKeyDictionary()
)
_ACTIVE_TRANSACTION_ERROR = (
    "Native async database operations cannot run inside an active "
    "django-mongodb-backend transaction."
)


def _connection_for_client(alias: str) -> BaseDatabaseWrapper:
    connection = connections[alias]
    if connection.vendor != "mongodb":
        raise NotSupportedError(
            f"Database alias {alias!r} does not use django-mongodb-backend."
        )
    if connection.session is not None:
        raise NotSupportedError(_ACTIVE_TRANSACTION_ERROR)
    return connection


def _create_client(connection: BaseDatabaseWrapper) -> AsyncClient:
    return AsyncMongoClient(
        **connection.get_connection_params(),
        driver=connection._driver_info(),
    )


async def _close_clients(clients: Iterable[AsyncClient]) -> bool:
    closing = gather(
        *(client.close() for client in clients),
        return_exceptions=True,
    )
    try:
        results = await shield(closing)
    except CancelledError:
        await closing
        raise
    for result in results:
        if isinstance(result, CancelledError):
            raise result
    return any(isinstance(result, BaseException) for result in results)


@asynccontextmanager
async def client_for(
    alias: str = DEFAULT_DB_ALIAS,
) -> AsyncIterator[AsyncClient]:
    """Yield a client that is closed before the current event loop ends."""
    connection = _connection_for_client(alias)
    # asyncio.run() gets a separate async-context wrapper on the same thread.
    storage = getattr(getattr(connections, "_connections", None), "_storage", None)
    sync_connection = getattr(storage, alias, None)
    if (
        sync_connection is not connection
        and getattr(sync_connection, "session", None) is not None
    ):
        raise NotSupportedError(_ACTIVE_TRANSACTION_ERROR)
    # Django connections are thread-critical, so async_to_sync() has a
    # different wrapper. Inspect the source thread without moving database I/O.
    if (
        getattr(AsyncToSync.executors, "current", None) is not None
        and await sync_to_async(
            lambda: connections[alias].session is not None,
            thread_sensitive=True,
        )()
    ):
        raise NotSupportedError(_ACTIVE_TRANSACTION_ERROR)
    clients = _clients.get(get_running_loop())
    if clients is not None:
        if alias not in clients:
            clients[alias] = _create_client(connection)
        yield clients[alias]
        return

    client = _create_client(connection)
    try:
        yield client
    finally:
        body_error = exc_info()[1]
        try:
            close_failed = await _close_clients([client])
        except CancelledError:
            if body_error is None:
                raise
            close_failed = True
        if close_failed and body_error is None:
            raise DatabaseError("DjangoAsyncQuire client shutdown failed.")
