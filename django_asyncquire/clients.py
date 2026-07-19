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

from django.db import (
    DEFAULT_DB_ALIAS,
    DatabaseError,
    NotSupportedError,
    connections,
)
from pymongo import AsyncMongoClient

AsyncClient = AsyncMongoClient[dict[str, object]]

_clients: WeakKeyDictionary[AbstractEventLoop, dict[str, AsyncClient]] = (
    WeakKeyDictionary()
)


def _create_client(alias: str) -> AsyncClient:
    connection = connections[alias]
    if connection.vendor != "mongodb":
        raise NotSupportedError(
            f"Database alias {alias!r} does not use django-mongodb-backend."
        )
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
    return any(isinstance(result, BaseException) for result in results)


@asynccontextmanager
async def client_for(
    alias: str = DEFAULT_DB_ALIAS,
) -> AsyncIterator[AsyncClient]:
    """Yield a client that is closed before the current event loop ends."""
    clients = _clients.get(get_running_loop())
    if clients is not None:
        if alias not in clients:
            clients[alias] = _create_client(alias)
        yield clients[alias]
        return

    client = _create_client(alias)
    try:
        yield client
    finally:
        body_error = exc_info()[1]
        close_failed = await _close_clients([client])
        if close_failed and body_error is None:
            raise DatabaseError("DjangoAsyncQuire client shutdown failed.")
