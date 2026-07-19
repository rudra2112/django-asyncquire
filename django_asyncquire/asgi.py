"""Optional ASGI lifespan integration for pooled async clients."""

from asyncio import get_running_loop

from asgiref.typing import (
    ASGI3Application,
    ASGIReceiveCallable,
    ASGISendCallable,
    Scope,
)

from . import clients


class AsyncQuireLifespanMiddleware:
    """Add optional pooled-client lifespan handling to an ASGI application."""

    def __init__(self, application: ASGI3Application) -> None:
        self.application = application

    async def __call__(
        self,
        scope: Scope,
        receive: ASGIReceiveCallable,
        send: ASGISendCallable,
    ) -> None:
        if scope["type"] != "lifespan":
            await self.application(scope, receive, send)
            return

        loop = get_running_loop()
        try:
            while True:
                message = await receive()
                if message["type"] == "lifespan.startup":
                    clients._clients.setdefault(loop, {})
                    await send({"type": "lifespan.startup.complete"})
                elif message["type"] == "lifespan.shutdown":
                    failed = await clients._close_clients(
                        clients._clients.pop(loop, {}).values()
                    )
                    if failed:
                        await send(
                            {
                                "type": "lifespan.shutdown.failed",
                                "message": "DjangoAsyncQuire client shutdown failed.",
                            }
                        )
                    else:
                        await send({"type": "lifespan.shutdown.complete"})
                    return
        finally:
            await clients._close_clients(clients._clients.pop(loop, {}).values())
