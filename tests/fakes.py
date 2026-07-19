class FakeConnection:
    vendor = "mongodb"
    session = None

    def get_connection_params(self) -> dict[str, object]:
        return {"host": "mongodb://example.test", "username": "reader"}

    def _driver_info(self) -> str:
        return "driver-info"


class FakeClient:
    def __init__(
        self,
        close_error: BaseException | None = None,
        **kwargs: object,
    ) -> None:
        self.close_calls = 0
        self.close_error = close_error
        self.kwargs = kwargs

    async def close(self) -> None:
        self.close_calls += 1
        if self.close_error is not None:
            raise self.close_error


class FakeSQLConnection:
    vendor = "sqlite"

    def get_connection_params(self) -> dict[str, object]:
        raise AssertionError("non-MongoDB settings were read")
