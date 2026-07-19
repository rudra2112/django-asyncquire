import sys
from importlib import import_module

import pymongo


def test_package_imports_without_starting_a_client(monkeypatch) -> None:
    def fail_on_client_creation(*args, **kwargs):
        raise AssertionError("package import created a MongoDB client")

    monkeypatch.setattr(pymongo, "MongoClient", fail_on_client_creation)
    monkeypatch.setattr(pymongo, "AsyncMongoClient", fail_on_client_creation)
    sys.modules.pop("django_asyncquire", None)

    module = import_module("django_asyncquire")

    assert module.__name__ == "django_asyncquire"
    assert module.__all__ == (
        "AsyncMongoManager",
        "AsyncMongoQuerySet",
        "AsyncQuireLifespanMiddleware",
    )
