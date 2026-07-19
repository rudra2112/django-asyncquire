import os
import subprocess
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
    assert not hasattr(module, "AsyncMongoManager")
    assert not hasattr(module, "AsyncMongoModel")
    assert not hasattr(module, "AsyncMongoQuerySet")
    assert not hasattr(module, "AsyncQuireLifespanMiddleware")


def test_package_import_keeps_public_modules_lazy_and_settings_safe() -> None:
    environment = os.environ.copy()
    environment.pop("DJANGO_SETTINGS_MODULE", None)
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys; import django_asyncquire; "
                "assert 'django_asyncquire.asgi' not in sys.modules; "
                "assert 'django_asyncquire.managers' not in sys.modules; "
                "assert 'django_asyncquire.models' not in sys.modules; "
                "assert 'django_asyncquire.queryset' not in sys.modules"
            ),
        ],
        check=False,
        capture_output=True,
        env=environment,
        text=True,
    )

    assert result.returncode == 0, result.stderr
