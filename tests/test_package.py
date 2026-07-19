from importlib import import_module


def test_package_imports() -> None:
    assert import_module("django_asyncquire") is not None

