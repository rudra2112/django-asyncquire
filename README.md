# DjangoAsyncQuire

Native async document queries for Django.

> **Status:** pre-alpha scaffolding. The native query API is not implemented
> yet, and this package has not been published to PyPI.

DjangoAsyncQuire will extend MongoDB's official Django backend with an
explicit, driver-native async read path while keeping Django's normal
synchronous ORM path intact.

## Development

Python 3.12 or newer is required.

```bash
python -m venv .venv
.venv/bin/python -m pip install -e ".[dev]"
.venv/bin/ruff check .
.venv/bin/pytest
.venv/bin/python -m build
.venv/bin/twine check dist/*
```

The approved v0.1 scope is documented in
[`docs/superpowers/specs/2026-07-19-django-asyncquire-design.md`](docs/superpowers/specs/2026-07-19-django-asyncquire-design.md).

## Independence

DjangoAsyncQuire is an independent open-source project. It is not affiliated
with or endorsed by MongoDB, Inc., the Django Software Foundation, or the
Django core team.

## License

Apache License 2.0.

