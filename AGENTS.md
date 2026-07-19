# DjangoAsyncQuire Agent Guide

## Scope and Precedence

- These instructions apply to the entire repository.
- Explicit user instructions override this file. A nested `AGENTS.md` may add
  or override rules only for its own subtree.
- Use repository-relative paths in tracked files and reports. Never persist
  machine-specific paths, usernames, personal email addresses, raw prompts, or
  conversation transcripts.

## Mission

DjangoAsyncQuire is an independent Django ORM model, manager, and QuerySet
extension that adds driver-native asynchronous document reads and writes on top
of MongoDB's official Django backend.

It is not a Django database backend, website, fork, standalone ODM, or copy of
any private application implementation.

## Sources of Truth

Use these in descending order:

1. `pyproject.toml` defines package metadata, dependencies, Python support, and
   tool configuration.
2. The package implementation and tests define demonstrated behavior.
3. `README.md` defines the public quick start and documented contract.
4. `.github/workflows/ci.yml` defines the automated compatibility matrix.

If these disagree, stop implementation and reconcile the public contract. Do
not silently choose one.

## Commands

Run commands from the repository root. Keep `uv.lock` synchronized with
`pyproject.toml`.

```bash
uv sync --all-extras

# Fast feedback while iterating
uv run pytest tests/path/to/test_file.py::test_name
uv run ruff check path/to/changed_file.py

# Required before completion
uv run ruff check .
uv run pytest
uv run python -m build
uv run python -m twine check dist/*
```

Use the exact commands configured in this repository. If configuration changes,
update this section in the same change. Run the full compatibility matrix only
when compatibility-sensitive code changes or a release is being prepared.

## Repository Shape

- `django_asyncquire/` — installable Django ORM extension and public package.
  Its module names mirror Django and the official MongoDB backend:
  - `managers.py` — `AsyncMongoManager`;
  - `queryset.py` — `AsyncMongoQuerySet`;
  - `models.py` — abstract `AsyncMongoModel` persistence lifecycle;
  - `compiler.py` — the internal compiler planning, native execution, and
    hydration adapter;
  - `deletion.py` — the async adaptation of Django's deletion collector;
  - `clients.py` — internal async-client ownership and pooling;
  - `asgi.py` — optional public lifespan middleware; and
  - `__init__.py` — a side-effect-free package marker with no facade exports.
- `tests/` — unit tests and the minimal consumer project under `tests/test_app/`.
- `pyproject.toml` — canonical packaging and tool configuration.

Canonical public imports come from the module matching the concept. Do not
invent parallel names such as `application.py` for lifecycle code or `query.py`
for a QuerySet, and do not recombine manager and QuerySet modules without a
public API change backed by upstream conventions and tests.

The consuming Django project owns `manage.py`, settings, URLs, models,
migrations, and its ASGI entry point. Do not add those at repository root.
Do not add a database `DatabaseWrapper`, `apps.py`, or an `INSTALLED_APPS`
requirement without a verified, documented, and tested runtime need.

## Working Method

- Before editing, inspect the implementation, callers, tests, configuration, and
  nearby established patterns.
- Search with `rg` or `rg --files`; avoid broad or repeated full-repository
  reads when a targeted read answers the question.
- Preserve user-owned and unrelated changes. Never clean or rewrite a dirty
  worktree to make the task easier.
- Make the smallest coherent change that satisfies an accepted requirement.
  Prefer upstream behavior, the standard library, and existing dependencies.
- Do not restrict a capability merely to reduce hypothetical scope. Add a
  restriction only when required by accepted product intent, correctness,
  security, or a verified dependency limitation, and record the reason.
- Do not add speculative abstractions, one-use helpers, factories, compatibility
  layers, automation, or unrelated refactors.
- For behavior changes and bug fixes, first add the smallest test that fails for
  the intended reason. Documentation-only and mechanical configuration changes
  do not require artificial tests.
- Use targeted checks during iteration. Run the relevant full checks once before
  completion; do not repeatedly run expensive suites without a reason.
- Pause before an unapproved change to public API, dependencies, license,
  compatibility policy, security boundaries, or external state.

## Architecture Invariants

- Reuse `django-mongodb-backend`; do not fork or reimplement its compiler,
  manager, QuerySet, converters, field preparation, or synchronous ORM
  behavior. Use the installed backend's planning APIs directly. Use a no-I/O
  recorder only where required preparation is inseparable from synchronous
  execution.
- Consumers keep `ENGINE = "django_mongodb_backend"`. This package must not
  expose or require a replacement database engine.
- Provide a conventional abstract model plus drop-in manager and QuerySet
  extension. Existing synchronous ORM, migrations, admin, management commands,
  authentication, DRF, and non-native async paths keep the official backend's
  behavior.
- Database I/O advertised as native async must use PyMongo's
  `AsyncMongoClient`, never `sync_to_async()`, `asyncio.to_thread()`, or another
  thread pool.
- Normal Django use, including `manage.py runserver`, must work without ASGI
  lifespan configuration. Short-lived native clients provide the default
  lifecycle; optional ASGI integration may share a pool per worker event loop.
- Do not reject configured MongoDB aliases or inherited Django behavior merely
  to reduce scope. Intercept behavior only for a demonstrated correctness,
  security, or upstream compatibility requirement.
- Never pass the official backend's synchronous session to PyMongo's async
  driver. Reject an active selected-alias session before owned or pooled client
  access; ordinary autocommit remains unrestricted.
- Preserve `CancelledError`. Close owned clients and cursors on exhaustion,
  success, failure, cancellation, and explicit iterator closure; document when
  callers need `aclosing()` for deterministic early cleanup.
- Apply confirmed server-write state before operation-owned client teardown so
  cleanup failure cannot leave QuerySet caches or model state falsely stale.

## Python and Public API

- Support only the Python and dependency ranges declared in `pyproject.toml`
  and exercised by CI. Keep syntax compatible with the declared minimum Python.
- Use modern, typed Python. Public interfaces require explicit parameter and
  return types and concise docstrings.
- Keep the exported API minimal. Avoid public `Any`, unnecessary casts, import
  side effects, module-level database clients, and import-time network I/O.
- Preserve Django exception types, QuerySet semantics, field conversion, and
  synchronous behavior unless an intentional public change is documented and
  tested.
- Reuse Django, backend, and PyMongo validators and converters rather than
  maintaining parallel implementations.

## Testing

- Test public behavior at the highest practical boundary. Prefer integration
  coverage for Django/backend contracts and real MongoDB behavior.
- Use fakes or mocks only where they make lifecycle, cancellation, or failure
  paths deterministic; do not merely test the mock.
- Every native read and write path must prove that no synchronous collection
  operation, thread bridge, or executor was called.
- Run real-MongoDB tests for compiler, lifecycle, alias, concurrency, and
  collector behavior before a release. A fresh wheel must also pass stock
  `runserver` CRUD before and after autoreload.
- Changes at a trust boundary need both an accepted-input test and a rejection
  test.
- Do not add production hooks solely for tests or tests for static constants.

## Dependencies and External Facts

- Change dependencies only in `pyproject.toml`.
- Before adding or updating one, verify live PyPI metadata, official
  compatibility documentation, release status, Python support, and license.
- Record primary-source links in public documentation when they affect the
  supported compatibility contract. Never rely on remembered package versions.
- Use compatible runtime ranges and support only combinations covered by the
  declared matrix. Do not add a dependency for behavior already supplied by
  Python, Django, PyMongo, or the official backend.

## Security and Privacy

- Treat database URIs, settings, query inputs, BSON documents, and exceptions as
  untrusted data at their boundaries.
- Never log or expose credentials, full connection strings, tokens, or raw
  driver exceptions containing configuration.
- Use environment variables and redacted examples for secrets.
- Do not persist private repository information or personal identifiers in
  source, docs, fixtures, package metadata, or test output.

## Public Documentation

- Keep `README.md` focused on installation, supported behavior, compatibility,
  development, licensing, and rollback information useful to package users.
- Keep local execution plans, private specifications, prompts, transcripts, and
  machine-specific notes out of commits and distributions.
- Update public documentation in the same change when public behavior or setup
  changes. Do not leave stale examples, restrictions, or compatibility claims.

## Git, Release, and Ownership

- Do not create commits, configure remotes, push, publish, create releases, or
  change Git author settings unless explicitly requested.
- Do not run destructive Git or filesystem commands.
- Do not modify generated artifacts by hand; regenerate them with their
  canonical tool when they exist.
- Original project code is Apache-2.0. Prefer importing upstream behavior over
  copying it. If adaptation is unavoidable, record the exact source and retain
  all required copyright, license, and notice text.

## Completion Standard

Before claiming completion:

1. Map the change to accepted requirements and public behavior.
2. Run the relevant targeted and full checks.
3. Review the final diff for scope, API drift, secrets, machine-specific data,
   dependency drift, internal artifacts, and accidental generated files.
4. Update affected public documentation.
5. Report exactly what ran, what passed, and anything skipped or blocked.

Never claim a check passed unless its current output was observed.

## Guidance Basis

This guide is an original project-specific synthesis of the
[AGENTS.md standard](https://agents.md/), the
[OpenAI Codex guide](https://github.com/openai/codex/blob/f73a07224653c2cc775b3f84f129b872b1e08f85/AGENTS.md),
[Pydantic AI's contributor guidance](https://github.com/pydantic/pydantic-ai/blob/main/AGENTS.md),
[GitHub Spec Kit's repository guidance](https://github.com/github/spec-kit/blob/c47dd2b81259a0526eb8a9e9bc812cee520e55bb/AGENTS.md),
and [Microsoft's AGENTS.md guidance](https://github.com/microsoft/skills/blob/main/.github/plugins/deep-wiki/skills/wiki-agents-md/SKILL.md).
