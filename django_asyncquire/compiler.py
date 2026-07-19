# Portions adapted from Django and django-mongodb-backend and modified for
# native async execution. See LICENSE-DJANGO and LICENSE.
"""Async execution adapter for the official MongoDB compiler."""

import operator
from asyncio import CancelledError, gather, shield
from collections import defaultdict
from collections.abc import AsyncIterator
from contextlib import aclosing
from copy import copy
from sys import exc_info
from typing import NoReturn, Protocol

from django.core.exceptions import EmptyResultSet, FieldError
from django.db import DatabaseError, IntegrityError, NotSupportedError, connections
from django.db.backends.base.base import BaseDatabaseWrapper
from django.db.models import Model
from django.db.models.query import (
    QuerySet,
    get_related_populators,
)
from django.db.models.sql import DeleteQuery, InsertQuery, UpdateQuery
from django.db.models.sql.constants import ROW_COUNT
from django.db.models.sql.query import Query
from django_mongodb_backend.compiler import SQLCompiler as MongoSQLCompiler
from django_mongodb_backend.queryset import MongoQuerySet
from pymongo import AsyncMongoClient
from pymongo.errors import BulkWriteError, DuplicateKeyError, PyMongoError


def _raise_write_error(operation: str, error: PyMongoError) -> NoReturn:
    message = f"DjangoAsyncQuire async {operation} failed."
    if isinstance(error, DuplicateKeyError) or (
        isinstance(error, BulkWriteError) and "E11000 duplicate key error" in str(error)
    ):
        raise IntegrityError(message) from None
    raise DatabaseError(message) from None


def _connection_for_async_compilation(using: str) -> BaseDatabaseWrapper:
    """Expose planning-only encryption state without opening the sync client."""
    connection = connections[using]
    if not hasattr(type(connection), "auto_encryption_opts"):
        return connection
    preparation_connection = copy(connection)
    auto_encryption_opts = connection.settings_dict["OPTIONS"].get(
        "auto_encryption_opts"
    )
    preparation_connection.__dict__["auto_encryption_opts"] = auto_encryption_opts
    preparation_connection.__dict__["client_encryption"] = bool(auto_encryption_opts)
    return preparation_connection


class _AsyncClosable(Protocol):
    async def close(self) -> None: ...


class _RecordedUpdateResult:
    matched_count = 0


class _UpdateRecorder:
    def __init__(self) -> None:
        self.call: (
            tuple[
                str,
                dict[str, object],
                object,
                dict[str, object],
            ]
            | None
        ) = None

    def _record(
        self,
        method: str,
        criteria: dict[str, object],
        update: object,
        options: dict[str, object],
    ) -> _RecordedUpdateResult:
        self.call = (method, criteria, update, options)
        return _RecordedUpdateResult()

    def update_one(
        self,
        criteria: dict[str, object],
        update: object,
        **options: object,
    ) -> _RecordedUpdateResult:
        return self._record("update_one", criteria, update, options)

    def update_many(
        self,
        criteria: dict[str, object],
        update: object,
        **options: object,
    ) -> _RecordedUpdateResult:
        return self._record("update_many", criteria, update, options)


async def _close_cursor(cursor: _AsyncClosable) -> BaseException | None:
    closing = gather(cursor.close(), return_exceptions=True)
    try:
        results = await shield(closing)
    except CancelledError:
        await closing
        raise
    result = results[0]
    return result if isinstance(result, BaseException) else None


async def _aiterate_compiler_rows(
    compiler: MongoSQLCompiler,
    client: AsyncMongoClient,
    *,
    batch_size: int | None = None,
    operation: str,
) -> AsyncIterator[list[object]]:
    compiler.connection = _connection_for_async_compilation(compiler.using)
    compiler.pre_sql_setup()
    get_project_columns = getattr(compiler, "get_project_columns", None)
    if get_project_columns is None:
        columns = (
            compiler.columns
            if (
                compiler.query.annotations
                or not compiler.query.default_cols
                or compiler.query.distinct
            )
            else None
        )
    else:
        columns = get_project_columns(compiler.columns)
    try:
        query = compiler.build_query(columns)
    except EmptyResultSet:
        return

    options = {}
    if batch_size is not None:
        options["batchSize"] = batch_size
    collection = client[compiler.connection.settings_dict["NAME"]][
        compiler.collection_name
    ]
    try:
        cursor = await collection.aggregate(query.get_pipeline(), **options)
        try:
            async for document in cursor:
                raw_row = compiler._make_result(document, compiler.columns)
                yield next(compiler.results_iter([[raw_row]]))
        finally:
            body_error = exc_info()[1]
            close_error = await _close_cursor(cursor)
            if body_error is None:
                if isinstance(close_error, CancelledError):
                    raise close_error
                if close_error is not None:
                    raise DatabaseError("DjangoAsyncQuire cursor shutdown failed.")
    except PyMongoError:
        raise DatabaseError(f"DjangoAsyncQuire async {operation} failed.") from None


async def aiterate_models(
    queryset: MongoQuerySet,
    client: AsyncMongoClient,
    chunk_size: int,
) -> AsyncIterator[Model]:
    """Execute a compiled query asynchronously and hydrate model instances."""
    known_related_source_fields = [
        (field if from_field == "self" else queryset.model._meta.get_field(from_field))
        for field in queryset._known_related_objects
        for from_field in field.from_fields
    ]
    if known_related_source_fields:
        _include_known_related_key_fields(
            queryset,
            tuple(dict.fromkeys(known_related_source_fields)),
        )
    known_related_objects = [
        (
            field,
            related_objects,
            operator.attrgetter(
                *[
                    (
                        field.attname
                        if from_field == "self"
                        else queryset.model._meta.get_field(from_field).attname
                    )
                    for from_field in field.from_fields
                ]
            ),
        )
        for field, related_objects in queryset._known_related_objects.items()
    ]
    compiler = queryset.query.get_compiler(using=queryset.db)
    hydration = None
    async with aclosing(
        _aiterate_compiler_rows(
            compiler,
            client,
            batch_size=chunk_size,
            operation="query",
        )
    ) as rows:
        async for row in rows:
            if hydration is None:
                select, klass_info, annotation_col_map = (
                    compiler.select,
                    compiler.klass_info,
                    compiler.annotation_col_map,
                )
                select_fields = klass_info["select_fields"]
                model_fields_start, model_fields_end = (
                    select_fields[0],
                    select_fields[-1] + 1,
                )
                init_list = [
                    field[0].target.attname
                    for field in select[model_fields_start:model_fields_end]
                ]
                related_populators = get_related_populators(
                    klass_info,
                    select,
                    queryset.db,
                )
                hydration = (
                    init_list,
                    related_populators,
                    annotation_col_map,
                    klass_info,
                    model_fields_start,
                    model_fields_end,
                )
            (
                init_list,
                related_populators,
                annotation_col_map,
                klass_info,
                model_fields_start,
                model_fields_end,
            ) = hydration
            instance = klass_info["model"].from_db(
                queryset.db,
                init_list,
                row[model_fields_start:model_fields_end],
            )
            for populator in related_populators:
                populator.populate(row, instance)
            for name, position in annotation_col_map.items():
                setattr(instance, name, row[position])
            for field, related_objects, related_object_getter in known_related_objects:
                if field.is_cached(instance):
                    continue
                related_object_id = related_object_getter(instance)
                try:
                    related_object = related_objects[related_object_id]
                except KeyError:
                    pass
                else:
                    setattr(instance, field.name, related_object)
            yield instance


def _include_known_related_key_fields(
    queryset: QuerySet,
    fields: list[object] | tuple[object, ...],
) -> QuerySet:
    """Ensure native hydration includes keys for known related objects."""
    field_names = {field.name for field in fields}
    field_identifiers = field_names | {field.attname for field in fields}
    selected_fields, defer = queryset.query.deferred_loading
    if defer:
        queryset.query.deferred_loading = (
            selected_fields.difference(field_identifiers),
            True,
        )
    elif selected_fields:
        queryset.query.deferred_loading = (
            selected_fields.union(field_names),
            False,
        )
    return queryset


async def _aiterate_rows(
    queryset: MongoQuerySet,
    client: AsyncMongoClient,
    *,
    operation: str,
) -> AsyncIterator[list[object]]:
    compiler = queryset.query.get_compiler(using=queryset.db)
    async with aclosing(
        _aiterate_compiler_rows(
            compiler,
            client,
            operation=operation,
        )
    ) as rows:
        async for row in rows:
            yield row


async def _apre_update_setup(
    compiler: MongoSQLCompiler,
    client: AsyncMongoClient,
) -> None:
    query = compiler.query
    if not query.related_updates:
        compiler.pre_sql_setup()
        return

    refcounts_before = query.alias_refcount.copy()
    query.get_initial_alias()
    count = query.count_active_tables()

    id_query = query.chain(klass=Query)
    id_query.select_related = False
    id_query.clear_ordering(force=True)
    id_query.extra = {}
    id_query.select = []
    meta = id_query.get_meta()
    fields = [meta.pk.name]
    related_ids_index = []
    for related in query.related_updates:
        if all(
            path.join_field.primary_key for path in meta.get_path_to_parent(related)
        ):
            related_ids_index.append((related, 0))
        else:
            related_ids_index.append((related, len(fields)))
            fields.append(related._meta.pk.name)
    id_query.add_fields(fields)
    MongoSQLCompiler.pre_sql_setup(compiler)

    is_composite_pk = meta.is_composite_pk
    must_pre_select = (
        count > 1 and not compiler.connection.features.update_can_self_select
    )
    query.clear_where()
    if query.related_updates or must_pre_select:
        idents = []
        related_ids = defaultdict(list)
        id_compiler = id_query.get_compiler(compiler.using)
        async with aclosing(
            _aiterate_compiler_rows(
                id_compiler,
                client,
                operation="update",
            )
        ) as rows:
            async for row in rows:
                idents.append(row if is_composite_pk else row[0])
                for parent, index in related_ids_index:
                    related_ids[parent].append(row[index])
        query.add_filter("pk__in", idents)
        query.related_ids = related_ids
    else:
        query.add_filter("pk__in", id_query)
    query.reset_refcounts(refcounts_before)


def prepare_update_query(
    queryset: QuerySet,
    values: dict[str, object],
) -> UpdateQuery:
    """Apply Django's QuerySet.update() validation and query preparation."""
    queryset._not_support_combined_queries("update")
    if queryset.query.is_sliced:
        raise TypeError("Cannot update a query once a slice has been taken.")
    queryset._for_write = True
    query = queryset.query.chain(UpdateQuery)
    query.add_update_values(values)

    new_order_by = []
    for col in query.order_by:
        alias = col
        descending = False
        if isinstance(alias, str) and alias.startswith("-"):
            alias = alias.removeprefix("-")
            descending = True
        if annotation := query.annotations.get(alias):
            if getattr(annotation, "contains_aggregate", False):
                raise FieldError(
                    f"Cannot update when ordering by an aggregate: {annotation}"
                )
            if descending:
                annotation = annotation.desc()
            new_order_by.append(annotation)
        else:
            new_order_by.append(col)
    query.order_by = tuple(new_order_by)
    query.clear_select_clause()
    return query


async def aexecute_update(
    query: UpdateQuery,
    using: str,
    client: AsyncMongoClient,
) -> int:
    """Compile and execute an update with PyMongo's async driver."""
    compiler = query.get_compiler(using=using)
    compiler.connection = _connection_for_async_compilation(using)
    await _apre_update_setup(compiler, client)
    related_queries = list(compiler.query.get_related_updates())
    original_get_related_updates = compiler.query.__dict__.get("get_related_updates")
    recorder = _UpdateRecorder()
    compiler.query.get_related_updates = lambda: []
    compiler.pre_sql_setup = lambda: None
    compiler.__dict__["collection"] = recorder
    try:
        compiler.execute_sql(ROW_COUNT)
    finally:
        if original_get_related_updates is None:
            compiler.query.__dict__.pop("get_related_updates", None)
        else:
            compiler.query.get_related_updates = original_get_related_updates

    primary_has_values = bool(compiler.query.values)
    if recorder.call is None and primary_has_values:
        return 0

    rows = 0
    is_empty = recorder.call is None
    if recorder.call is not None:
        method_name, criteria, update, options = recorder.call
        options.pop("session", None)
        connection = connections[using]
        collection = client[connection.settings_dict["NAME"]][compiler.collection_name]
        try:
            result = await getattr(collection, method_name)(
                criteria,
                update,
                **options,
            )
        except PyMongoError as error:
            _raise_write_error("update", error)
        rows = result.matched_count

    for related_query in related_queries:
        related_rows = await aexecute_update(related_query, using, client)
        if is_empty and related_rows:
            rows = related_rows
            is_empty = False
    return rows


async def aexecute_insert(
    query: InsertQuery,
    using: str,
    client: AsyncMongoClient,
    returning_fields: list[object] | tuple[object, ...] | None = None,
    *,
    ordered: bool | None = None,
) -> list[tuple[object, ...]]:
    """Prepare an insert upstream and execute it with PyMongo's async driver."""
    compiler = query.get_compiler(using=using)
    documents: list[dict[str, object]] = []

    def capture_insert(
        docs: list[dict[str, object]],
        returning_fields: list[object] | tuple[object, ...] | None = None,
    ) -> list[tuple[object, ...]]:
        documents.extend(docs)
        return []

    compiler.insert = capture_insert
    compiler.connection = _connection_for_async_compilation(using)
    compiler.execute_sql(returning_fields)

    connection = connections[using]
    collection = client[connection.settings_dict["NAME"]][compiler.collection_name]
    options = {}
    if ordered is not None:
        options["ordered"] = ordered
    try:
        result = await collection.insert_many(documents, **options)
    except PyMongoError as error:
        _raise_write_error("insert", error)
    if returning_fields:
        return [(inserted_id,) for inserted_id in result.inserted_ids]
    return []


async def aexecute_delete(
    query: DeleteQuery,
    using: str,
    client: AsyncMongoClient,
) -> int:
    """Prepare a delete upstream and execute it with PyMongo's async driver."""
    compiler = query.get_compiler(using=using)
    compiler.connection = _connection_for_async_compilation(using)
    try:
        mongo_query = compiler.build_query()
    except EmptyResultSet:
        return 0
    if compiler.subqueries:
        raise NotSupportedError(
            "Cannot use QuerySet.delete() when a subquery is required."
        )

    connection = connections[using]
    collection = client[connection.settings_dict["NAME"]][compiler.collection_name]
    try:
        result = await collection.delete_many(mongo_query.match_mql)
        return result.deleted_count
    except PyMongoError as error:
        _raise_write_error("delete", error)
