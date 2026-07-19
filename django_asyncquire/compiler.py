# Portions adapted from Django and django-mongodb-backend and modified for
# native async execution. See LICENSE-DJANGO and LICENSE.
"""Async execution adapter for the official MongoDB compiler."""

from asyncio import CancelledError, gather, shield
from collections.abc import AsyncIterator
from sys import exc_info
from typing import Protocol

from django.core.exceptions import EmptyResultSet
from django.db import DatabaseError, connections
from django.db.models import Model
from django.db.models.query import get_related_populators
from django_mongodb_backend.queryset import MongoQuerySet
from pymongo import AsyncMongoClient
from pymongo.errors import PyMongoError


class _AsyncClosable(Protocol):
    async def close(self) -> None: ...


async def _close_cursor(cursor: _AsyncClosable) -> bool:
    closing = gather(cursor.close(), return_exceptions=True)
    try:
        results = await shield(closing)
    except CancelledError:
        await closing
        raise
    return isinstance(results[0], BaseException)


async def aiterate_models(
    queryset: MongoQuerySet,
    client: AsyncMongoClient,
    chunk_size: int,
) -> AsyncIterator[Model]:
    """Execute a compiled query asynchronously and hydrate model instances."""
    compiler = queryset.query.get_compiler(using=queryset.db)
    try:
        compiler.pre_sql_setup()
        if hasattr(compiler, "get_project_columns"):
            columns = compiler.get_project_columns(compiler.columns)
        else:
            columns = (
                compiler.columns
                if (
                    compiler.query.annotations
                    or not compiler.query.default_cols
                    or compiler.query.distinct
                )
                else None
            )
        query = compiler.build_query(columns)
    except EmptyResultSet:
        return

    connection = connections[queryset.db]
    collection = client[connection.settings_dict["NAME"]][queryset.model._meta.db_table]
    try:
        cursor = await collection.aggregate(query.get_pipeline(), batchSize=chunk_size)
        try:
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
            related_populators = get_related_populators(klass_info, select, queryset.db)

            async for document in cursor:
                raw_row = compiler._make_result(document, compiler.columns)
                row = next(compiler.results_iter([[raw_row]]))
                instance = klass_info["model"].from_db(
                    queryset.db,
                    init_list,
                    row[model_fields_start:model_fields_end],
                )
                for populator in related_populators:
                    populator.populate(row, instance)
                for name, position in annotation_col_map.items():
                    setattr(instance, name, row[position])
                yield instance
        finally:
            body_error = exc_info()[1]
            close_failed = await _close_cursor(cursor)
            if close_failed and body_error is None:
                raise DatabaseError("DjangoAsyncQuire cursor shutdown failed.")
    except PyMongoError:
        raise DatabaseError("DjangoAsyncQuire async query failed.") from None
