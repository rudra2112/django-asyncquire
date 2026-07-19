# Portions adapted from Django's QuerySet implementation.
# See LICENSE-DJANGO.
"""Native async MongoDB QuerySet extensions."""

import operator
from collections.abc import AsyncIterator, Iterable
from contextlib import aclosing
from functools import reduce

from django.db import IntegrityError, NotSupportedError, connections, transaction
from django.db.models import AutoField, Case, Field, Max, Model, Q, Value, When, sql
from django.db.models.constants import OnConflict
from django.db.models.functions import Cast
from django.db.models.query import MAX_GET_RESULTS, ModelIterable
from django.db.models.utils import resolve_callables
from django_mongodb_backend.queryset import MongoQuerySet

from .clients import AsyncClient, client_for
from .compiler import (
    _aiterate_rows,
    aexecute_insert,
    aexecute_update,
    aiterate_models,
    prepare_update_query,
)
from .deletion import AsyncCollector

_HAS_BULK_ORDER = hasattr(MongoQuerySet, "_handle_order_with_respect_to")


class AsyncMongoQuerySet(MongoQuerySet):
    """MongoDB QuerySet with driver-native async terminals."""

    def __aiter__(self) -> AsyncIterator[object]:
        async def generator() -> AsyncIterator[object]:
            if self._result_cache is None:
                self._result_cache = [instance async for instance in self.aiterator()]
            for instance in self._result_cache:
                yield instance

        return generator()

    async def acreate(self, **kwargs: object) -> Model:
        """Create a model through its native async save lifecycle."""
        reverse_one_to_one_fields = frozenset(kwargs).intersection(
            self.model._meta._reverse_one_to_one_field_names
        )
        if reverse_one_to_one_fields:
            raise ValueError(
                "The following fields do not exist in this model: "
                f"{', '.join(reverse_one_to_one_fields)}"
            )

        obj = self.model(**kwargs)
        self._for_write = True
        from .models import AsyncMongoModel

        if not isinstance(obj, AsyncMongoModel):
            raise TypeError(
                "Native acreate() requires the model to inherit AsyncMongoModel."
            )
        await obj.asave(force_insert=True, using=self.db)
        return obj

    acreate.alters_data = True

    async def abulk_create(
        self,
        objs: Iterable[Model],
        batch_size: int | None = None,
        ignore_conflicts: bool = False,
        update_conflicts: bool = False,
        update_fields: Iterable[str] | None = None,
        unique_fields: Iterable[str] | None = None,
    ) -> Iterable[Model]:
        """Insert model instances in native async batches."""
        if batch_size is not None and batch_size <= 0:
            raise ValueError("Batch size must be a positive integer.")
        for parent in self.model._meta.all_parents:
            if parent._meta.concrete_model is not self.model._meta.concrete_model:
                raise ValueError("Can't bulk create a multi-table inherited model")
        if not objs:
            return objs

        opts = self.model._meta
        if unique_fields:
            unique_fields = [
                opts.get_field(opts.pk.name if name == "pk" else name)
                for name in unique_fields
            ]
        if update_fields:
            update_fields = [opts.get_field(name) for name in update_fields]

        on_conflict = self._check_bulk_create_options(
            ignore_conflicts,
            update_conflicts,
            update_fields,
            unique_fields,
        )
        self._for_write = True
        alias = self.db
        queryset = self.using(alias)
        queryset._for_write = True
        fields = [field for field in opts.concrete_fields if not field.generated]
        objs = list(objs)
        prepared = queryset._prepare_for_bulk_create(objs)
        if prepared is None:
            objs_with_pk = [obj for obj in objs if obj._is_pk_set()]
            objs_without_pk = [obj for obj in objs if not obj._is_pk_set()]
        else:
            objs_with_pk, objs_without_pk = prepared
        if not objs:
            return objs

        with transaction.mark_for_rollback_on_error(using=alias):
            async with client_for(alias) as client:
                if _HAS_BULK_ORDER:
                    await queryset._ahandle_order_with_respect_to(
                        objs,
                        alias,
                        client,
                    )
                if objs_with_pk:
                    returned_columns = await queryset._abatched_insert(
                        objs_with_pk,
                        fields,
                        batch_size,
                        alias,
                        client,
                        on_conflict,
                        update_fields,
                        unique_fields,
                        assign_pk=False,
                    )
                if objs_without_pk:
                    insert_fields = [
                        field for field in fields if not isinstance(field, AutoField)
                    ]
                    returned_columns = await queryset._abatched_insert(
                        objs_without_pk,
                        insert_fields,
                        batch_size,
                        alias,
                        client,
                        on_conflict,
                        update_fields,
                        unique_fields,
                        assign_pk=True,
                    )
                    connection = connections[alias]
                    if (
                        connection.features.can_return_rows_from_bulk_insert
                        and on_conflict is None
                    ):
                        assert len(returned_columns) == len(objs_without_pk)
        return objs

    abulk_create.alters_data = True

    async def _abatched_insert(
        self,
        objs: list[Model],
        fields: list[object],
        batch_size: int | None,
        alias: str,
        client: AsyncClient,
        on_conflict: OnConflict | None,
        update_fields: Iterable[object] | None,
        unique_fields: Iterable[object] | None,
        *,
        assign_pk: bool,
    ) -> list[tuple[object, ...]]:
        connection = connections[alias]
        max_batch_size = max(connection.ops.bulk_batch_size(fields, objs), 1)
        size = (
            min(batch_size, max_batch_size)
            if batch_size is not None
            else max_batch_size
        )
        returning_fields = (
            self.model._meta.db_returning_fields
            if connection.features.can_return_rows_from_bulk_insert
            and (on_conflict is None or on_conflict == OnConflict.UPDATE)
            else None
        )
        inserted_rows = []
        for start in range(0, len(objs), size):
            batch = objs[start : start + size]
            query = sql.InsertQuery(
                self.model,
                on_conflict=on_conflict,
                update_fields=update_fields,
                unique_fields=unique_fields,
            )
            query.insert_values(fields, batch)
            batch_rows = await aexecute_insert(
                query,
                alias,
                client,
                returning_fields,
                ordered=True,
            )
            inserted_rows.extend(batch_rows)
            for obj, results in zip(batch, batch_rows, strict=False):
                for result, field in zip(
                    results,
                    self.model._meta.db_returning_fields,
                    strict=False,
                ):
                    if assign_pk or field != self.model._meta.pk:
                        setattr(obj, field.attname, result)
            for obj in batch:
                obj._state.adding = False
                obj._state.db = alias
        return inserted_rows

    async def _ahandle_order_with_respect_to(
        self,
        objs: list[Model],
        alias: str,
        client: AsyncClient,
    ) -> None:
        order_wrt = self.model._meta.order_with_respect_to
        if not objs or not order_wrt:
            return

        get_filter_kwargs_for_object = order_wrt.get_filter_kwargs_for_object
        attnames = list(get_filter_kwargs_for_object(objs[0]))
        group_keys = set()
        object_groups = []
        for obj in objs:
            group_key = tuple(get_filter_kwargs_for_object(obj).values())
            group_keys.add(group_key)
            object_groups.append((obj, group_key))

        filters = [
            Q.create(list(zip(attnames, group_key, strict=True)))
            for group_key in group_keys
        ]
        queryset = (
            self.model._base_manager.using(alias)
            .filter(reduce(operator.or_, filters))
            .values_list(*attnames)
            .annotate(_order__max=Max("_order") + 1)
        )
        next_orders = dict.fromkeys(group_keys, 0)
        rows = _aiterate_rows(queryset, client, operation="query")
        async with aclosing(rows):
            async for row in rows:
                next_orders[tuple(row[:-1])] = row[-1]

        for obj, group_key in object_groups:
            if getattr(obj, "_order", None) is None:
                obj._order = next_orders[group_key]
                next_orders[group_key] += 1

    async def abulk_update(
        self,
        objs: Iterable[Model],
        fields: Iterable[str],
        batch_size: int | None = None,
    ) -> int:
        """Update fields on model instances in native async batches."""
        if batch_size is not None and batch_size <= 0:
            raise ValueError("Batch size must be a positive integer.")
        if not fields:
            raise ValueError("Field names must be given to bulk_update().")
        objs = tuple(objs)
        if not all(obj._is_pk_set() for obj in objs):
            raise ValueError("All bulk_update() objects must have a primary key set.")
        opts = self.model._meta
        fields = [opts.get_field(name) for name in fields]
        if any(not field.concrete or field.many_to_many for field in fields):
            raise ValueError("bulk_update() can only be used with concrete fields.")
        all_pk_fields = set(opts.pk_fields)
        for parent in opts.all_parents:
            all_pk_fields.update(parent._meta.pk_fields)
        if any(field in all_pk_fields for field in fields):
            raise ValueError("bulk_update() cannot be used with primary key fields.")
        if not objs:
            return 0
        for obj in objs:
            obj._prepare_related_fields_for_save(
                operation_name="bulk_update",
                fields=fields,
            )

        self._for_write = True
        alias = self.db
        connection = connections[alias]
        max_batch_size = connection.ops.bulk_batch_size(
            [opts.pk, opts.pk, *fields],
            objs,
        )
        size = (
            min(batch_size, max_batch_size)
            if batch_size is not None
            else max_batch_size
        )
        requires_casting = connection.features.requires_casted_case_in_updates
        updates = []
        for start in range(0, len(objs), size):
            batch = objs[start : start + size]
            update_kwargs = {}
            for field in fields:
                when_statements = []
                for obj in batch:
                    value = getattr(obj, field.attname)
                    if not hasattr(value, "resolve_expression"):
                        value = Value(value, output_field=field)
                    when_statements.append(When(pk=obj.pk, then=value))
                case = Case(*when_statements, output_field=field)
                if requires_casting:
                    case = Cast(case, output_field=field)
                update_kwargs[field.attname] = case
            updates.append(([obj.pk for obj in batch], update_kwargs))

        matched = 0
        with transaction.mark_for_rollback_on_error(using=alias):
            async with client_for(alias) as client:
                for pks, update_kwargs in updates:
                    queryset = self.using(alias).filter(pk__in=pks)
                    query = queryset.query.chain(sql.UpdateQuery)
                    query.add_update_values(update_kwargs)
                    query.annotations = {}
                    matched += await aexecute_update(query, alias, client)
        return matched

    abulk_update.alters_data = True

    async def aget(self, *args: object, **kwargs: object) -> object:
        if self.query.combinator and (args or kwargs):
            raise NotSupportedError(
                "Calling QuerySet.get() with filters after "
                f"{self.query.combinator}() is not supported."
            )
        queryset = (
            self._chain() if self.query.combinator else self.filter(*args, **kwargs)
        )
        if self.query.can_filter() and not self.query.distinct_fields:
            queryset = queryset.order_by()
        limit = None
        if (
            not queryset.query.select_for_update
            or connections[queryset.db].features.supports_select_for_update_with_limit
        ):
            limit = MAX_GET_RESULTS
            queryset.query.set_limits(high=limit)

        results = [instance async for instance in queryset.aiterator()]
        if len(results) == 1:
            return results[0]
        if not results:
            raise self.model.DoesNotExist(
                f"{self.model._meta.object_name} matching query does not exist."
            )
        count = (
            len(results)
            if not limit or len(results) < limit
            else f"more than {limit - 1}"
        )
        raise self.model.MultipleObjectsReturned(
            "get() returned more than one "
            f"{self.model._meta.object_name} -- it returned {count}!"
        )

    async def aget_or_create(
        self,
        defaults: dict[str, object] | None = None,
        **kwargs: object,
    ) -> tuple[Model, bool]:
        """Look up an object on the write alias, creating it if absent."""
        self._for_write = True
        alias = self.db
        queryset = self.using(alias)
        try:
            return await queryset.aget(**kwargs), False
        except self.model.DoesNotExist:
            params = queryset._extract_model_params(defaults, **kwargs)
            try:
                params = dict(resolve_callables(params))
                return await queryset.acreate(**params), True
            except IntegrityError:
                try:
                    return await queryset.aget(**kwargs), False
                except self.model.DoesNotExist:
                    pass
                raise

    aget_or_create.alters_data = True

    async def aupdate_or_create(
        self,
        defaults: dict[str, object] | None = None,
        create_defaults: dict[str, object] | None = None,
        **kwargs: object,
    ) -> tuple[Model, bool]:
        """Look up and update an object, or create it if absent."""
        update_defaults = defaults or {}
        if create_defaults is None:
            create_defaults = update_defaults

        self._for_write = True
        alias = self.db
        queryset = self.using(alias)
        obj, created = await queryset.aget_or_create(create_defaults, **kwargs)
        if created:
            return obj, True

        from .models import AsyncMongoModel

        if not isinstance(obj, AsyncMongoModel):
            raise TypeError(
                "Native aupdate_or_create() requires the model to inherit "
                "AsyncMongoModel."
            )

        for name, value in resolve_callables(update_defaults):
            setattr(obj, name, value)

        update_fields = set(update_defaults)
        concrete_field_names = self.model._meta._non_pk_concrete_field_names
        if concrete_field_names.issuperset(update_fields):
            pk_fields = self.model._meta.pk_fields
            for field in self.model._meta.local_concrete_fields:
                if not (
                    field in pk_fields or field.__class__.pre_save is Field.pre_save
                ):
                    update_fields.add(field.name)
                    if field.name != field.attname:
                        update_fields.add(field.attname)
            await obj.asave(using=alias, update_fields=update_fields)
        else:
            await obj.asave(using=alias)
        return obj, False

    aupdate_or_create.alters_data = True

    async def adelete(self) -> tuple[int, dict[str, int]]:
        """Delete this QuerySet through Django's collector without a thread bridge."""
        self._not_support_combined_queries("delete")
        if self.query.is_sliced:
            raise TypeError("Cannot use 'limit' or 'offset' with delete().")
        if self.query.distinct_fields:
            raise TypeError("Cannot call delete() after .distinct(*fields).")
        if self._fields is not None:
            raise TypeError("Cannot call delete() after .values() or .values_list()")

        delete_query = self._chain()
        delete_query._for_write = True
        delete_query.query.select_for_update = False
        delete_query.query.select_related = False
        delete_query.query.clear_ordering(force=True)

        alias = delete_query.db
        delete_query = delete_query.using(alias)
        delete_query._for_write = True
        async with client_for(alias) as client:
            collector = AsyncCollector(
                using=alias,
                origin=self,
                client=client,
            )
            await collector.acollect(delete_query)
            result = await collector.adelete()
            self._result_cache = None

        return result

    adelete.alters_data = True
    adelete.queryset_only = True

    async def aupdate(self, **kwargs: object) -> int:
        """Update matching documents without Django's thread bridge."""
        query = prepare_update_query(self, kwargs)

        alias = self.db
        with transaction.mark_for_rollback_on_error(using=alias):
            async with client_for(alias) as client:
                rows = await aexecute_update(query, alias, client)
                self._result_cache = None
        return rows

    async def aiterator(self, chunk_size: int = 2000) -> AsyncIterator[object]:
        if chunk_size <= 0:
            raise ValueError("Chunk size must be strictly positive.")
        if self._iterable_class is not ModelIterable or self._prefetch_related_lookups:
            async for instance in super().aiterator(chunk_size=chunk_size):
                yield instance
            return
        async with client_for(self.db) as client:
            async for instance in aiterate_models(self, client, chunk_size):
                yield instance
