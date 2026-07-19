# Portions adapted from Django's deletion collector.
# See LICENSE-DJANGO.
"""Native async deletion collection for Django's MongoDB backend."""

from collections import Counter, defaultdict
from functools import reduce
from inspect import isawaitable
from itertools import chain
from operator import attrgetter, or_

from django import VERSION as DJANGO_VERSION
from django.db import NotSupportedError, connections, models, transaction
from django.db.models import signals, sql
from django.db.models.deletion import (
    CASCADE,
    DO_NOTHING,
    Collector,
    ProtectedError,
    RestrictedError,
    get_candidate_relations_to_delete,
)
from django.db.models.query import ModelIterable
from django.db.models.sql.constants import GET_ITERATOR_CHUNK_SIZE

from .clients import AsyncClient
from .compiler import (
    aexecute_delete,
    aexecute_update,
    aiterate_models,
    prepare_update_query,
)


def _reject_async_on_delete(result: object | None = None) -> None:
    if result is not None:
        cancel = getattr(result, "cancel", None)
        if cancel is not None:
            cancel()
        else:
            close = getattr(result, "close", None)
            if close is not None:
                close()
    raise NotSupportedError(
        "Async on_delete handlers aren't supported by native async deletion."
    )


def _ensure_supported_private_relations(model: type[models.Model]) -> None:
    if any(
        hasattr(field, "bulk_related_objects") for field in model._meta.private_fields
    ):
        raise NotSupportedError(
            "Private relation collector extensions aren't supported by "
            "native async deletion."
        )


def _ensure_supported_iterable(queryset: models.QuerySet) -> None:
    if queryset._iterable_class is not ModelIterable:
        raise NotSupportedError(
            "Custom QuerySet iterable classes aren't supported by native "
            "async deletion."
        )


class AsyncCollector(Collector):
    """Django's deletion collector with native async database boundaries."""

    def __init__(
        self,
        using: str,
        *,
        origin: object | None = None,
        client: AsyncClient,
    ) -> None:
        super().__init__(using=using, origin=origin)
        self.client = client

    def collect(self, *args: object, **kwargs: object) -> None:
        """Prevent custom handlers from entering Django's synchronous collector."""
        raise NotSupportedError(
            "Custom on_delete handlers that call Collector.collect() aren't "
            "supported by native async deletion."
        )

    async def _amaterialize(self, queryset: models.QuerySet) -> models.QuerySet:
        if queryset._prefetch_related_lookups:
            raise NotSupportedError(
                "QuerySet.prefetch_related() is not supported on MongoDB."
            )
        _ensure_supported_iterable(queryset)
        if queryset._result_cache is None:
            queryset._result_cache = [
                instance
                async for instance in aiterate_models(
                    queryset.using(self.using),
                    self.client,
                    GET_ITERATOR_CHUNK_SIZE,
                )
            ]
        return queryset

    async def _aget_parent_objects(
        self,
        children: list[models.Model],
        pointer: models.OneToOneField,
    ) -> list[models.Model]:
        parent_model = pointer.remote_field.model
        parent_fields = {field.attname for field in parent_model._meta.concrete_fields}
        parent_objects: list[models.Model] = []
        deferred_children: list[models.Model] = []

        for child in children:
            try:
                parent = pointer.get_cached_value(child)
            except KeyError:
                if parent_fields.isdisjoint(child.get_deferred_fields()):
                    parent = getattr(child, pointer.name)
                else:
                    deferred_children.append(child)
                    continue
            parent_objects.append(parent)

        if not deferred_children:
            return parent_objects

        child_keys = list(
            dict.fromkeys(
                pointer.get_local_related_value(child) for child in deferred_children
            )
        )
        parent_pks = [key[0] if len(key) == 1 else key for key in child_keys]
        parents_by_key: dict[tuple[object, ...], models.Model] = {}
        for offset in range(0, len(parent_pks), GET_ITERATOR_CHUNK_SIZE):
            queryset = parent_model._base_manager.using(self.using).filter(
                pk__in=parent_pks[offset : offset + GET_ITERATOR_CHUNK_SIZE]
            )
            await self._amaterialize(queryset)
            parents_by_key.update(
                {
                    pointer.get_foreign_related_value(parent): parent
                    for parent in queryset
                }
            )

        for child in deferred_children:
            key = pointer.get_local_related_value(child)
            try:
                parent = parents_by_key[key]
            except KeyError:
                raise parent_model.DoesNotExist(
                    f"{parent_model._meta.object_name} matching query does not exist."
                ) from None
            if not pointer.remote_field.multiple:
                pointer.remote_field.set_cached_value(parent, child)
            pointer.set_cached_value(child, parent)
            parent_objects.append(parent)
        return parent_objects

    async def _aclear_restricted_objects_from_queryset(
        self,
        model: type[models.Model],
        queryset: models.QuerySet,
    ) -> None:
        if model not in self.restricted_objects:
            return
        pks = [
            obj.pk
            for objects in self.restricted_objects[model].values()
            for obj in objects
        ]
        if not pks:
            return
        restricted = queryset.filter(pk__in=pks)
        await self._amaterialize(restricted)
        self.clear_restricted_objects_from_set(model, set(restricted))

    async def acollect(
        self,
        objs: object,
        source: type[models.Model] | None = None,
        nullable: bool = False,
        collect_related: bool = True,
        source_attr: str | None = None,
        reverse_dependency: bool = False,
        keep_parents: bool = False,
        fail_on_restricted: bool = True,
    ) -> None:
        """Collect objects and related objects without synchronous database I/O."""
        if self.can_fast_delete(objs):
            self.fast_deletes.append(objs)
            return
        if isinstance(objs, models.QuerySet):
            if collect_related:
                _ensure_supported_private_relations(objs.model)
            await self._amaterialize(objs)
        new_objs = self.add(
            objs,
            source,
            nullable,
            reverse_dependency=reverse_dependency,
        )
        if not new_objs:
            return

        model = new_objs[0].__class__
        if collect_related:
            _ensure_supported_private_relations(model)
        if not keep_parents:
            concrete_model = model._meta.concrete_model
            for pointer in concrete_model._meta.parents.values():
                if pointer:
                    parent_objs = await self._aget_parent_objects(new_objs, pointer)
                    await self.acollect(
                        parent_objs,
                        source=model,
                        source_attr=pointer.remote_field.related_name,
                        collect_related=False,
                        reverse_dependency=True,
                        fail_on_restricted=False,
                    )
        if not collect_related:
            return

        model_fast_deletes = defaultdict(list)
        protected_objects = defaultdict(list)
        for related in get_candidate_relations_to_delete(model._meta):
            related_parent_model = (
                related.model
                if DJANGO_VERSION < (6, 0)
                else related.model._meta.concrete_model
            )
            if keep_parents and related_parent_model in model._meta.all_parents:
                continue
            field = related.field
            on_delete = field.remote_field.on_delete
            if on_delete is DO_NOTHING:
                continue
            related_model = related.related_model
            if self.can_fast_delete(related_model, from_field=field):
                model_fast_deletes[related_model].append(field)
                continue
            batches = self.get_del_batches(new_objs, [field])
            for batch in batches:
                sub_objs = self.related_objects(related_model, [field], batch)
                if not (
                    sub_objs.query.select_related
                    or self._has_signal_listeners(related_model)
                ):
                    referenced_fields = set(
                        chain.from_iterable(
                            (
                                referenced_field.attname
                                for referenced_field in (
                                    relation.field.foreign_related_fields
                                )
                            )
                            for relation in get_candidate_relations_to_delete(
                                related_model._meta
                            )
                        )
                    )
                    sub_objs = sub_objs.only(*tuple(referenced_fields))

                if not getattr(on_delete, "lazy_sub_objs", False):
                    await self._amaterialize(sub_objs)
                    if not sub_objs:
                        continue
                try:
                    if on_delete is CASCADE:
                        await self.acollect(
                            sub_objs,
                            source=field.remote_field.model,
                            source_attr=field.name,
                            nullable=field.null,
                            fail_on_restricted=False,
                        )
                        if (
                            field.null
                            and not connections[
                                self.using
                            ].features.can_defer_constraint_checks
                        ):
                            self.add_field_update(field, None, sub_objs)
                    else:
                        result = on_delete(self, field, sub_objs, self.using)
                        if isawaitable(result):
                            _reject_async_on_delete(result)
                except ProtectedError as error:
                    key = f"'{field.model.__name__}.{field.name}'"
                    protected_objects[key] += error.protected_objects

        if protected_objects:
            raise ProtectedError(
                f"Cannot delete some instances of model {model.__name__!r} "
                "because they are referenced through protected foreign keys: "
                f"{', '.join(protected_objects)}.",
                set(chain.from_iterable(protected_objects.values())),
            )

        for related_model, related_fields in model_fast_deletes.items():
            batches = self.get_del_batches(new_objs, related_fields)
            for batch in batches:
                self.fast_deletes.append(
                    self.related_objects(related_model, related_fields, batch)
                )

        if fail_on_restricted:
            for related_model, instances in self.data.items():
                self.clear_restricted_objects_from_set(related_model, instances)
            for queryset in self.fast_deletes:
                await self._aclear_restricted_objects_from_queryset(
                    queryset.model,
                    queryset,
                )
            if self.restricted_objects.values():
                restricted_objects = defaultdict(list)
                for related_model, fields in self.restricted_objects.items():
                    for field, instances in fields.items():
                        if instances:
                            key = f"'{related_model.__name__}.{field.name}'"
                            restricted_objects[key] += instances
                if restricted_objects:
                    raise RestrictedError(
                        f"Cannot delete some instances of model {model.__name__!r} "
                        "because they are referenced through restricted foreign "
                        f"keys: {', '.join(restricted_objects)}.",
                        set(chain.from_iterable(restricted_objects.values())),
                    )

    async def _aupdate_query(
        self,
        queryset: models.QuerySet,
        field: models.Field,
        value: object,
    ) -> None:
        query = prepare_update_query(queryset, {field.name: value})
        await aexecute_update(query, self.using, self.client)

    async def _aupdate_objects(
        self,
        objects: list[models.Model],
        field: models.Field,
        value: object,
    ) -> None:
        model = objects[0].__class__
        pks = list({obj.pk for obj in objects})
        query = sql.UpdateQuery(model)
        query.add_update_values({field.name: value})
        for offset in range(0, len(pks), GET_ITERATOR_CHUNK_SIZE):
            query.clear_where()
            query.add_filter(
                "pk__in",
                pks[offset : offset + GET_ITERATOR_CHUNK_SIZE],
            )
            await aexecute_update(query, self.using, self.client)

    async def _adelete_batch(
        self,
        model: type[models.Model],
        pks: list[object],
    ) -> int:
        deleted = 0
        field = model._meta.pk
        for offset in range(0, len(pks), GET_ITERATOR_CHUNK_SIZE):
            query = sql.DeleteQuery(model)
            query.add_filter(
                f"{field.attname}__in",
                pks[offset : offset + GET_ITERATOR_CHUNK_SIZE],
            )
            deleted += await aexecute_delete(query, self.using, self.client)
        return deleted

    async def adelete(self) -> tuple[int, dict[str, int]]:
        """Execute the collected updates and deletes in Django's order."""
        for model, instances in self.data.items():
            self.data[model] = sorted(instances, key=attrgetter("pk"))

        self.sort()
        deleted_counter = Counter()

        if len(self.data) == 1:
            model, instances = next(iter(self.data.items()))
            if len(instances) == 1:
                instance = instances[0]
                if self.can_fast_delete(instance):
                    with transaction.mark_for_rollback_on_error(using=self.using):
                        count = await self._adelete_batch(model, [instance.pk])
                    setattr(instance, model._meta.pk.attname, None)
                    return count, {model._meta.label: count}

        with transaction.mark_for_rollback_on_error(using=self.using):
            for model, obj in self.instances_with_model():
                if not model._meta.auto_created:
                    await signals.pre_delete.asend(
                        sender=model,
                        instance=obj,
                        using=self.using,
                        origin=self.origin,
                    )

            for queryset in self.fast_deletes:
                query = queryset.query.clone()
                query.__class__ = sql.DeleteQuery
                count = await aexecute_delete(query, self.using, self.client)
                if count:
                    deleted_counter[queryset.model._meta.label] += count

            for (field, value), instances_list in self.field_updates.items():
                updates = []
                objects = []
                for instances in instances_list:
                    if (
                        isinstance(instances, models.QuerySet)
                        and instances._result_cache is None
                    ):
                        updates.append(instances)
                    else:
                        objects.extend(instances)
                if updates:
                    await self._aupdate_query(
                        reduce(or_, updates),
                        field,
                        value,
                    )
                if objects:
                    await self._aupdate_objects(objects, field, value)

            for instances in self.data.values():
                instances.reverse()

            for model, instances in self.data.items():
                count = await self._adelete_batch(
                    model,
                    [obj.pk for obj in instances],
                )
                if count:
                    deleted_counter[model._meta.label] += count

                if not model._meta.auto_created:
                    for obj in instances:
                        await signals.post_delete.asend(
                            sender=model,
                            instance=obj,
                            using=self.using,
                            origin=self.origin,
                        )

        for model, instances in self.data.items():
            for instance in instances:
                setattr(instance, model._meta.pk.attname, None)
        return sum(deleted_counter.values()), dict(deleted_counter)
