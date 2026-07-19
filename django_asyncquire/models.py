# Portions adapted from Django's Model save implementation.
# See LICENSE-DJANGO.
"""Django models with native async MongoDB persistence."""

from collections.abc import Iterable
from contextlib import aclosing

from django.db import DatabaseError, connections, models, router, transaction
from django.db.models import sql
from django.db.models.signals import post_save, pre_save

from .clients import AsyncClient, client_for
from .compiler import aexecute_insert, aexecute_update, aiterate_models
from .deletion import AsyncCollector
from .managers import AsyncMongoManager

_HAS_POSITIONAL_SAVE = hasattr(models.Model, "_parse_save_params")
_HAS_UPDATE_RETURNING = hasattr(models.Model, "_assign_returned_values")


class AsyncMongoModel(models.Model):
    """Abstract model with native async persistence and MongoDB manager."""

    objects = AsyncMongoManager()

    class Meta:
        abstract = True

    async def _asave_entry(
        self,
        *,
        force_insert: bool | tuple[type[models.Model], ...] = False,
        force_update: bool = False,
        using: str | None = None,
        update_fields: Iterable[str] | None = None,
    ) -> None:
        self._prepare_related_fields_for_save(operation_name="save")

        using = using or router.db_for_write(type(self), instance=self)
        if force_insert and (force_update or update_fields):
            raise ValueError("Cannot force both insert and updating in model saving.")

        deferred_non_generated_fields = {
            field.attname
            for field in self._meta.concrete_fields
            if field.attname not in self.__dict__ and field.generated is False
        }
        if update_fields is not None:
            if not update_fields:
                return
            update_fields = frozenset(update_fields)
            not_updatable_fields = update_fields.difference(
                self._meta._non_pk_concrete_field_names
            )
            if not_updatable_fields:
                raise ValueError(
                    "The following fields do not exist in this model, are m2m "
                    "fields, primary keys, or are non-concrete fields: "
                    f"{', '.join(not_updatable_fields)}"
                )
        elif (
            not force_insert
            and deferred_non_generated_fields
            and using == self._state.db
            and (_HAS_POSITIONAL_SAVE or self._is_pk_set())
        ):
            field_names = {
                field.attname
                for field in self._meta.concrete_fields
                if field not in self._meta.pk_fields and not hasattr(field, "through")
            }
            loaded_fields = field_names.difference(deferred_non_generated_fields)
            if loaded_fields:
                update_fields = frozenset(loaded_fields)

        await self._asave_base(
            using=using,
            force_insert=force_insert,
            force_update=force_update,
            update_fields=update_fields,
        )

    if _HAS_POSITIONAL_SAVE:

        async def asave(
            self,
            *args: object,
            force_insert: bool | tuple[type[models.Model], ...] = False,
            force_update: bool = False,
            using: str | None = None,
            update_fields: Iterable[str] | None = None,
        ) -> None:
            """Save this instance without a database thread bridge."""
            if args:
                force_insert, force_update, using, update_fields = (
                    self._parse_save_params(
                        *args,
                        method_name="asave",
                        force_insert=force_insert,
                        force_update=force_update,
                        using=using,
                        update_fields=update_fields,
                    )
                )
            await self._asave_entry(
                force_insert=force_insert,
                force_update=force_update,
                using=using,
                update_fields=update_fields,
            )

    else:

        async def asave(
            self,
            *,
            force_insert: bool | tuple[type[models.Model], ...] = False,
            force_update: bool = False,
            using: str | None = None,
            update_fields: Iterable[str] | None = None,
        ) -> None:
            """Save this instance without a database thread bridge."""
            await self._asave_entry(
                force_insert=force_insert,
                force_update=force_update,
                using=using,
                update_fields=update_fields,
            )

    asave.alters_data = True

    async def _asave_base(
        self,
        *,
        raw: bool = False,
        force_insert: bool | tuple[type[models.Model], ...] = False,
        force_update: bool = False,
        using: str,
        update_fields: Iterable[str] | None = None,
    ) -> None:
        cls = origin = type(self)
        if cls._meta.proxy:
            cls = cls._meta.concrete_model
        meta = cls._meta
        if not meta.auto_created:
            await pre_save.asend(
                sender=origin,
                instance=self,
                raw=raw,
                using=using,
                update_fields=update_fields,
            )

        if using != self._state.db:
            await self._aload_deferred_fields(update_fields)

        async with client_for(using) as client:
            with transaction.mark_for_rollback_on_error(using=using):
                parent_inserted = False
                if not raw:
                    force_insert = self._validate_force_insert(force_insert)
                    parent_inserted = await self._asave_parents(
                        cls,
                        using,
                        update_fields,
                        force_insert,
                        client,
                    )
                updated = await self._asave_table(
                    raw=raw,
                    cls=cls,
                    force_insert=force_insert or parent_inserted,
                    force_update=force_update,
                    using=using,
                    update_fields=update_fields,
                    client=client,
                )
            self._state.db = using
            self._state.adding = False
            if not meta.auto_created:
                await post_save.asend(
                    sender=origin,
                    instance=self,
                    created=not updated,
                    update_fields=update_fields,
                    raw=raw,
                    using=using,
                )

    async def _aload_deferred_fields(
        self,
        update_fields: Iterable[str] | None,
    ) -> None:
        fields = [
            field
            for field in self._meta.concrete_fields
            if field.attname not in self.__dict__
            and field not in self._meta.pk_fields
            and not field.generated
            and (
                update_fields is None
                or field.name in update_fields
                or field.attname in update_fields
            )
        ]
        if not fields:
            return

        source_alias = router.db_for_read(type(self), instance=self)
        queryset = (
            type(self)
            ._base_manager.db_manager(
                source_alias,
                hints={"instance": self},
            )
            .filter(pk=self._get_pk_val())
            .only(*(field.attname for field in fields))[:1]
        )
        async with client_for(source_alias) as client:
            rows = aiterate_models(queryset, client, 1)
            async with aclosing(rows):
                db_instance = await anext(rows, None)
            if db_instance is None:
                raise type(self).DoesNotExist(
                    f"{self._meta.object_name} matching query does not exist."
                )

        for field in fields:
            setattr(self, field.attname, db_instance.__dict__[field.attname])
            if field.is_relation:
                if field.is_cached(db_instance):
                    field.set_cached_value(
                        self,
                        field.get_cached_value(db_instance),
                    )
                elif field.is_cached(self):
                    field.delete_cached_value(self)
        self._state.db = db_instance._state.db

    async def _asave_parents(
        self,
        cls: type[models.Model],
        using: str,
        update_fields: Iterable[str] | None,
        force_insert: tuple[type[models.Model], ...],
        client: AsyncClient,
        updated_parents: dict[type[models.Model], bool] | None = None,
    ) -> bool:
        meta = cls._meta
        inserted = False
        if updated_parents is None:
            updated_parents = {}
        for parent, field in meta.parents.items():
            if (
                field
                and getattr(self, parent._meta.pk.attname) is None
                and getattr(self, field.attname) is not None
            ):
                setattr(self, parent._meta.pk.attname, getattr(self, field.attname))
            if (parent_updated := updated_parents.get(parent)) is None:
                parent_inserted = await self._asave_parents(
                    parent,
                    using,
                    update_fields,
                    force_insert,
                    client,
                    updated_parents,
                )
                updated = await self._asave_table(
                    cls=parent,
                    using=using,
                    update_fields=update_fields,
                    force_insert=parent_inserted or issubclass(parent, force_insert),
                    client=client,
                )
                if not updated:
                    inserted = True
                updated_parents[parent] = updated
            elif not parent_updated:
                inserted = True
            if field:
                setattr(self, field.attname, self._get_pk_val(parent._meta))
                if field.is_cached(self):
                    field.delete_cached_value(self)
        return inserted

    async def _asave_table(
        self,
        *,
        raw: bool = False,
        cls: type[models.Model],
        force_insert: bool | tuple[type[models.Model], ...] = False,
        force_update: bool = False,
        using: str,
        update_fields: Iterable[str] | None = None,
        client: AsyncClient,
    ) -> bool:
        meta = cls._meta
        non_pks_non_generated = [
            field
            for field in meta.local_concrete_fields
            if field not in meta.pk_fields and not field.generated
        ]
        if update_fields:
            non_pks_non_generated = [
                field
                for field in non_pks_non_generated
                if field.name in update_fields or field.attname in update_fields
            ]

        if not self._is_pk_set(meta):
            setattr(
                self,
                meta.pk.attname,
                meta.pk.get_pk_value_on_save(self),
            )
        pk_set = self._is_pk_set(meta)
        if not pk_set and (force_update or update_fields):
            raise ValueError("Cannot force an update in save() with no primary key.")

        updated = False
        if (
            not raw
            and not force_insert
            and not force_update
            and self._state.adding
            and all(
                field.has_default() or field.has_db_default()
                for field in meta.pk_fields
            )
        ):
            force_insert = True

        if pk_set and not force_insert:
            base_qs = cls._base_manager.using(using)
            values = [
                (
                    field,
                    None,
                    (
                        getattr(self, field.attname)
                        if raw
                        else field.pre_save(self, False)
                    ),
                )
                for field in non_pks_non_generated
            ]
            forced_update = bool(update_fields or force_update)
            returning_fields = []
            if _HAS_UPDATE_RETURNING:
                returning_fields = [
                    field
                    for field in meta.local_concrete_fields
                    if field.generated
                    and field.referenced_fields.intersection(non_pks_non_generated)
                ]
                for field, _model, value in values:
                    if (
                        update_fields is None or field.name in update_fields
                    ) and hasattr(value, "resolve_expression"):
                        returning_fields.append(field)
            results = await self._ado_update(
                base_qs,
                using,
                self._get_pk_val(meta),
                values,
                update_fields,
                forced_update,
                returning_fields,
                client,
            )
            updated = bool(results)
            if _HAS_UPDATE_RETURNING and updated:
                self._assign_returned_values(results[0], returning_fields)
            elif force_update and not updated:
                error = getattr(self, "NotUpdated", DatabaseError)
                raise error("Forced update did not affect any rows.")
            elif update_fields and not updated:
                error = getattr(self, "NotUpdated", DatabaseError)
                raise error("Save with update_fields did not affect any rows.")

        if not updated:
            if meta.order_with_respect_to:
                self._order = await self._anext_order(cls, using, client)
            insert_fields = [
                field
                for field in meta.local_concrete_fields
                if not field.generated and (pk_set or field is not meta.auto_field)
            ]
            returning_fields = list(meta.db_returning_fields)
            if _HAS_UPDATE_RETURNING:
                can_return_columns = connections[
                    using
                ].features.can_return_columns_from_insert
                for field in insert_fields:
                    value = (
                        getattr(self, field.attname)
                        if raw
                        else field.pre_save(self, add=True)
                    )
                    if hasattr(value, "resolve_expression"):
                        if field not in returning_fields:
                            returning_fields.append(field)
                    elif (
                        field.db_returning
                        and not can_return_columns
                        and not (pk_set and field is meta.auto_field)
                    ):
                        returning_fields.remove(field)
            results = await self._ado_insert(
                cls,
                using,
                insert_fields,
                returning_fields,
                raw,
                client,
            )
            if results:
                if _HAS_UPDATE_RETURNING:
                    self._assign_returned_values(
                        results[0],
                        returning_fields,
                    )
                else:
                    for value, field in zip(
                        results[0],
                        returning_fields,
                        strict=False,
                    ):
                        setattr(self, field.attname, value)
        return updated

    async def _ado_update(
        self,
        base_qs,
        using: str,
        pk_val: object,
        values: list[tuple[models.Field, None, object]],
        update_fields: Iterable[str] | None,
        forced_update: bool,
        returning_fields: list[models.Field],
        client: AsyncClient,
    ) -> bool | list[tuple[object, ...]]:
        filtered = base_qs.filter(pk=pk_val)
        if not values:
            exists = update_fields is not None or await self._aexists(
                filtered,
                client,
            )
            if _HAS_UPDATE_RETURNING:
                return [()] if exists else []
            return exists
        if self._meta.select_on_save and not forced_update:
            if not await self._aexists(filtered, client):
                return [] if _HAS_UPDATE_RETURNING else False
            matched = await self._aexecute_model_update(
                filtered,
                values,
                using,
                client,
            )
            if not matched:
                matched = await self._aexists(filtered, client)
        else:
            matched = await self._aexecute_model_update(
                filtered,
                values,
                using,
                client,
            )
        if _HAS_UPDATE_RETURNING:
            return [()] if matched else []
        return bool(matched)

    @staticmethod
    async def _aexecute_model_update(
        queryset,
        values: list[tuple[models.Field, None, object]],
        using: str,
        client: AsyncClient,
    ) -> int:
        queryset._for_write = True
        query = queryset.query.chain(sql.UpdateQuery)
        query.add_update_fields(values)
        query.annotations = {}
        return await aexecute_update(query, using, client)

    async def _ado_insert(
        self,
        cls: type[models.Model],
        using: str,
        fields: list[models.Field],
        returning_fields: list[models.Field],
        raw: bool,
        client: AsyncClient,
    ) -> list[tuple[object, ...]]:
        query = sql.InsertQuery(cls)
        query.insert_values(fields, [self], raw=raw)
        return await aexecute_insert(
            query,
            using,
            client,
            returning_fields,
        )

    @staticmethod
    async def _aexists(queryset, client: AsyncClient) -> bool:
        pk_names = [field.attname for field in queryset.model._meta.pk_fields]
        rows = aiterate_models(queryset.only(*pk_names)[:1], client, 1)
        async with aclosing(rows):
            return await anext(rows, None) is not None

    async def _anext_order(
        self,
        cls: type[models.Model],
        using: str,
        client: AsyncClient,
    ) -> int:
        field = cls._meta.order_with_respect_to
        queryset = (
            cls._base_manager.using(using)
            .filter(**field.get_filter_kwargs_for_object(self))
            .order_by("-_order")[:1]
        )
        rows = aiterate_models(queryset, client, 1)
        async with aclosing(rows):
            instance = await anext(rows, None)
            return 0 if instance is None else instance._order + 1

    async def adelete(
        self,
        using: str | None = None,
        keep_parents: bool = False,
    ) -> tuple[int, dict[str, int]]:
        """Delete this instance without Django's database thread bridge."""
        if not self._is_pk_set():
            raise ValueError(
                f"{self._meta.object_name} object can't be deleted because its "
                f"{self._meta.pk.attname} attribute is set to None."
            )
        using = using or router.db_for_write(type(self), instance=self)
        async with client_for(using) as client:
            collector = AsyncCollector(
                using=using,
                origin=self,
                client=client,
            )
            await collector.acollect([self], keep_parents=keep_parents)
            return await collector.adelete()

    adelete.alters_data = True
