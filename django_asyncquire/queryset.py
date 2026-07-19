# Portions adapted from Django's QuerySet implementation.
# See LICENSE-DJANGO.
"""Native async MongoDB QuerySet extensions."""

from collections.abc import AsyncIterator

from django.db import NotSupportedError, connections
from django.db.models.query import MAX_GET_RESULTS, ModelIterable
from django_mongodb_backend.queryset import MongoQuerySet

from .clients import client_for
from .compiler import aiterate_models


class AsyncMongoQuerySet(MongoQuerySet):
    """MongoDB QuerySet with driver-native async terminals."""

    def __aiter__(self) -> AsyncIterator[object]:
        async def generator() -> AsyncIterator[object]:
            if self._result_cache is None:
                self._result_cache = [instance async for instance in self.aiterator()]
            for instance in self._result_cache:
                yield instance

        return generator()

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

    async def aiterator(self, chunk_size: int = 2000) -> AsyncIterator[object]:
        if chunk_size <= 0:
            raise ValueError("Chunk size must be strictly positive.")
        if (
            self._iterable_class is not ModelIterable
            or self._prefetch_related_lookups
            or self._known_related_objects
        ):
            async for instance in super().aiterator(chunk_size=chunk_size):
                yield instance
            return
        async with client_for(self.db) as client:
            async for instance in aiterate_models(self, client, chunk_size):
                yield instance
