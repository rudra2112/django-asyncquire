"""MongoDB managers with native async read support."""

from django_mongodb_backend.managers import MongoManager

from .queryset import AsyncMongoQuerySet


class AsyncMongoManager(MongoManager.from_queryset(AsyncMongoQuerySet)):
    """Drop-in MongoManager with driver-native async read terminals."""
