"""MongoDB managers with native async ORM operations."""

from django_mongodb_backend.managers import MongoManager

from .queryset import AsyncMongoQuerySet


class AsyncMongoManager(MongoManager.from_queryset(AsyncMongoQuerySet)):
    """Drop-in MongoManager with driver-native async ORM methods."""
