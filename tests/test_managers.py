import copy

from django.db import models
from django_mongodb_backend.fields import ObjectIdAutoField
from django_mongodb_backend.managers import MongoManager
from django_mongodb_backend.queryset import MongoQuerySet

from django_asyncquire.managers import AsyncMongoManager
from django_asyncquire.models import AsyncMongoModel
from django_asyncquire.queryset import AsyncMongoQuerySet
from tests.test_app.models import Event


class CustomAsyncMongoQuerySet(AsyncMongoQuerySet):
    def deploys(self):
        return self.filter(kind="deploy")


class CustomAsyncMongoManager(
    AsyncMongoManager.from_queryset(CustomAsyncMongoQuerySet)
):
    def reviewed(self):
        return self.get_queryset()


class CustomManagedEvent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    kind = models.CharField(max_length=80)

    objects = CustomAsyncMongoManager()

    class Meta:
        app_label = "test_app"
        db_table = "test_custom_managed_event"


def test_manager_is_a_drop_in_mongo_manager() -> None:
    queryset = Event.objects.filter(kind="deploy")

    assert isinstance(Event.objects, MongoManager)
    assert isinstance(queryset, MongoQuerySet)
    assert callable(queryset.raw_aggregate)
    assert isinstance(copy.copy(Event.objects), type(Event.objects))
    assert Event.objects.deconstruct() == (
        False,
        "django_asyncquire.managers.AsyncMongoManager",
        None,
        (),
        {},
    )


def test_abstract_model_allows_custom_manager_and_queryset() -> None:
    manager = CustomManagedEvent.objects
    queryset = manager.reviewed()

    assert isinstance(manager, CustomAsyncMongoManager)
    assert isinstance(queryset, CustomAsyncMongoQuerySet)
    assert isinstance(queryset.deploys(), CustomAsyncMongoQuerySet)
    assert callable(queryset.aget)
    assert callable(queryset.acreate)
    assert callable(queryset.aupdate)
