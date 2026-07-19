import copy

from django_mongodb_backend.managers import MongoManager
from django_mongodb_backend.queryset import MongoQuerySet

from tests.test_app.models import Event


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
