import os

import pytest
from bson import ObjectId
from django.db.models.query import MAX_GET_RESULTS
from django.test import override_settings

from tests.test_app.models import Event

if not os.environ.get("MONGODB_URI"):
    pytest.skip(
        "Set MONGODB_URI to run real-MongoDB integration tests.",
        allow_module_level=True,
    )

pytestmark = [
    pytest.mark.integration,
    pytest.mark.django_db(
        transaction=True,
        databases=["default", "other"],
    ),
]


@pytest.fixture(autouse=True)
def empty_event_collections():
    for alias in ("default", "other"):
        Event.objects.using(alias).all().delete()
    yield
    for alias in ("default", "other"):
        Event.objects.using(alias).all().delete()


@pytest.fixture
def get_cases() -> dict[str, object]:
    single = Event.objects.create(kind="single")
    for _ in range(MAX_GET_RESULTS + 1):
        Event.objects.create(kind="duplicate")

    with pytest.raises(Event.DoesNotExist) as missing:
        Event.objects.get(kind="missing")

    with pytest.raises(Event.MultipleObjectsReturned) as multiple:
        Event.objects.get(kind="duplicate")

    return {
        "single_id": single.pk,
        "missing_message": str(missing.value),
        "multiple_message": str(multiple.value),
    }


@pytest.mark.asyncio
async def test_aget_matches_django_get(get_cases) -> None:
    single = await Event.objects.aget(pk=get_cases["single_id"])

    assert isinstance(single.pk, ObjectId)
    assert single.kind == "single"
    assert single._state.db == "default"

    with pytest.raises(Event.DoesNotExist) as missing:
        await Event.objects.aget(kind="missing")
    assert str(missing.value) == get_cases["missing_message"]

    with pytest.raises(Event.MultipleObjectsReturned) as multiple:
        await Event.objects.aget(kind="duplicate")
    assert str(multiple.value) == get_cases["multiple_message"]


@pytest.fixture
def iteration_baseline() -> list[tuple[ObjectId, str]]:
    Event.objects.bulk_create(
        [
            Event(kind="charlie"),
            Event(kind="alpha"),
            Event(kind="skip"),
            Event(kind="bravo"),
            Event(kind="delta"),
        ]
    )
    queryset = (
        Event.objects.exclude(kind="skip")
        .filter(kind__in=["alpha", "bravo", "charlie", "delta"])
        .order_by("kind")[1:3]
    )
    return list(queryset.values_list("pk", "kind"))


@pytest.mark.asyncio
async def test_native_iteration_matches_sync_queryset(
    iteration_baseline,
) -> None:
    queryset = (
        Event.objects.exclude(kind="skip")
        .filter(kind__in=["alpha", "bravo", "charlie", "delta"])
        .order_by("kind")[1:3]
    )

    streamed = [
        (event.pk, event.kind) async for event in queryset.aiterator(chunk_size=1)
    ]
    cached_queryset = (
        Event.objects.exclude(kind="skip")
        .filter(kind__in=["alpha", "bravo", "charlie", "delta"])
        .order_by("kind")[1:3]
    )
    first_cached = [(event.pk, event.kind) async for event in cached_queryset]
    second_cached = [(event.pk, event.kind) async for event in cached_queryset]

    assert streamed == iteration_baseline
    assert first_cached == iteration_baseline
    assert second_cached == iteration_baseline


class OtherRouter:
    def db_for_read(self, model, **hints):
        if model is Event:
            return "other"
        return None


@pytest.fixture
def routed_ids() -> dict[str, ObjectId]:
    default = Event.objects.using("default").create(kind="routed")
    other = Event.objects.using("other").create(kind="routed")
    return {"default": default.pk, "other": other.pk}


@pytest.mark.asyncio
async def test_explicit_alias_and_router_selected_reads(routed_ids) -> None:
    default = await Event.objects.using("default").aget(kind="routed")
    other = await Event.objects.using("other").aget(kind="routed")
    with override_settings(DATABASE_ROUTERS=[OtherRouter()]):
        routed = await Event.objects.aget(kind="routed")

    assert (default.pk, default._state.db) == (
        routed_ids["default"],
        "default",
    )
    assert (other.pk, other._state.db) == (routed_ids["other"], "other")
    assert (routed.pk, routed._state.db) == (routed_ids["other"], "other")
