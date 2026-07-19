from bson import ObjectId
from django.db import models
from django_mongodb_backend.fields import ObjectIdAutoField

from django_asyncquire.models import AsyncMongoModel


class Event(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    kind = models.CharField(max_length=80)


class DeleteCascadeParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteCascadeChild(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(DeleteCascadeParent, on_delete=models.CASCADE)
    name = models.CharField(max_length=80)


class DeleteProtectParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteProtectChild(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(DeleteProtectParent, on_delete=models.PROTECT)


class DeleteRestrictParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteRestrictChild(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(DeleteRestrictParent, on_delete=models.RESTRICT)


class DeleteNullableParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteNullableChild(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(
        DeleteNullableParent,
        null=True,
        on_delete=models.SET_NULL,
    )


class AnnotatedDeleteManager(models.Manager):
    def get_queryset(self):
        return (
            super()
            .get_queryset()
            .filter(active=True)
            .annotate(delete_order=models.F("rank"))
            .order_by("-delete_order")
        )


class DeleteAnnotatedParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteAnnotatedChild(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(
        DeleteAnnotatedParent,
        null=True,
        on_delete=models.SET_NULL,
    )
    active = models.BooleanField(default=True)
    rank = models.IntegerField(default=0)

    objects = AnnotatedDeleteManager()

    class Meta:
        base_manager_name = "objects"


DEFAULT_DELETE_PARENT_ID = ObjectId("000000000000000000000001")


class DeleteDefaultParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteDefaultChild(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(
        DeleteDefaultParent,
        default=DEFAULT_DELETE_PARENT_ID,
        on_delete=models.SET_DEFAULT,
    )


DELETE_FILTERED_DEFAULT_TARGET_ID = ObjectId("000000000000000000000004")


class FilteredDefaultDeleteManager(models.Manager):
    def get_queryset(self):
        return super().get_queryset().filter(active=True)


class DeleteFilteredDefaultParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteFilteredDefaultChild(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(
        DeleteFilteredDefaultParent,
        default=DELETE_FILTERED_DEFAULT_TARGET_ID,
        on_delete=models.SET_DEFAULT,
    )
    active = models.BooleanField(default=True)

    objects = FilteredDefaultDeleteManager()

    class Meta:
        base_manager_name = "objects"


def recursive_delete_handler(collector, field, sub_objs, using):
    collector.collect(
        sub_objs,
        source=field.remote_field.model,
        source_attr=field.name,
        nullable=field.null,
        fail_on_restricted=False,
    )


async def async_delete_handler(collector, field, sub_objs, using):
    return None


async def _delete_handler_awaitable():
    return None


def awaitable_delete_handler(collector, field, sub_objs, using):
    return _delete_handler_awaitable()


class DeleteRecursiveParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteRecursiveChild(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(
        DeleteRecursiveParent,
        on_delete=recursive_delete_handler,
    )


class DeleteAsyncHandlerParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteAsyncHandlerChild(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(
        DeleteAsyncHandlerParent,
        on_delete=async_delete_handler,
    )


class DeleteAwaitableHandlerParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteAwaitableHandlerChild(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(
        DeleteAwaitableHandlerParent,
        on_delete=awaitable_delete_handler,
    )


class DeleteMtiParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteMtiChild(DeleteMtiParent):
    detail = models.CharField(max_length=80)


class DeleteKeepMtiParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteKeepMtiProxy(DeleteKeepMtiParent):
    class Meta:
        proxy = True


class DeleteKeepMtiChild(DeleteKeepMtiParent):
    detail = models.CharField(max_length=80)


class DeleteKeepMtiProxyRelated(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(DeleteKeepMtiProxy, on_delete=models.CASCADE)


class DeleteKnownParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteKnownChild(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(
        DeleteKnownParent,
        on_delete=models.CASCADE,
        related_name="children",
    )
    name = models.CharField(max_length=80)


class DeleteNestedParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteNestedLeft(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(DeleteNestedParent, on_delete=models.CASCADE)


class DeleteNestedRight(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(DeleteNestedParent, on_delete=models.CASCADE)


class DeleteNestedLeftProtected(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    branch = models.ForeignKey(DeleteNestedLeft, on_delete=models.PROTECT)


class DeleteNestedRightProtected(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    branch = models.ForeignKey(DeleteNestedRight, on_delete=models.PROTECT)


class DeleteDiamondRoot(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteDiamondLeft(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    root = models.ForeignKey(DeleteDiamondRoot, on_delete=models.CASCADE)


class DeleteDiamondRight(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    root = models.ForeignKey(DeleteDiamondRoot, on_delete=models.CASCADE)


class DeleteDiamondShared(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    left = models.ForeignKey(DeleteDiamondLeft, on_delete=models.CASCADE)
    right = models.ForeignKey(DeleteDiamondRight, on_delete=models.CASCADE)


class DeleteOverlapRoot(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteOverlapBranch(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    root = models.ForeignKey(DeleteOverlapRoot, on_delete=models.CASCADE)


class DeleteOverlapRestricted(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    root = models.ForeignKey(DeleteOverlapRoot, on_delete=models.RESTRICT)
    branch = models.ForeignKey(DeleteOverlapBranch, on_delete=models.CASCADE)


DELETE_SET_TARGET_ID = ObjectId("000000000000000000000002")
DELETE_SET_CALLS: list[ObjectId] = []


def delete_set_value():
    DELETE_SET_CALLS.append(DELETE_SET_TARGET_ID)
    return DELETE_SET_TARGET_ID


class DeleteCallableSetParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteCallableSetChild(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(
        DeleteCallableSetParent,
        on_delete=models.SET(delete_set_value),
    )


DELETE_LAZY_SET_TARGET_ID = ObjectId("000000000000000000000003")


class DeleteLazyParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteLazyConstantChild(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(
        DeleteLazyParent,
        on_delete=models.SET(DELETE_LAZY_SET_TARGET_ID),
    )


class DeleteLazyNullChild(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(
        DeleteLazyParent,
        null=True,
        on_delete=models.SET_NULL,
    )


class DeleteEmptyCascadeParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteEmptyCascadeChild(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(
        DeleteEmptyCascadeParent,
        null=True,
        on_delete=models.CASCADE,
    )


DELETE_CPU_HANDLER_CALLS: list[str] = []


def cpu_only_delete_handler(collector, field, sub_objs, using):
    DELETE_CPU_HANDLER_CALLS.append(using)
    collector.add_field_update(field, None, sub_objs)


class DeleteCpuHandlerParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteCpuHandlerChild(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(
        DeleteCpuHandlerParent,
        null=True,
        on_delete=cpu_only_delete_handler,
    )


class AsyncDeleteCallable:
    calls = 0

    async def __call__(self, collector, field, sub_objs, using):
        type(self).calls += 1


ASYNC_DELETE_CALLABLE = AsyncDeleteCallable()


class DeleteAsyncCallableParent(AsyncMongoModel):
    id = ObjectIdAutoField(primary_key=True)
    name = models.CharField(max_length=80)


class DeleteAsyncCallableChild(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    parent = models.ForeignKey(
        DeleteAsyncCallableParent,
        on_delete=ASYNC_DELETE_CALLABLE,
    )
