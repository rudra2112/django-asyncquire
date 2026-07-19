from django.db import models
from django_mongodb_backend.fields import ObjectIdAutoField

from django_asyncquire.managers import AsyncMongoManager


class Event(models.Model):
    id = ObjectIdAutoField(primary_key=True)
    kind = models.CharField(max_length=80)

    objects = AsyncMongoManager()
