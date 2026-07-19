import os

SECRET_KEY = "test"

INSTALLED_APPS = ["tests.test_app"]

MONGODB_URI = os.environ.get("MONGODB_URI")
SERVER_SELECTION_TIMEOUT_MS = 5_000 if MONGODB_URI else 50

DATABASES = {
    "default": {
        "ENGINE": "django_mongodb_backend",
        "NAME": "django_asyncquire_default",
        "HOST": MONGODB_URI,
        "OPTIONS": {
            "serverSelectionTimeoutMS": SERVER_SELECTION_TIMEOUT_MS,
        },
    },
    "other": {
        "ENGINE": "django_mongodb_backend",
        "NAME": "django_asyncquire_other",
        "HOST": MONGODB_URI,
        "OPTIONS": {
            "serverSelectionTimeoutMS": SERVER_SELECTION_TIMEOUT_MS,
        },
    },
}
