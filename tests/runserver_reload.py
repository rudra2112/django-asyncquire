"""Verify wheel-only native CRUD across Django runserver autoreload."""

import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from contextlib import suppress
from pathlib import Path
from textwrap import dedent
from typing import TextIO
from urllib.error import URLError
from urllib.request import urlopen

from pymongo import MongoClient


def write_project(root: Path, marker: str) -> Path:
    package = root / "consumer"
    app = root / "probeapp"
    package.mkdir(exist_ok=True)
    app.mkdir(exist_ok=True)
    for path in (package / "__init__.py", app / "__init__.py"):
        path.touch()

    (root / "manage.py").write_text(
        dedent(
            """\
            import os
            import sys

            from django.core.management import execute_from_command_line

            os.environ.setdefault("DJANGO_SETTINGS_MODULE", "consumer.settings")
            execute_from_command_line(sys.argv)
            """
        )
    )
    (package / "settings.py").write_text(
        dedent(
            """\
            import os

            SECRET_KEY = "runserver-smoke"
            DEBUG = True
            INSTALLED_APPS = ["probeapp"]
            MIDDLEWARE = []
            ROOT_URLCONF = "consumer.urls"
            WSGI_APPLICATION = "consumer.wsgi.application"
            DATABASES = {
                "default": {
                    "ENGINE": "django_mongodb_backend",
                    "NAME": os.environ["MONGODB_DB"],
                    "HOST": os.environ["MONGODB_URI"],
                }
            }
            DEFAULT_AUTO_FIELD = "django_mongodb_backend.fields.ObjectIdAutoField"
            """
        )
    )
    (package / "urls.py").write_text(
        "from django.urls import path\n"
        "from probeapp.views import probe\n\n"
        'urlpatterns = [path("probe/", probe)]\n'
    )
    (package / "wsgi.py").write_text(
        'import os\n\nos.environ.setdefault("DJANGO_SETTINGS_MODULE", '
        '"consumer.settings")\n\n'
        "from django.core.wsgi import get_wsgi_application\n\n"
        "application = get_wsgi_application()\n"
    )
    (app / "models.py").write_text(
        dedent(
            """\
            from django.db import models
            from django_asyncquire.models import AsyncMongoModel


            class Event(AsyncMongoModel):
                kind = models.CharField(max_length=100)
            """
        )
    )
    views = app / "views.py"
    views.write_text(
        dedent(
            f"""\
            import asyncio
            import os
            import uuid
            from weakref import WeakKeyDictionary

            import django_asyncquire
            import django_asyncquire.clients as async_clients
            from django.http import JsonResponse

            from .models import Event

            MARKER = {marker!r}
            LOOP_TOKENS = WeakKeyDictionary()
            CREATED_CLIENTS = 0
            CLOSED_CLIENTS = 0
            ORIGINAL_CREATE_CLIENT = async_clients._create_client


            class TrackedClient:
                def __init__(self, client):
                    global CREATED_CLIENTS
                    self.client = client
                    CREATED_CLIENTS += 1

                def __getitem__(self, key):
                    return self.client[key]

                async def close(self):
                    global CLOSED_CLIENTS
                    try:
                        await self.client.close()
                    finally:
                        CLOSED_CLIENTS += 1


            def create_tracked_client(connection):
                return TrackedClient(ORIGINAL_CREATE_CLIENT(connection))


            async_clients._create_client = create_tracked_client


            async def probe(request):
                loop = asyncio.get_running_loop()
                loop_token = LOOP_TOKENS.setdefault(loop, uuid.uuid4().hex)
                token = f"{{MARKER}}-{{uuid.uuid4().hex}}"
                event = await Event.objects.acreate(kind=token)
                read = await Event.objects.aget(pk=event.pk)
                matched = await Event.objects.filter(pk=event.pk).aupdate(
                    kind=f"{{token}}-updated"
                )
                updated = await Event.objects.aget(pk=event.pk)
                deleted, _ = await Event.objects.filter(pk=event.pk).adelete()
                try:
                    await Event.objects.aget(pk=event.pk)
                except Event.DoesNotExist:
                    missing = True
                else:
                    missing = False
                return JsonResponse(
                    {{
                        "ok": (
                            read.kind == token
                            and matched == 1
                            and updated.kind == f"{{token}}-updated"
                            and deleted == 1
                            and missing
                        ),
                        "marker": MARKER,
                        "pid": os.getpid(),
                        "loop_token": loop_token,
                        "package_path": django_asyncquire.__file__,
                        "created_clients": CREATED_CLIENTS,
                        "closed_clients": CLOSED_CLIENTS,
                    }}
                )
            """
        )
    )
    return views


def wait_for_probe(
    url: str,
    marker: str,
    log: Path,
    process: subprocess.Popen,
    *,
    required_pid: int | None = None,
    excluded_pid: int | None = None,
) -> dict:
    deadline = time.monotonic() + 45
    last_error: object = "server not ready"
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise AssertionError(f"runserver exited early:\n{log.read_text()[-4000:]}")
        try:
            with urlopen(url, timeout=2) as response:
                payload = json.load(response)
            if (
                payload["ok"]
                and payload["marker"] == marker
                and (required_pid is None or payload["pid"] == required_pid)
                and (excluded_pid is None or payload["pid"] != excluded_pid)
            ):
                return payload
            last_error = payload
        except (OSError, URLError, ValueError) as error:
            last_error = error
        time.sleep(0.2)
    raise AssertionError(
        f"runserver probe timed out: {last_error!r}\n{log.read_text()[-4000:]}"
    )


def stop_runserver(process: subprocess.Popen) -> None:
    with suppress(ProcessLookupError):
        os.killpg(process.pid, signal.SIGTERM)
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        with suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        process.wait(timeout=5)
    else:
        # The autoreload child can briefly outlive its watcher.
        with suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)


def start_runserver(
    python: Path,
    root: Path,
    env: dict[str, str],
) -> tuple[subprocess.Popen, TextIO, str, Path, dict]:
    for attempt in range(3):
        process = None
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            port = reserved.getsockname()[1]
        address = f"http://127.0.0.1:{port}"
        log = root / f"runserver-{attempt}.log"
        output = log.open("w")
        try:
            process = subprocess.Popen(
                [python, "manage.py", "runserver", f"127.0.0.1:{port}"],
                cwd=root,
                env=env,
                stdout=output,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
            first = wait_for_probe(
                f"{address}/probe/",
                "before",
                log,
                process,
            )
        except BaseException:
            if process is not None:
                stop_runserver(process)
            output.close()
            port_conflict = "already in use" in log.read_text().lower()
            if port_conflict and attempt < 2:
                continue
            raise
        return process, output, address, log, first
    raise AssertionError("runserver couldn't bind an available port")


def main() -> None:
    if len(sys.argv) < 2:
        raise SystemExit("usage: runserver_reload.py WHEEL [REQUIREMENT ...]")
    mongo_uri = os.environ["MONGODB_URI"]
    wheel = Path(sys.argv[1]).resolve()
    requirements = sys.argv[2:]
    database = f"django_asyncquire_reload_{uuid.uuid4().hex}"

    try:
        with tempfile.TemporaryDirectory(prefix="django-asyncquire-runserver-") as tmp:
            root = Path(tmp)
            environment = root / ".venv"
            subprocess.run([sys.executable, "-m", "venv", environment], check=True)
            python = environment / "bin" / "python"
            subprocess.run(
                [
                    python,
                    "-m",
                    "pip",
                    "install",
                    "--disable-pip-version-check",
                    "--quiet",
                    wheel,
                    *requirements,
                ],
                check=True,
            )
            views = write_project(root, "before")
            env = {
                **os.environ,
                "MONGODB_DB": database,
                "PYTHONUNBUFFERED": "1",
            }
            subprocess.run(
                [python, "manage.py", "migrate", "--run-syncdb", "--noinput"],
                cwd=root,
                env=env,
                check=True,
                stdout=subprocess.DEVNULL,
            )

            process, output, address, log, first = start_runserver(
                python,
                root,
                env,
            )
            try:
                second = wait_for_probe(
                    f"{address}/probe/",
                    "before",
                    log,
                    process,
                    required_pid=first["pid"],
                )
                assert second["loop_token"] != first["loop_token"]
                time.sleep(1.1)
                views.write_text(
                    views.read_text().replace(
                        "MARKER = 'before'",
                        "MARKER = 'after'",
                    )
                )
                reloaded = wait_for_probe(
                    f"{address}/probe/",
                    "after",
                    log,
                    process,
                    excluded_pid=first["pid"],
                )
                installed_environment = environment.resolve()
                for payload in (first, second, reloaded):
                    assert payload["created_clients"] > 0
                    assert payload["closed_clients"] == payload["created_clients"]
                    assert (
                        Path(payload["package_path"])
                        .resolve()
                        .is_relative_to(installed_environment)
                    )
            finally:
                stop_runserver(process)
                output.close()
    finally:
        client = MongoClient(mongo_uri)
        client.drop_database(database)
        client.close()


if __name__ == "__main__":
    main()
