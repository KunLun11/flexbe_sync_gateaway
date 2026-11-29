"""Settings used by unit tests: SQLite + temporary uploads directory.

PostgreSQL-specific migration steps are guarded by the connection vendor, so
the same migrations can run on SQLite in CI without Docker.
"""

from __future__ import annotations

import tempfile

from config.settings import *  # noqa: F403

DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.sqlite3",
        "NAME": ":memory:",
    }
}

MEDIA_ROOT = tempfile.mkdtemp(prefix="flexbe-test-uploads-")
# ``collectstatic`` is not run for tests: static files are never requested,
# but WhiteNoise still warns when STATIC_ROOT is missing.
STATIC_ROOT = tempfile.mkdtemp(prefix="flexbe-test-static-")
PASSWORD_HASHERS = ["django.contrib.auth.hashers.MD5PasswordHasher"]
DEBUG = False
