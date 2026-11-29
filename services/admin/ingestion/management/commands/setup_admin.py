"""Django management command: create the local demo superuser.

Runs on every container start; does nothing unless both
``DJANGO_ADMIN_USERNAME`` and ``DJANGO_ADMIN_PASSWORD`` are set.
"""

from __future__ import annotations

import os

from django.contrib.auth import get_user_model
from django.core.management.base import BaseCommand


class Command(BaseCommand):
    help = "Create the admin superuser from environment variables (idempotent)."

    def handle(self, *args, **options) -> None:
        username = os.getenv("DJANGO_ADMIN_USERNAME", "").strip()
        password = os.getenv("DJANGO_ADMIN_PASSWORD", "")
        email = os.getenv("DJANGO_ADMIN_EMAIL", "admin@example.com")

        if not username or not password:
            self.stdout.write("setup_admin: DJANGO_ADMIN_* не заданы — пропуск")
            return

        user_model = get_user_model()
        user, created = user_model.objects.get_or_create(
            username=username,
            defaults={"email": email, "is_staff": True, "is_superuser": True},
        )
        if created:
            user.set_password(password)
            user.save(update_fields=["password"])
            self.stdout.write(f"setup_admin: создан суперпользователь {username}")
        else:
            self.stdout.write(f"setup_admin: пользователь {username} уже существует")
