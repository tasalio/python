from __future__ import annotations

from typing import Any

from django.core.management.base import BaseCommand, CommandError


class Command(BaseCommand):
    help = "Sends an error, an event, a log and a span to Tasalio and prints what ingest answered for each."

    def handle(self, *args: Any, **options: Any) -> None:
        from tasalio import _ensure
        from tasalio.__main__ import run

        if run(_ensure()):
            raise CommandError("not everything was accepted")
