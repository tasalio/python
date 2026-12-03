from __future__ import annotations

from django.apps import AppConfig


class TasalioConfig(AppConfig):
    name = "tasalio.django"
    label = "tasalio"
    verbose_name = "Tasalio"

    def ready(self) -> None:
        from . import setup

        setup()
