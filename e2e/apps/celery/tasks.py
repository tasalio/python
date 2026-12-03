import tasalio
import tasalio.celery
from celery import Celery

tasalio.init(flush_interval_ms=500)
tasalio.celery.setup()
app = Celery("tasks", broker="redis://redis:6379/0")
app.conf.beat_schedule = {
    "ok": {"task": "tasks.ok", "schedule": 2.0, "options": {"headers": {"tasalio_heartbeat": "e2e-ok"}}},
    "fail": {"task": "tasks.fail", "schedule": 2.0, "options": {"headers": {"tasalio_heartbeat": "e2e-fail"}}},
}


@app.task
def ok() -> str:
    tasalio.track("celery job ran")
    return "done"


@app.task
def fail() -> None:
    raise ValueError("celery job failed")
