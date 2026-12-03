import os

import requests
from flask import Flask

import tasalio
from tasalio.flask import Tasalio

tasalio.init(flush_interval_ms=500)
app = Flask(__name__)
Tasalio(app)


@app.route("/users/<int:user_id>")
def user(user_id: int) -> str:
    requests.get(os.environ["MOCK"] + "/__requests")
    tasalio.track("flask viewed user", {"user_id": user_id})
    tasalio.logger.info("flask loaded user")
    return "ok"


@app.route("/boom")
def boom() -> str:
    raise ValueError("flask boom")
