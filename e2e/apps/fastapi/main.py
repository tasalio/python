import logging
import os

import httpx
from fastapi import FastAPI

import tasalio
from tasalio.fastapi import TasalioMiddleware

tasalio.init(flush_interval_ms=500)
log = logging.getLogger("e2e")
log.setLevel(logging.INFO)
app = FastAPI()
app.add_middleware(TasalioMiddleware)


@app.get("/users/{user_id}")
async def user(user_id: int) -> dict[str, int]:
    async with httpx.AsyncClient() as client:
        await client.get(os.environ["MOCK"] + "/__requests")
    tasalio.track("fastapi viewed user", {"user_id": user_id})
    log.info("fastapi loaded user")
    return {"ok": user_id}


@app.get("/boom")
async def boom() -> None:
    raise ValueError("fastapi boom")


@app.get("/logged")
async def logged() -> dict[str, bool]:
    try:
        raise KeyError("fastapi logged")
    except KeyError:
        log.exception("fastapi lookup failed")
    return {"ok": True}
