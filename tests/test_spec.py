from __future__ import annotations

import asyncio
import warnings
from typing import Any

import pytest
from spec_runner import ENDING, MANIFEST, execute, execute_apart, load

CAPABILITIES = set(MANIFEST["capabilities"])


def cases(*files: str) -> list[Any]:
    out = []
    for name in files:
        for case in load(name):
            if case.get("capability") not in CAPABILITIES:
                continue
            reason = MANIFEST["skipped"].get(case["name"])
            marks = [pytest.mark.skip(reason=reason)] if reason else []
            out.append(pytest.param(case, id=case["name"], marks=marks))
    return out


@pytest.mark.parametrize("case", cases("scenarios", "otlp", "config", "redaction"))
def test_scenario(case: dict[str, Any]) -> None:
    if any(step["do"] in ENDING for step in case["steps"]):
        execute_apart(case)
    else:
        asyncio.run(execute(case))


@pytest.mark.parametrize("case", cases("heartbeats"))
def test_heartbeat(case: dict[str, Any]) -> None:
    asyncio.run(execute(case, heartbeats=True))


@pytest.mark.parametrize("case", cases("hostile"))
def test_hostile(case: dict[str, Any]) -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        asyncio.run(execute(case))
