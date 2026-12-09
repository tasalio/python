from __future__ import annotations

import email.utils
import json
import re
import time
from typing import Any

import pytest
from spec_runner import FIXTURES, MANIFEST, load

from tasalio._normalize import fnv1a, parse_traits, reduce_path, reduce_url, request_headers
from tasalio._transport import decide, hold_categories

ENDPOINT_CATEGORIES = {"/v1/batch": ("event", "identify"), "/v1/errors": ("error",), "/v1/identify": ("identify",)}


def params(name: str) -> list[Any]:
    return [pytest.param(c, id=c.get("name") or c.get("unit"),
                         marks=[pytest.mark.skip(reason=MANIFEST["skipped"][c["name"]])] if c.get("name") in MANIFEST["skipped"] else [])
            for c in load(name)]


@pytest.mark.parametrize("case", params("responses"))
def test_response(case: dict[str, Any]) -> None:
    now = time.time()
    headers = {k: email.utils.formatdate(now + int(m.group(1)), usegmt=True) if (m := re.fullmatch(r"<<now\+(\d+)s as HTTP-date>>", v)) else v
               for k, v in (case.get("headers") or {}).items()}
    endpoint = case.get("endpoint", "/v1/batch")
    decision = decide(case["status"], case["body"], headers, now=now)
    assert decision.action == case["action"]
    if case["action"] == "degrade":
        assert case["degrade"] == "disableGzip"
    if "wait" in case:
        assert decision.wait == (0 if case["wait"] == "escalating" else case["wait"])
    if "categories" in case:
        assert hold_categories(ENDPOINT_CATEGORIES[endpoint], decision.categories) == case["categories"]
    assert decision.billing == bool(case.get("billing"))


@pytest.mark.parametrize("case", params("traits"))
def test_traits(case: dict[str, Any]) -> None:
    def expand(value: Any) -> Any:
        if isinstance(value, str) and (m := re.fullmatch(r"<<(\d+) x( quoted)?>>", value)):
            return json.dumps("x" * int(m.group(1))) if m.group(2) else "x" * int(m.group(1))
        if isinstance(value, dict):
            return {k: expand(v) for k, v in value.items()}
        return value

    given = expand(case["in"])
    sets, once, unset, drops = parse_traits(given.get("$set"), given.get("$set_once"), given.get("$unset"))
    out = expand(case["out"])
    assert {k: json.dumps(v) for k, v in sets.items()} == out["set"]
    assert {k: json.dumps(v) for k, v in once.items()} == out["setOnce"]
    assert unset == out["unset"]
    assert sorted(map(json.dumps, drops)) == sorted(map(json.dumps, out["drops"]))


@pytest.mark.parametrize("case", params("privacy"))
def test_privacy(case: dict[str, Any]) -> None:
    if case["kind"] == "headers":
        sent = request_headers({k.lower(): v for k, v in case["in"].items()}, case["sendDefaultPii"], case.get("redactedKeys", []))
        assert sent == {k.lower(): v for k, v in case["out"].items()}
    else:
        assert (reduce_path if case["kind"] == "path" else reduce_url)(case["in"]) == case["out"]


@pytest.mark.parametrize("case", params("sampling"))
def test_sampling(case: dict[str, Any]) -> None:
    assert fnv1a(case["unit"]) == pytest.approx(case["hash"], abs=1e-12)


@pytest.mark.parametrize("case", params("stacks"))
def test_stacks(case: dict[str, Any]) -> None:
    raise AssertionError("every stacks.json case is skipped in tasalio-spec.json")


def test_spec_copy_is_vendored() -> None:
    assert (FIXTURES.parent / "VERSION").read_text().strip() == MANIFEST["spec"]
