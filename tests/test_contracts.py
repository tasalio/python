from __future__ import annotations

import contextvars
import email.utils
import json
import re
import time
from typing import Any

import pytest
from spec_runner import FIXTURES, MANIFEST, load

from tasalio import _redact
from tasalio._client import BOTS, LONG_ATTRIBUTES, MAX_ATTRIBUTES, MAX_BODY_BYTES, _Scrubber
from tasalio._normalize import FILTERED, Normalizer, fnv1a, parse_traits, reduce_path, reduce_url, request_headers
from tasalio._options import parse
from tasalio._redact import Scrubber
from tasalio._scope import Scope
from tasalio._transport import decide, hold_categories

CONTRACTS = FIXTURES.parent / "contracts"
CAPABILITIES = set(MANIFEST["capabilities"])

ENDPOINT_CATEGORIES = {"/v1/batch": ("event", "identify"), "/v1/errors": ("error",), "/v1/identify": ("identify",)}


def params(name: str, fault: bool = False) -> list[Any]:
    return [pytest.param(c, id=c.get("name") or c.get("unit"),
                         marks=[pytest.mark.skip(reason=MANIFEST["skipped"][c["name"]])] if c.get("name") in MANIFEST["skipped"] else [])
            for c in load(name) if c.get("capability", "common") in CAPABILITIES and ("fault" in c) == fault]


def contract(name: str) -> Any:
    return json.loads((CONTRACTS / f"{name}.json").read_text(encoding="utf-8"))


def test_the_embedded_contracts_are_the_vendored_ones() -> None:
    patterns = contract("redact-patterns")
    assert list(_redact.PATTERNS) == patterns["patterns"]
    assert (patterns["mask"], patterns["minBytes"]) == (_redact.FILTERED, _redact.MIN_BYTES)
    assert set(_redact.CHECKS) == set(patterns["checks"])
    assert list(_redact.KEYS) == contract("redacted-keys")["keys"]
    assert list(BOTS) == [entry.lower() for entry in contract("bot-user-agents")["substrings"]]
    otlp = contract("limits")["otlp"]
    assert (otlp["maxAttributes"], otlp["maxBodyTextBytes"]) == (MAX_ATTRIBUTES, MAX_BODY_BYTES)
    assert dict.fromkeys(otlp["longValueKeys"], otlp["maxLongValueBytes"]) == LONG_ATTRIBUTES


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
    assert decision.network == (case.get("wait") == "network")
    if "wait" in case and not decision.network:
        assert decision.wait == (0 if case["wait"] == "escalating" else case["wait"])
        assert decision.local == (case["action"] == "retry" and "Retry-After" not in headers)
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
    keys = [re.compile(m.group(1), re.I) if (m := re.fullmatch("/(.*)/i", k)) else k for k in case.get("redactedKeys", [])]
    scrub = Scrubber(keys, case.get("redactValues", []))
    if "framework" in case:
        # The Django adapter hands the scope sensitive_post_parameters' names for the request that is running.
        assert case["framework"]["name"] == "django"
        scope = Scope(None)  # type: ignore[arg-type]
        scope.key_resolver = lambda: case["framework"]["list"]
        scrub = _Scrubber(contextvars.ContextVar("scope", default=scope), keys, case.get("redactValues", []))
    if case["kind"] == "headers":
        sent = request_headers({k.lower(): v for k, v in case["in"].items()}, case["sendDefaultPii"], scrub)
        assert sent == {k.lower(): v for k, v in case["out"].items()}
    elif case["kind"] == "text":
        assert scrub.text(case["in"], 8192) == case["out"]
    elif case["kind"] == "key":
        assert scrub.key(case["in"]) == case["filtered"]
        assert Normalizer(scrub).props({case["in"]: "value"}) == {case["in"]: FILTERED if case["filtered"] else "value"}
    else:
        assert (reduce_path if case["kind"] == "path" else reduce_url)(case["in"]) == case["out"]


@pytest.mark.parametrize("case", params("release"))
def test_release(case: dict[str, Any]) -> None:
    assert parse(case.get("options") or {}, case["env"])[0].release == case["release"]


def test_kamal_names_the_release_after_the_other_hosts_and_before_ci() -> None:
    env = {"KAMAL_VERSION": "kamal", "GITHUB_SHA": "ci"}
    assert parse({}, env)[0].release == "kamal"
    assert parse({}, {**env, "SOURCE_VERSION": "host"})[0].release == "host"


@pytest.mark.parametrize("text", ["a" * 40_000, "token" * 8000, ";" * 40_000 + " token", "SELECT * FROM t WHERE id IN (" + "?," * 8000 + "?)",
                                  "AB12" * 8000, "eyJ" * 12_000, "://" * 12_000, "=" * 40_000, "password" * 5000 + "=" * 100])
def test_the_value_patterns_stay_linear(text: str) -> None:
    started = time.perf_counter()
    Scrubber().text(text, 40_000)
    assert time.perf_counter() - started < 0.25


def test_skipping_a_pattern_never_changes_the_result() -> None:
    def every(text: str) -> str:
        for scrub in _redact.SCRUBS:
            text = scrub(text)
        return text

    texts = [c["in"] for c in load("privacy") if c["kind"] == "text"]
    texts += ["AKIAIOSFODNNSEVENEXA", "BEARER abcdefghijkl+", "Basic QWxhZGRpbjpvcGVu", "AIza" + "a" * 35, "SG." + "a" * 22 + "." + "b" * 43,
              "PASSWORD: hunter22", "Api-Key=abcd1234", "x eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIx y", "ftp://u:p@h/x", "4242-4242-4242-4242"]
    for text in texts:
        assert _redact.patterns(text) == every(text), text


def test_strings_are_cut_on_a_code_point_and_stay_valid() -> None:
    assert _redact.truncate("a" * 254 + "é", 255) == "a" * 254
    assert _redact.truncate("bad \ud800 text", 255) == "bad \ufffd text"
    assert _redact.tail("é" + "b" * 9, 10) == "b" * 9
    assert Scrubber().text("x" * 250 + " eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmN", 255) == "x" * 250 + " [Fil"


@pytest.mark.parametrize("case", params("sampling"))
def test_sampling(case: dict[str, Any]) -> None:
    assert fnv1a(case["unit"]) == pytest.approx(case["hash"], abs=1e-12)


@pytest.mark.parametrize("case", params("stacks"))
def test_stacks(case: dict[str, Any]) -> None:
    raise AssertionError("every stacks.json case is skipped in tasalio-spec.json")


def test_spec_copy_is_vendored() -> None:
    assert (FIXTURES.parent / "VERSION").read_text().strip() == MANIFEST["spec"]


def test_spec_constant_is_the_vendored_version() -> None:
    from tasalio._client import SPEC

    assert (FIXTURES.parent / "VERSION").read_text().strip() == SPEC
