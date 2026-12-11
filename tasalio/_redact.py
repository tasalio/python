"""What never leaves the app: values under secret keys, and secrets recognised by their shape (spec section 19)."""
from __future__ import annotations

import functools
import re
from collections.abc import Callable, Iterable, Mapping

FILTERED = "[Filtered]"
MIN_BYTES = 8
SLACK = 1024

# contracts/redacted-keys.json
KEYS = (
    "password", "passwd", "pwd", "passphrase", "secret", "token", "auth", "authorization", "api key", "apikey", "private key",
    "jwt", "bearer", "session", "session id", "sessionid", "sid", "cookie", "set cookie", "csrf", "xsrf", "credential",
    "credentials", "signature", "dsn", "connection string", "card number", "cvv", "cvc", "pin", "otp", "ssn", "iban",
)

# contracts/redact-patterns.json, in its order.
PATTERNS: tuple[dict[str, str], ...] = (
    {"name": "pem_private_key", "flags": "", "replace": "[Filtered]",
     "pattern": r"-----BEGIN[A-Z ]*PRIVATE KEY-----(?:[\s\S]*?-----END[A-Z ]*PRIVATE KEY-----|[\s\S]*$)"},
    {"name": "url_userinfo", "flags": "", "replace": "$1[Filtered]@",
     "pattern": r"([A-Za-z][A-Za-z0-9+.-]*://)[^/\s:@]*:[^/\s?#]*@"},
    {"name": "query_secret", "flags": "i", "replace": "$1[Filtered]",
     "pattern": r"([?&#;][^=&#\s]*(?:token|passw|pwd|secret|api[_-]?key|access[_-]?key|signature|credential|auth)[^=&#\s]*=|[?&#;](?:sig|key|code)=)"
                r'''[^&#\s"'<>]+'''},
    {"name": "assigned_secret", "flags": "i", "replace": "$1[Filtered]",
     "pattern": r"([A-Za-z0-9_.-]*(?:password|passwd|passphrase|secret|api[_-]?key|token|private[_-]?key|credential)[A-Za-z0-9_.-]*"
                r'''["']?[ \t]*[:=][ \t]*["']?)([^\s"',;&{}\[][^\s"',;&{}]{3,})'''},
    {"name": "jwt", "flags": "", "replace": "[Filtered]",
     "pattern": r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{2,}(?:\.[A-Za-z0-9_-]*)?"},
    {"name": "vendor_key", "flags": "", "replace": "[Filtered]",
     "pattern": r"\b(?:[sr]k_(?:live|test)_[A-Za-z0-9]{10,}|[a-z]{3}_sk_[A-Za-z0-9]{10,}|sk-(?:ant-|proj-)?[A-Za-z0-9_-]{20,}"
                r"|(?:AKIA|ASIA)[0-9A-Z]{16}|AIza[0-9A-Za-z_-]{35}|gh[pousr]_[A-Za-z0-9]{36,}|github_pat_[A-Za-z0-9_]{22,}"
                r"|glpat-[A-Za-z0-9_-]{20,}|xox[abeoprs]-[A-Za-z0-9-]{10,}|shp(?:at|ca|pa|ss)_[a-fA-F0-9]{32}|npm_[A-Za-z0-9]{36}"
                r"|SG\.[A-Za-z0-9_-]{22}\.[A-Za-z0-9_-]{43})"},
    {"name": "auth_scheme", "flags": "i", "replace": "$1 [Filtered]", "check": "credential",
     "pattern": r"\b(Bearer|Basic)[ \t]+([A-Za-z0-9._~+/=-]{12,})"},
    {"name": "card", "flags": "", "replace": "[Filtered]", "check": "luhn",
     "pattern": r"\b[2-6](?:[ -]?[0-9]){12,18}\b"},
    {"name": "iban", "flags": "", "replace": "[Filtered]", "check": "iban_mod97",
     "pattern": r"\b[A-Z]{2}[0-9]{2}(?:[ ]?[A-Z0-9]){11,30}\b"},
)

# The contract's patterns are linear in RE2. Python's engine backtracks, and four of them go quadratic on a long run
# with no match in it (2 KiB of one letter costs assigned_secret 60 ms). Each gets a lookahead that fails such a run
# in one pass and a second branch that steps over it, which changes no result.
_RUN = r"[A-Za-z0-9_.-]"
LINEAR: dict[str, dict[str, str]] = {
    "url_userinfo": {"skip": r"[A-Za-z0-9+.-]+"},
    "query_secret": {"guard": r"(?=[?&#;][^=&#\s]*=[^&#\s\"'<>])", "skip": r"[?&#;](?:[^=&#\s?;]|[?;](?!(?:sig|key|code)=))*"},
    "assigned_secret": {"guard": rf"(?={_RUN}*[\"']?[ \t]*[:=][ \t]*[\"']?[^\s\"',;&{{}}\[][^\s\"',;&{{}}]{{3}})", "skip": rf"{_RUN}+"},
    "jwt": {"skip": r"\beyJ[A-Za-z0-9_-]*"},
}


def _credential(found: re.Match[str], shift: int) -> bool:
    token = found.group(2 + shift)
    return any(c.isdigit() or c in "._~+/=-" for c in token) or (any(c.isupper() for c in token[1:]) and any(c.islower() for c in token))


def _luhn(found: re.Match[str], shift: int) -> bool:
    text, start, end = found.string, found.start(), found.end()
    if (start >= 2 and text[start - 1] == "." and text[start - 2].isdigit()) or (end + 1 < len(text) and text[end] == "." and text[end + 1].isdigit()):
        return False
    digits = [int(c) for c in found.group(0) if c.isdigit()]
    total = sum(d if i % 2 == 0 else d * 2 - (9 if d > 4 else 0) for i, d in enumerate(reversed(digits)))
    return 13 <= len(digits) <= 19 and total % 10 == 0


def _iban(found: re.Match[str], shift: int) -> bool:
    text = found.group(0).replace(" ", "")
    return 15 <= len(text) <= 34 and int("".join(str(int(c, 36)) for c in text[4:] + text[:4])) % 97 == 1


CHECKS: dict[str, Callable[[re.Match[str], int], bool]] = {"credential": _credential, "luhn": _luhn, "iban_mod97": _iban}


def _compile(spec: Mapping[str, str]) -> Callable[[str], str]:
    linear = LINEAR.get(spec["name"], {})
    skip = linear.get("skip")
    shift = 1 if skip else 0
    source = f"(?P<hit>{linear.get('guard', '')}{spec['pattern']})|{skip}" if skip else spec["pattern"]
    regex = re.compile(source, re.ASCII | (re.IGNORECASE if "i" in spec["flags"] else 0))
    template = re.sub(r"\$(\d)", lambda m: f"\\g<{int(m.group(1)) + shift}>", spec["replace"])
    check = CHECKS.get(spec.get("check", ""))

    def replace(found: re.Match[str]) -> str:
        if (skip and found.lastgroup != "hit") or (check is not None and not check(found, shift)):
            return found.group(0)
        return found.expand(template)

    return functools.partial(regex.sub, replace)


SCRUBS = tuple(_compile(spec) for spec in PATTERNS)
_PEM, _USERINFO, _QUERY, _ASSIGNED, _JWT, _VENDOR, _AUTH, _CARD, _IBAN = SCRUBS
_TRIGGER = re.compile(r"[0-9=:_.~+/\-]|A(?:KIA|SIA|Iza)|(?i:bearer|basic)")
_DIGIT = re.compile("[0-9]")


def patterns(text: str) -> str:
    """Every value pattern over text, in the contract's order.

    Each runs only when text holds what its match cannot do without, which is most of what an ordinary string costs.
    A replacement adds nothing a later pattern needs, so the checks read the text as it came.
    """
    if _TRIGGER.search(text) is None:
        return text
    low = text.lower()
    assigned = "=" in text or ":" in text
    if "-----BEGIN" in text:
        text = _PEM(text)
    if "@" in text and "://" in text:
        text = _USERINFO(text)
    if "=" in text:
        text = _QUERY(text)
    if assigned and ("pass" in low or "secret" in low or "key" in low or "token" in low or "credential" in low):
        text = _ASSIGNED(text)
    if "eyJ" in text:
        text = _JWT(text)
    if "_" in text or "-" in text or "AKIA" in text or "ASIA" in text or "AIza" in text or "SG." in text:
        text = _VENDOR(text)
    if "bearer" in low or "basic" in low:
        text = _AUTH(text)
    if _DIGIT.search(text) is not None:
        text = _IBAN(_CARD(text))
    return text
_SPLIT = re.compile(r"([a-z0-9])([A-Z])|([A-Z])([A-Z][a-z])")
_SURROGATE = re.compile("[\ud800-\udfff]")


def words(key: str) -> list[str]:
    return _SPLIT.sub(r"\1\3 \2\4", key).lower().replace("_", " ").replace("-", " ").replace(".", " ").split()


def matches(key: str, runs: Iterable[list[str]]) -> bool:
    """Whether one of runs appears in key's words as a run (spec section 19.2)."""
    found = words(key)
    return any(found[i:i + len(run)] == run for run in runs for i in range(len(found) - len(run) + 1))


def truncate(text: str, max_bytes: int) -> str:
    """Valid UTF-8 of at most max_bytes, cut on a code point. A lone surrogate becomes U+FFFD."""
    if text.isascii():
        return text if len(text) <= max_bytes else text[:max_bytes]
    text = text[:max_bytes]
    try:
        raw = text.encode("utf-8")
    except UnicodeEncodeError:
        text = _SURROGATE.sub("�", text)
        raw = text.encode("utf-8")
    return text if len(raw) <= max_bytes else raw[:max_bytes].decode("utf-8", "ignore")


def tail(text: str, max_bytes: int) -> str:
    """The last max_bytes of text as valid UTF-8, cut on a code point."""
    text = truncate(text[-max_bytes:], max_bytes * 4)
    raw = text.encode("utf-8")
    return text if len(raw) <= max_bytes else raw[-max_bytes:].decode("utf-8", "ignore")


class Scrubber:
    """One client's redaction: the built-in keys and patterns, plus its redacted_keys and redact_values."""

    def __init__(self, keys: Iterable[object] = (), values: Iterable[object] = ()) -> None:
        keys = list(keys)
        self.runs = [run for key in (*KEYS, *keys) if isinstance(key, str) and (run := words(key))]
        self.patterns = [key for key in keys if isinstance(key, re.Pattern)]
        self.values: list[str] = []
        self.add(values)
        self._known: dict[str, bool] = {}

    def add(self, values: Iterable[object]) -> None:
        found = {v for v in values if isinstance(v, str) and len(v.encode("utf-8", "replace")) >= MIN_BYTES}
        self.values = sorted(found.union(self.values), key=len, reverse=True)

    def key(self, name: str) -> bool:
        known = self._known.get(name)
        if known is None:
            if len(self._known) >= 4096:
                self._known.clear()
            known = self._known[name] = matches(name, self.runs) or any(pattern.search(name) for pattern in self.patterns)
        return known

    def text(self, text: str, limit: int) -> str:
        """text as it may be sent: cut to its limit and a little more, redacted, then cut to its limit."""
        text = truncate(text, limit + SLACK)
        if len(text) >= MIN_BYTES or len(text.encode("utf-8")) >= MIN_BYTES:
            for value in self.values:
                if value in text:
                    text = text.replace(value, FILTERED)
            text = patterns(text)
        return truncate(text, limit)

    def env(self, environ: Mapping[str, str]) -> list[str]:
        """The values of environment variables named like secrets: the only way to catch a secret with no shape. PWD and
        OLDPWD match "pwd", and the working directory would filter every path in every stack."""
        return [v for k, v in environ.items()
                if len(v.encode("utf-8", "replace")) >= 12 and not v.isdigit() and k not in ("PWD", "OLDPWD") and self.key(k)]
