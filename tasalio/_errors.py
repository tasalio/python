from __future__ import annotations

import builtins
import linecache
import os
import re
import sys
import sysconfig
from types import FrameType, TracebackType
from typing import Any

from ._normalize import truncate

NOISE = (
    "ResizeObserver loop limit exceeded",
    "ResizeObserver loop completed with undelivered notifications",
    "Script error.",
    "Non-Error promise rejection captured",
    "Non-Error exception captured",
)
_SDK_DIR = os.path.normcase(os.path.dirname(os.path.abspath(__file__)))
_NOT_APP = tuple({os.path.normcase(os.path.abspath(p)) + os.sep for p in (sysconfig.get_paths().get("stdlib"), sysconfig.get_paths().get("platstdlib")) if p}
                 | {_SDK_DIR + os.sep})
_DEPENDENCIES = re.compile(r"[\\/](?:dist|site)-packages[\\/]", re.IGNORECASE)
_CWD = os.getcwd()
_GROUP: Any = getattr(builtins, "BaseExceptionGroup", ())


def in_app(path: str) -> bool:
    if not path or path.startswith("<") or _DEPENDENCIES.search(path):
        return False
    return not os.path.normcase(os.path.abspath(path)).startswith(_NOT_APP)


def _file(path: str) -> str:
    if path.startswith(_CWD + os.sep):
        return path[len(_CWD) + 1:]
    return path


def _frame(frame: FrameType, line: int, lasti: int | None) -> dict[str, Any]:
    code = frame.f_code
    path = code.co_filename
    app = in_app(path)
    out: dict[str, Any] = {
        "file": truncate(_file(path), 512),
        "line": line,
        "function": truncate(getattr(code, "co_qualname", code.co_name), 512),
        "in_app": app,
    }
    module = frame.f_globals.get("__name__")
    if isinstance(module, str):
        out["module"] = truncate(module, 512)
    if lasti is not None and lasti >= 0 and hasattr(code, "co_positions"):
        try:
            col = list(code.co_positions())[lasti // 2][2]
            if col is not None:
                out["col"] = col
        except (IndexError, ValueError):
            pass
    if app and line:
        lines = [linecache.getline(path, n, frame.f_globals).rstrip("\r\n") for n in range(max(1, line - 5), line + 6)]
        current = line - max(1, line - 5)
        if current < len(lines) and lines[current]:
            out["pre_context"] = [truncate(s, 512) for s in lines[:current]]
            out["context_line"] = truncate(lines[current], 512)
            out["post_context"] = [truncate(s, 512) for s in lines[current + 1:]]
    return out


def frames_from_traceback(tb: TracebackType | None) -> list[dict[str, Any]]:
    walked = []
    while tb is not None:
        walked.append(tb)
        tb = tb.tb_next
    return [_frame(t.tb_frame, t.tb_lineno, t.tb_lasti) for t in walked[-50:]]


def frames_here() -> list[dict[str, Any]]:
    """The caller's stack, crash last, without the SDK's own frames."""
    stack: list[FrameType] = []
    frame: FrameType | None = sys._getframe(1)
    while frame is not None and len(stack) < 200:
        stack.append(frame)
        frame = frame.f_back
    stack = [f for f in stack if not os.path.normcase(os.path.abspath(f.f_code.co_filename)).startswith(_SDK_DIR + os.sep)]
    stack.reverse()
    return [_frame(f, f.f_lineno, None) for f in stack[-50:]]


def describe(error: BaseException) -> str:
    try:
        text = str(error)
    except Exception:
        text = "<unprintable>"
    return truncate(text, 8192)


def exceptions(error: BaseException) -> list[dict[str, Any]]:
    """The cause chain, thrown first, frames crash last. An exception group is followed by its exceptions, depth first."""
    chain: list[BaseException] = []

    def walk(current: BaseException | None) -> None:
        while current is not None and len(chain) < 5 and all(current is not seen for seen in chain):
            chain.append(current)
            if isinstance(current, _GROUP):
                for child in current.exceptions:
                    walk(child)
            current = current.__cause__ or (None if current.__suppress_context__ else current.__context__)

    walk(error)
    out = []
    for exc in chain:
        kind = type(exc)
        item: dict[str, Any] = {
            "type": truncate(kind.__qualname__, 256),
            "value": describe(exc),
            "stack": frames_from_traceback(exc.__traceback__),
        }
        if kind.__module__ not in ("builtins", "__main__"):
            item["module"] = kind.__module__
        out.append(item)
    return out


def notes(error: BaseException) -> list[str]:
    found = getattr(error, "__notes__", None)
    return [truncate(str(n), 1024) for n in found[:10]] if isinstance(found, list) else []
