from __future__ import annotations

import builtins
import importlib
import importlib.util
import linecache
import os
import re
import stat
import sys
import sysconfig
from types import FrameType, TracebackType
from typing import Any

from ._redact import SLACK, truncate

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


def _group_type() -> Any:
    # Python 3.10 has no exception groups of its own; anyio and trio raise the exceptiongroup backport's.
    found = getattr(builtins, "BaseExceptionGroup", None)
    if found is None and importlib.util.find_spec("exceptiongroup") is not None:
        found = importlib.import_module("exceptiongroup").BaseExceptionGroup
    return found or ()


_GROUP: Any = _group_type()
MAX_SOURCE_BYTES = 2 * 1024 * 1024
MAX_LINE_BYTES = 256


def in_app(path: str) -> bool:
    if not path or path.startswith("<") or _DEPENDENCIES.search(path):
        return False
    return not os.path.normcase(os.path.abspath(path)).startswith(_NOT_APP)


def _file(path: str) -> str:
    try:
        cwd = os.getcwd()
    except OSError:
        return path
    return path[len(cwd) + 1:] if path.startswith(cwd + os.sep) else path


def _source(path: str, module_globals: dict[str, Any]) -> list[str]:
    """A file's lines, read at most once and only when it is a regular file of at most 2 MB: a FIFO would block."""
    if path not in linecache.cache:
        try:
            found = os.stat(path)
        except OSError:
            found = None
        if found is not None and (not stat.S_ISREG(found.st_mode) or found.st_size > MAX_SOURCE_BYTES):
            return []
    return linecache.getlines(path, module_globals)


def _frame(frame: FrameType, line: int, lasti: int | None, context: int) -> dict[str, Any]:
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
    if app and line and context:
        source = _source(path, frame.f_globals)
        if 0 < line <= len(source) and source[line - 1].strip():
            # Cut with room to spare: the client redacts each line, then cuts it to MAX_LINE_BYTES.
            first = max(0, line - 1 - context)
            lines = [truncate(s[:MAX_LINE_BYTES + SLACK].rstrip("\r\n"), MAX_LINE_BYTES + SLACK) for s in source[first:line + context]]
            out["pre_context"] = lines[:line - 1 - first]
            out["context_line"] = lines[line - 1 - first]
            out["post_context"] = lines[line - first:]
    return out


def frames_from_traceback(tb: TracebackType | None, context: int = 5) -> list[dict[str, Any]]:
    walked = []
    while tb is not None:
        walked.append(tb)
        tb = tb.tb_next
    return [_frame(t.tb_frame, t.tb_lineno, t.tb_lasti, context) for t in walked[-50:]]


def frames_here(context: int = 5) -> list[dict[str, Any]]:
    """The caller's stack, crash last, without the SDK's own frames."""
    stack: list[FrameType] = []
    frame: FrameType | None = sys._getframe(1)
    while frame is not None and len(stack) < 200:
        stack.append(frame)
        frame = frame.f_back
    stack = [f for f in stack if not os.path.normcase(os.path.abspath(f.f_code.co_filename)).startswith(_SDK_DIR + os.sep)]
    stack.reverse()
    return [_frame(f, f.f_lineno, None, context) for f in stack[-50:]]


def describe(error: BaseException) -> str:
    try:
        text = str(error)
    except Exception:
        text = "<unprintable>"
    return truncate(text, 8192 + SLACK)


def exceptions(error: BaseException, context: int = 5) -> list[dict[str, Any]]:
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
            "stack": frames_from_traceback(exc.__traceback__, context),
        }
        if kind.__module__ not in ("builtins", "__main__"):
            item["module"] = kind.__module__
        out.append(item)
    return out


def notes(error: BaseException) -> list[str]:
    found = getattr(error, "__notes__", None)
    return [truncate(n, 1024 + SLACK) for n in found[:10] if isinstance(n, str)] if isinstance(found, list) else []
