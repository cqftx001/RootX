"""Turns a log line of StreamHub into its pattern (K9 of the plan). Only the pattern leaves the tool: what a
message says about one user, one video or one connection is masked first. The rest of it is still text that
somebody else wrote, so it is data and never an instruction."""

import json
import re
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any

from rootcause.tools import models as m

LENGTH = 200  # of a pattern; the rest of a message is mostly values
_MASKS = tuple(
    (re.compile(pattern), mask)
    for pattern, mask in (
        # Up to the end if it is not closed. An apostrophe within a word closes nothing.
        (r"(?<!\w)'(?:[^']|'(?=\w))*(?:'|$)", "<text>"),
        (r'"(?:\\.|[^"])*(?:"|$)', "<text>"),
        (r"\b[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}\b", "<id>"),
        (r"\S{1,64}@[\w-]+(?:\.[\w-]+)+", "<mail>"),
        (r"(?<=@)[0-9a-f]{1,16}\b", "<id>"),  # of a Java object
        (r"\b0x[0-9a-fA-F]+\b|\b(?=\d*[a-fA-F])(?=[a-fA-F]*\d)[0-9a-fA-F]{8,}\b", "<id>"),
        (r"\d+(?:[.:]\d+)*", "<n>"),
    )
)
_CLASS = re.compile(r"(?:Caused by: )?((?:[a-z_][\w$]*\.)+[A-Z][\w$]*)(?=:|\s|$)", re.A)


def pattern(message: str) -> str:
    [text] = message.strip().splitlines()[:1] or [""]
    if len(text) > 10 * LENGTH:  # not within a word: half an address is not recognized as one
        text = text[: 10 * LENGTH].rpartition(" ")[0] or "<text>"
    text = "".join(c if c.isprintable() else " " for c in text)
    for expression, mask in _MASKS:
        text = expression.sub(mask, text)
    text = " ".join(text.split())
    return (text if len(text) <= LENGTH else f"{text[:LENGTH]}…") or "(no text)"


def exception(stack: str | None) -> str | None:
    """The class of the innermost cause. Its message can hold anything, so it is left out. A message of
    several lines can pretend to have a cause, but nothing that does not look like the name of a class."""
    if not stack:
        return None
    lines = [line for line in stack.splitlines() if line]
    causes = [line for line in lines if line.startswith("Caused by: ")]
    found = _CLASS.match(causes[-1] if causes else lines[0]) if lines else None
    return found[1] if found and len(found[1]) <= LENGTH else None


def read(result: Iterable[dict[str, Any]]) -> list[m.LogLine]:
    """Of the streams that Loki returns, the newest line first."""
    lines = []
    for stream in result:
        for nanos, raw in stream["values"]:
            entry = json.loads(raw)
            lines.append(
                m.LogLine(
                    at=datetime.fromtimestamp(int(nanos) // 1000 / 1e6, UTC),
                    level=entry["level"],
                    logger=entry["logger_name"],
                    pattern=pattern(entry["message"]),
                    exception=exception(entry.get("stack_trace")),
                )
            )
    return sorted(lines, key=lambda line: line.at, reverse=True)
