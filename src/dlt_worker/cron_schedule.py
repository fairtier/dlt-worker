"""A schedule is held to workspace-api's cron rule, not to croniter's.

workspace-api takes a five-field cron expression of ``*``, values, ranges,
lists and steps, month and weekday names in any case, and nothing else: no
``@daily`` shortcuts, no seconds or year field, no ``L``, ``#``, ``?`` or
``W``, and none of the forms croniter and the Console's preview read
differently (a ``*`` inside a list, a step after a single value, a signed
number: ``ValidateCronSchedule``, workspace-api's README "One schedule
rule", which the Console's cron editor keeps). croniter parses all of
those, so a pipeline file workspace-api refuses for its schedule would
still run here. This module is the one check the worker makes instead,
before croniter sees a schedule; it refuses, it never reads a refused form
some other way:

* the pattern is the one workspace-api publishes for ``schedule`` in its
  pipeline file schema (``properties.schedule.pattern`` of the vendored
  ``schemas/workspace_pipeline.schema.json``, the same pattern its
  transformation and workflow schemas carry), never a copy written here;
* a range that runs backwards (``6-2``) is the one rule the pattern cannot
  state (workspace-api's ``definitionSchemaGaps``), checked as its validator
  does;
* what croniter reads otherwise than the rule means is handed to it in the
  rule's meaning (:func:`for_croniter`): a number with leading zeros, a
  range whose ends are one value, a ``*/1`` day field.

Nothing here imports dlt.
"""

from __future__ import annotations

import json
import re
from functools import cache

from dlt_worker.source_config_check import SCHEMA_PATH

# The names fields 4 (month, from 1) and 5 (day of week, from 0) take,
# as workspace-api's cronFields lists them.
_NAMES: dict[int, tuple[int, tuple[str, ...]]] = {
    3: (
        1,
        (
            "jan",
            "feb",
            "mar",
            "apr",
            "may",
            "jun",
            "jul",
            "aug",
            "sep",
            "oct",
            "nov",
            "dec",
        ),
    ),
    4: (0, ("sun", "mon", "tue", "wed", "thu", "fri", "sat")),
}

_NUMBER = re.compile(r"\d+")


@cache
def _pattern() -> re.Pattern[str]:
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    return re.compile(schema["properties"]["schedule"]["pattern"])


def problem(schedule: str) -> str | None:
    """Why workspace-api refuses ``schedule``, or None when it takes it.

    ``schedule`` is as the file has it once the spaces and tabs around it
    are dropped; empty is no schedule and is not checked here.
    """
    if schedule.startswith("@"):
        return (
            f"{schedule} shortcuts are not supported; use a five-field cron expression"
        )
    # fullmatch: Python's $ also matches before a final newline, ECMA's and
    # RE2's do not.
    if not _pattern().fullmatch(schedule):
        return (
            "not a five-field cron expression workspace-api takes: each field a"
            " bare * or a list of */N, values and ranges with an optional /N"
            " (no * inside a list, no step after a single value, no sign)"
        )
    for i, part in enumerate(schedule.split()):
        for item in part.split(","):
            base = item.split("/", 1)[0]
            lo, sep, hi = base.partition("-")
            if sep and _value(i, lo) > _value(i, hi):
                return f"field {i + 1} {part!r}: range start is after its end"
    return None


def for_croniter(schedule: str) -> str:
    """``schedule`` (one :func:`problem` takes) as croniter reads it: every
    number without its leading zeros; a range
    whose ends are the same value (``3-3``, ``nov-11``, with or without a
    step) as that value, which croniter (7 and 8) reads as ``*``; and a field
    that is ``*/1`` as ``*``.

    The last is for the day fields. Since croniter 8 a day field that covers
    every value is a restriction, so it is ORed with the other day field:
    ``0 0 */3 * */1`` would fire every day. ``*/1`` is ``*`` to cron, to the
    Console's preview and to croniter 7: every third day."""
    fields = []
    for i, part in enumerate(schedule.split()):
        items = []
        for item in part.split(","):
            base = item.split("/", 1)[0]
            lo, sep, hi = base.partition("-")
            if sep and _value(i, lo) == _value(i, hi):
                item = str(_value(i, lo))
            items.append(_NUMBER.sub(lambda m: str(int(m.group())), item))
        field = ",".join(items)
        fields.append("*" if field == "*/1" else field)
    return " ".join(fields)


def _value(field: int, token: str) -> int:
    token = token.lower()
    if field in _NAMES:
        first, names = _NAMES[field]
        if token in names:
            return first + names.index(token)
    return int(token)
