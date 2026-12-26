"""A source_config other than rest_api's: no key workspace-api's schema refuses.

workspace-api publishes the schema of a pipeline file, and since 0.65.0 it
refuses a ``source_config`` key the source type does not take: each source
type takes exactly the keys this worker reads for it. The worker runs
whatever is in git, so it checks again before every run and every probe; a
misspelt or retired key (sql_database ``schema``, ``primary_key``) is an
error that names it, never a setting that silently does nothing.

Only the keys are checked here. The values are the builders' to check, as
before (``duckdb_source``, ``pipeline_runner``): the worker deliberately
takes some the workspace's schema does not (a DuckDB extension linked into
its wheel, such as ``json``), and two copies of each value rule would drift.

The schema is workspace-api's ``schemas/pipeline.schema.json``, vendored at
the release in ``.workspace-api-version`` by ``scripts/vendor-workspace-api.sh``
(CI fails on drift); ``$defs/source_config.<type>`` is each source type's
shape. rest_api is not checked here: its schema is this worker's own
(``rest_api_config``). A source type the schema does not name is left to the
source builder, which refuses it. Nothing here imports dlt.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from functools import cache
from pathlib import Path
from typing import Any

from dlt_worker.rest_api_config import Problem

SCHEMA_PATH = Path(__file__).parent / "schemas" / "workspace_pipeline.schema.json"

# Checked elsewhere: rest_api_config validates against the worker's own schema.
_NOT_HERE = frozenset({"rest_api"})


class SourceConfigError(ValueError):
    """The source_config is refused; nothing was started."""

    def __init__(self, source_type: str, problems: list[Problem]) -> None:
        self.problems = problems
        super().__init__(
            f"{source_type} source_config is not valid: "
            + "; ".join(str(p) for p in problems)
        )


@cache
def _validators() -> dict[str, Any]:
    from jsonschema import Draft202012Validator

    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    out: dict[str, Any] = {}
    for key in schema["$defs"]:
        source_type = key.removeprefix("source_config.")
        if source_type == key or source_type in _NOT_HERE:
            continue
        # Through the whole document, so a $ref inside a type resolves.
        sub = {"$defs": schema["$defs"], "$ref": f"#/$defs/{key}"}
        Draft202012Validator.check_schema(sub)
        out[source_type] = Draft202012Validator(sub)
    return out


def checked_types() -> frozenset[str]:
    """The source types this module checks."""
    return frozenset(_validators())


def check(source_type: str, source_config: Any) -> None:
    """Raise :class:`SourceConfigError` naming every problem found."""
    found = problems(source_type, source_config)
    if found:
        raise SourceConfigError(source_type, found)


def problems(source_type: str, source_config: Any) -> list[Problem]:
    """Every key the schema does not take in ``source_config``, at any depth;
    empty when there is none. An absent or null source_config is the empty
    mapping, as the worker reads it; a value of the wrong type is left to
    the builder."""
    validator = _validators().get(source_type)
    if validator is None or not isinstance(source_config, dict):
        return []
    found: set[tuple[str, str]] = set()
    for error in validator.iter_errors(source_config):
        found |= set(_unknown_keys(source_type, error))
    return [Problem(field, msg) for field, msg in sorted(found)]


def _unknown_keys(source_type: str, error: Any) -> Iterator[tuple[str, str]]:
    """The unknown keys behind ``error``, also inside a oneOf's branches."""
    if error.validator == "additionalProperties" and isinstance(error.instance, dict):
        path = _path(error.absolute_path)
        known = set(error.schema.get("properties", {}))
        for key in sorted(set(error.instance) - known):
            yield (
                f"{path}.{key}",
                (
                    f"is not a {source_type} setting, and the worker never reads"
                    " it: remove it"
                ),
            )
    for sub in error.context or ():
        yield from _unknown_keys(source_type, sub)


def _path(parts: Any) -> str:
    out = "source_config"
    for part in parts:
        out += f"[{part}]" if isinstance(part, int) else f".{part}"
    return out
