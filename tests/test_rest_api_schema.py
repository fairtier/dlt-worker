"""The generated rest_api schema and the corpus both repos run against it.

``tests/fixtures/rest_api/{valid,invalid}/*.json`` is shared: workspace-api
vendors it with the schema and runs it through its Go validator. Each file:
``{"description", "write_disposition", "merge_strategy", "source_config"}``,
plus ``expect_field`` in an invalid case — the field the error must name.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator

from dlt_worker import rest_api_config, rest_api_schema

CORPUS = Path(__file__).parent / "fixtures" / "rest_api"
VALID = sorted((CORPUS / "valid").glob("*.json"))
INVALID = sorted((CORPUS / "invalid").glob("*.json"))


def _case(path: Path) -> dict[str, Any]:
    case = json.loads(path.read_text(encoding="utf-8"))
    assert set(case) <= {
        "description",
        "write_disposition",
        "merge_strategy",
        "source_config",
        "expect_field",
    }, path.name
    assert case["description"], path.name
    return case


def test_the_committed_schema_is_what_the_installed_dlt_generates() -> None:
    """Fails after a dlt bump that changes the config surface, or an edit
    by hand. Fix: ``uv run python -m dlt_worker.rest_api_schema``, commit,
    and move workspace-api's pin to the new commit."""
    committed = rest_api_schema.SCHEMA_PATH.read_text(encoding="utf-8")
    assert committed == rest_api_schema.render(rest_api_schema.generate()), (
        "the committed rest_api schema is stale: run "
        "`uv run python -m dlt_worker.rest_api_schema` and commit the result"
    )


def test_the_schema_is_a_valid_draft_2020_12_schema() -> None:
    schema = rest_api_schema.load()
    assert schema["$schema"] == "https://json-schema.org/draft/2020-12/schema"
    Draft202012Validator.check_schema(schema)


def test_patterns_are_re2_compatible() -> None:
    """Go's regexp is RE2: no lookaround, no backreferences, no inline flags."""
    text = rest_api_schema.SCHEMA_PATH.read_text(encoding="utf-8")
    for forbidden in ("(?i", "(?=", "(?!", "(?<", "\\\\1"):
        assert forbidden not in text


def test_the_schema_ships_inside_the_package() -> None:
    """The image installs the project as a wheel (uv sync --no-editable):
    the schema has to live inside the package directory to be in it."""
    package = Path(rest_api_schema.__file__).parent
    assert rest_api_schema.SCHEMA_PATH.is_relative_to(package)


def test_the_corpus_is_there() -> None:
    names = {p.name for p in VALID}
    for demo in (
        "demo-basic-auth.json",
        "demo-incremental-posts.json",
        "demo-jsonplaceholder-posts.json",
        "demo-test.json",
    ):
        assert demo in names
    assert len(INVALID) >= 20


@pytest.mark.parametrize("path", VALID, ids=lambda p: p.stem)
def test_valid_corpus_is_accepted(path: Path) -> None:
    case = _case(path)
    assert "expect_field" not in case
    problems = rest_api_config.config_problems(
        case["source_config"], case["write_disposition"], case["merge_strategy"]
    )
    assert problems == []


@pytest.mark.parametrize("path", VALID, ids=lambda p: p.stem)
def test_valid_corpus_is_accepted_by_dlt(path: Path) -> None:
    """What the schema lets through, dlt builds: the schema is no wider
    than dlt's own validation."""
    from dlt.sources.rest_api import rest_api_source

    case = _case(path)
    config = case["source_config"]
    secrets = {name: "x" * 12 for name in rest_api_config.secret_names(config)}
    prepared = rest_api_config.prepare(
        config,
        {
            "secrets": secrets,
            "origins": sorted(rest_api_config.secret_origins(config)),
        },
        case["write_disposition"],
        case["merge_strategy"],
    )
    source = rest_api_source(prepared)  # ty: ignore[invalid-argument-type]
    assert source.resources


@pytest.mark.parametrize("path", INVALID, ids=lambda p: p.stem)
def test_invalid_corpus_names_the_field(path: Path) -> None:
    case = _case(path)
    problems = rest_api_config.config_problems(
        case["source_config"], case["write_disposition"], case["merge_strategy"]
    )
    assert problems, "accepted"
    assert case["expect_field"] in [p.field for p in problems], problems
