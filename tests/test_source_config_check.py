"""source_config_check: the worker refuses the keys workspace-api's schema does."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from dlt_worker import source_config_check
from dlt_worker.pipeline_files import _load_one
from dlt_worker.source_config_check import SourceConfigError, check, problems

_CASES = json.loads(
    (Path(__file__).parent / "fixtures/credential_binding/cases.json").read_text(
        encoding="utf-8"
    )
)


def test_every_source_type_but_rest_api_is_checked() -> None:
    assert source_config_check.checked_types() == {
        "sql_database",
        "filesystem",
        "google_sheets",
        "duckdb",
        "file_upload",
    }


@pytest.mark.parametrize(
    ("source_type", "source_config", "field"),
    [
        # What dlt-worker once read and runs ignored, now refused by the schema.
        ("sql_database", {"schema": "public", "tables": ["a"]}, "source_config.schema"),
        (
            "sql_database",
            {"tables_config": [{"name": "a", "primary_key": "id"}]},
            "source_config.tables_config[0].primary_key",
        ),
        (
            "sql_database",
            {
                "tables_config": [
                    {"name": "a", "incremental": {"cursor_path": "u", "end": 1}}
                ]
            },
            "source_config.tables_config[0].incremental.end",
        ),
        (
            "filesystem",
            {"bucket_url": "s3://b/p/", "tables": [{"name": "t", "glob": "*.csv"}]},
            "source_config.tables[0].glob",
        ),
        (
            "google_sheets",
            {"spreadsheet_url_or_id": "x", "range": "A1"},
            "source_config.range",
        ),
        (
            "duckdb",
            {"extension": "mysql", "tables": [{"name": "t", "cursor": "id"}]},
            "source_config.tables[0].cursor",
        ),
        # Both extension keys (a oneOf failure) and an unknown key: the key
        # is still named.
        (
            "duckdb",
            {"extension": "mysql", "extensions": ["pdf"], "tables": [], "x": 1},
            "source_config.x",
        ),
    ],
)
def test_an_unknown_key_is_refused_by_name(
    source_type: str, source_config: dict[str, Any], field: str
) -> None:
    found = problems(source_type, source_config)
    assert [p.field for p in found] == [field]
    assert f"is not a {source_type} setting" in found[0].message
    with pytest.raises(SourceConfigError, match=f"{source_type} source_config"):
        check(source_type, source_config)


@pytest.mark.parametrize(
    ("source_type", "source_config"),
    [
        ("sql_database", None),
        ("sql_database", {}),
        (
            "sql_database",
            {
                "tables": ["a"],
                "tables_config": [
                    {
                        "name": "a",
                        "incremental": {"cursor_path": "u", "initial_value": 1},
                    }
                ],
                "backend": "pyarrow",
                "chunk_size": 1000,
            },
        ),
        ("google_sheets", {"spreadsheet_url_or_id": "x", "range_names": None}),
        # Values are the builders' to check: an extension linked into the
        # worker's DuckDB passes here though the workspace's schema names it
        # not.
        (
            "duckdb",
            {"extension": "json", "tables": [{"name": "t", "query": "SELECT 1"}]},
        ),
        ("filesystem", {"bucket_url": 12}),
        # Not this module's: rest_api's own schema, and an unknown type.
        ("rest_api", {"anything": True}),
        ("salesforce", {"anything": True}),
    ],
)
def test_what_the_worker_reads_passes(
    source_type: str, source_config: dict[str, Any] | None
) -> None:
    assert problems(source_type, source_config) == []
    check(source_type, source_config)


@pytest.mark.parametrize("case", _CASES, ids=[c["name"] for c in _CASES])
def test_every_file_workspace_api_renders_passes(
    case: dict[str, Any], tmp_path: Path
) -> None:
    path = tmp_path / "fixture.yaml"
    path.write_text(case["file"], encoding="utf-8")
    cfg = _load_one(str(path))
    assert cfg is not None
    assert problems(cfg.source_type, cfg.source_config) == []


def test_the_message_never_quotes_a_value() -> None:
    with pytest.raises(SourceConfigError) as exc:
        check("sql_database", {"password": "hunter2-secret"})
    assert "hunter2" not in str(exc.value)
    assert "source_config.password" in str(exc.value)
