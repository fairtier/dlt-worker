"""Tests for dbt_project: how the worker's clone of a repo is made v2-ready."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from dlt_worker import config
from dlt_worker.dbt_project import prepare_project


@pytest.fixture(autouse=True)
def _box(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "LAKEKEEPER_URL", "http://lakekeeper:8181")
    monkeypatch.setattr(config, "LAKEKEEPER_WAREHOUSE", "default")
    monkeypatch.setattr(config, "DBT_DUCKDB_THREADS", "2")
    monkeypatch.setattr(config, "DBT_S3_UPLOADER_MAX_FILESIZE", "1GB")
    monkeypatch.setattr(config, "DBT_STAGE_CREATE_TABLES", False)
    monkeypatch.setattr(config, "DBT_ICEBERG_ROW_GROUP_SIZE", "122880")


def _project(tmp_path: Path, body: dict) -> Path:
    tmp_path.mkdir(parents=True, exist_ok=True)
    (tmp_path / "dbt_project.yml").write_text(yaml.safe_dump(body, sort_keys=False))
    return tmp_path


def _load(path: Path) -> dict:
    return yaml.safe_load(path.read_text())


STARTER = {
    "name": "fairtier",
    "profile": "fairtier",
    "models": {"fairtier": {"+materialized": "table", "+database": "lake"}},
}


def test_old_repo_gets_v2_flags_and_catalog_name(tmp_path: Path) -> None:
    """A repo written for dbt 1.x runs unchanged on the v2 worker."""
    p = _project(tmp_path, STARTER)
    prepare_project(str(p))
    cfg = _load(p / "dbt_project.yml")
    assert cfg["flags"]["use_catalogs_v2"] is True
    assert cfg["models"]["fairtier"]["+catalog_name"] == "lake"
    assert cfg["models"]["fairtier"]["+materialized"] == "table"


def test_repo_settings_win_over_injection(tmp_path: Path) -> None:
    p = _project(
        tmp_path,
        {
            **STARTER,
            "flags": {"use_catalogs_v2": False, "send_anonymous_usage_stats": False},
            "models": {"fairtier": {"+catalog_name": "other"}},
        },
    )
    prepare_project(str(p))
    cfg = _load(p / "dbt_project.yml")
    assert cfg["flags"] == {
        "use_catalogs_v2": False,
        "send_anonymous_usage_stats": False,
    }
    assert cfg["models"]["fairtier"]["+catalog_name"] == "other"


def test_lake_catalog_is_written(tmp_path: Path) -> None:
    p = _project(tmp_path, STARTER)
    prepare_project(str(p))
    (lake,) = _load(p / "catalogs.yml")["catalogs"]
    assert lake == {
        "name": "lake",
        "type": "iceberg_rest",
        "table_format": "iceberg",
        "config": {
            "duckdb": {
                "endpoint": "http://lakekeeper:8181/catalog",
                "warehouse": "default",
                "secret": "lakekeeper",
                "authorization_type": "OAUTH2",
                "access_delegation_mode": "VENDED_CREDENTIALS",
            }
        },
    }


def test_stage_create_tables_when_configured(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(config, "DBT_STAGE_CREATE_TABLES", True)
    p = _project(tmp_path, STARTER)
    prepare_project(str(p))
    (lake,) = _load(p / "catalogs.yml")["catalogs"]
    assert lake["config"]["duckdb"]["stage_create_tables"] is True


def test_repo_catalogs_are_kept_but_the_worker_owns_lake(tmp_path: Path) -> None:
    """A BYO repo carries its own `lake` pointing at the box from a laptop;
    on the box the worker's entry replaces it. Other catalogs stay."""
    p = _project(tmp_path, STARTER)
    (p / "catalogs.yml").write_text(
        yaml.safe_dump(
            {
                "catalogs": [
                    {
                        "name": "lake",
                        "type": "iceberg_rest",
                        "config": {"duckdb": {"endpoint": "https://elsewhere"}},
                    },
                    {"name": "scratch", "type": "iceberg_rest"},
                ]
            }
        )
    )
    prepare_project(str(p))
    catalogs = _load(p / "catalogs.yml")["catalogs"]
    assert [c["name"] for c in catalogs] == ["scratch", "lake"]
    assert (
        catalogs[1]["config"]["duckdb"]["endpoint"] == "http://lakekeeper:8181/catalog"
    )


def test_run_start_hooks_come_first_and_keep_the_repos(tmp_path: Path) -> None:
    p = _project(
        tmp_path, {**STARTER, "on-run-start": "create schema if not exists lake.x"}
    )
    prepare_project(str(p))
    hooks = _load(p / "dbt_project.yml")["on-run-start"]
    assert hooks[0] == "SET GLOBAL allow_community_extensions = false"
    assert "current_setting('allow_community_extensions') <> false" in hooks[1]
    assert hooks[2] == "SET GLOBAL parquet_can_have_nan = true"
    assert "current_setting('parquet_can_have_nan') <> true" in hooks[3]
    assert hooks[4] == "SET GLOBAL s3_uploader_max_filesize = '1GB'"
    assert "current_setting('s3_uploader_max_filesize') <> '1GB'" in hooks[5]
    assert "error(" in hooks[5]
    assert "current_setting('threads') <> 2" in hooks[6]
    assert hooks[-1] == "create schema if not exists lake.x"


def test_empty_settings_add_no_hooks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(config, "DBT_S3_UPLOADER_MAX_FILESIZE", "")
    monkeypatch.setattr(config, "DBT_DUCKDB_THREADS", "")
    p = _project(tmp_path, STARTER)
    prepare_project(str(p))
    hooks = _load(p / "dbt_project.yml")["on-run-start"]
    assert hooks[0] == "SET GLOBAL allow_community_extensions = false"
    assert hooks[2] == "SET GLOBAL parquet_can_have_nan = true"
    assert len(hooks) == 4


def test_a_project_cant_turn_community_extensions_on_again() -> None:
    import duckdb

    from dlt_worker.dbt_project import _NO_COMMUNITY_EXTENSIONS

    con = duckdb.connect()
    con.execute(_NO_COMMUNITY_EXTENSIONS)
    with pytest.raises(duckdb.Error, match="allow_community_extensions"):
        con.cursor().execute("SET allow_community_extensions = true")


def test_quote_in_a_size_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(config, "DBT_S3_UPLOADER_MAX_FILESIZE", "1GB'; drop")
    p = _project(tmp_path, STARTER)
    with pytest.raises(ValueError, match="DBT_S3_UPLOADER_MAX_FILESIZE"):
        prepare_project(str(p))


def test_non_integer_threads_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(config, "DBT_DUCKDB_THREADS", "two")
    p = _project(tmp_path, STARTER)
    with pytest.raises(ValueError, match="DBT_DUCKDB_THREADS"):
        prepare_project(str(p))


def test_missing_project_file_is_a_clear_error(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match="dbt_project.yml"):
        prepare_project(str(tmp_path))


def test_stale_run_results_are_removed(tmp_path: Path) -> None:
    """A repo that commits target/ must not have its old results reported
    as this run's."""
    p = _project(tmp_path, STARTER)
    (p / "target").mkdir()
    (p / "target" / "run_results.json").write_text("{}")
    prepare_project(str(p))
    assert not (p / "target" / "run_results.json").exists()


_MACRO = Path("macros") / "_dlt_worker_create_table_as.sql"


def test_iceberg_tables_get_small_row_groups(tmp_path: Path) -> None:
    """DuckDB 2.0 would buffer 128 MB per thread; the macro sets 122880 rows."""
    p = _project(tmp_path, STARTER)
    prepare_project(str(p))
    macro = (p / _MACRO).read_text()
    assert "macro duckdb__create_table_as(" in macro
    assert "with ('write.parquet.row-group-size' = '122880')" in macro
    assert "__ICEBERG_OPTIONS__" not in macro
    # Both Iceberg write paths, never a temporary or a plain DuckDB table.
    assert macro.count("_dlt_worker_iceberg_options()") == 5
    assert "write_strategy == 'direct_create_as_select'" in macro


def test_macro_goes_to_the_projects_macro_path(tmp_path: Path) -> None:
    p = _project(tmp_path, {**STARTER, "macro-paths": ["dbt/macros", "more"]})
    prepare_project(str(p))
    assert (p / "dbt" / "macros" / "_dlt_worker_create_table_as.sql").exists()


def test_projects_own_create_table_as_wins(tmp_path: Path) -> None:
    p = _project(tmp_path, STARTER)
    (p / "macros" / "sub").mkdir(parents=True)
    (p / "macros" / "sub" / "x.sql").write_text(
        "{% macro  duckdb__create_table_as(temporary, relation, sql) %}{% endmacro %}"
    )
    prepare_project(str(p))
    assert not (p / _MACRO).exists()


def test_empty_row_group_size_leaves_dbts_macro(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(config, "DBT_ICEBERG_ROW_GROUP_SIZE", "")
    p = _project(tmp_path, STARTER)
    prepare_project(str(p))
    assert not (p / _MACRO).exists()


@pytest.mark.parametrize("bad", ["0", "1e5", "122880'); drop"])
def test_row_group_size_must_be_a_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bad: str
) -> None:
    monkeypatch.setattr(config, "DBT_ICEBERG_ROW_GROUP_SIZE", bad)
    p = _project(tmp_path, STARTER)
    with pytest.raises(ValueError, match="DBT_ICEBERG_ROW_GROUP_SIZE"):
        prepare_project(str(p))


@pytest.mark.parametrize("outside", ["../outside", "abs", None])
def test_no_macro_outside_the_clone(tmp_path: Path, outside: str | None) -> None:
    paths = [] if outside is None else [outside]
    if outside == "abs":
        paths = [str(tmp_path / "elsewhere")]
    p = _project(tmp_path / "repo", {**STARTER, "macro-paths": paths})
    prepare_project(str(p))
    assert not list(tmp_path.rglob("_dlt_worker_create_table_as.sql"))


def test_macro_skips_paths_outside_for_the_next_inside(tmp_path: Path) -> None:
    (tmp_path / "repo2").mkdir()
    p = _project(tmp_path / "repo", {**STARTER, "macro-paths": ["../repo2", "m"]})
    prepare_project(str(p))
    assert not list((tmp_path / "repo2").iterdir())
    assert (p / "m" / "_dlt_worker_create_table_as.sql").exists()


def test_macro_dir_linked_outside_is_skipped(tmp_path: Path) -> None:
    (tmp_path / "elsewhere").mkdir()
    p = _project(tmp_path / "repo", STARTER)
    (p / "macros").symlink_to(tmp_path / "elsewhere")
    prepare_project(str(p))
    assert not list((tmp_path / "elsewhere").iterdir())


def test_macro_replaces_a_link_instead_of_writing_through_it(tmp_path: Path) -> None:
    outside = tmp_path / "victim.sql"
    outside.write_text("keep")
    p = _project(tmp_path / "repo", STARTER)
    (p / "macros").mkdir()
    (p / "macros" / "_dlt_worker_create_table_as.sql").symlink_to(outside)
    prepare_project(str(p))
    assert outside.read_text() == "keep"
    assert not (p / "macros" / "_dlt_worker_create_table_as.sql").is_symlink()


@pytest.mark.parametrize("name", ["dbt_project.yml", "catalogs.yml"])
def test_file_linked_outside_the_clone_is_refused(tmp_path: Path, name: str) -> None:
    """A repo can commit either file as a link; through it the worker would
    read and then overwrite a file of its own."""
    outside = tmp_path / "outside.yml"
    outside.write_text(yaml.safe_dump(STARTER, sort_keys=False))
    p = tmp_path / "repo"
    p.mkdir()
    if name == "catalogs.yml":
        _project(p, STARTER)
    (p / name).symlink_to(outside)

    with pytest.raises(RuntimeError, match="link to outside the repository"):
        prepare_project(str(p))
    assert _load(outside) == STARTER


@pytest.mark.parametrize("name", ["dbt_project.yml", "catalogs.yml"])
def test_file_linked_inside_is_read_and_replaced(tmp_path: Path, name: str) -> None:
    p = tmp_path / "repo"
    p.mkdir()
    real = p / "real.yml"
    if name == "dbt_project.yml":
        real.write_text(yaml.safe_dump(STARTER, sort_keys=False))
    else:
        _project(p, STARTER)
        real.write_text(yaml.safe_dump({"catalogs": [{"name": "other"}]}))
    (p / name).symlink_to(real)

    prepare_project(str(p))

    assert not (p / name).is_symlink()
    if name == "dbt_project.yml":
        assert _load(real) == STARTER
        assert _load(p / name)["name"] == "fairtier"
    else:
        names = [c["name"] for c in _load(p / name)["catalogs"]]
        assert "other" in names
        assert len(names) == 2
