"""Tests for pipeline_runner: source building and incremental loading."""

from __future__ import annotations

import logging
import os
from typing import Any, ClassVar
from unittest.mock import MagicMock, patch

import dlt
import pytest

from dlt_worker import config
from dlt_worker.api_client import PipelineConfig
from dlt_worker.pipeline_runner import (
    _build_filesystem_source,
    _build_google_sheets_source,
    _build_rest_api_source,
    _build_sql_database_source,
    _count_rows,
    _normalize_headers,
    _normalize_pg_connection_string,
    _range_table_name,
    _reader_for,
    _rows_to_records,
    _scrub_credentials,
    _spreadsheet_id,
    dlt_pipeline_name,
    run_pipeline,
)
from dlt_worker.sql_chunks import ByteBudgetTableLoader


def _make_config(**overrides: Any) -> PipelineConfig:
    defaults: dict[str, Any] = {
        "id": "p1",
        "name": "test-pipeline",
        "source_type": "sql_database",
        "source_config": {"tables": ["orders"]},
        "source_credentials": {"connection_string": "postgresql://u:p@host/db"},
        "dataset_name": "raw",
        "schedule": None,
        "write_disposition": "append",
        "enabled": True,
    }
    defaults.update(overrides)
    return PipelineConfig(**defaults)


class TestNormalizePgConnectionString:
    """The image ships psycopg (v3) only; SQLAlchemy would resolve a plain
    postgresql:// to the absent psycopg2, and postgres:// is not a dialect
    at all — both must be mapped onto the installed driver."""

    def test_plain_postgresql_scheme(self) -> None:
        assert (
            _normalize_pg_connection_string("postgresql://u:p@host:5432/db")
            == "postgresql+psycopg://u:p@host:5432/db"
        )

    def test_heroku_style_postgres_scheme(self) -> None:
        assert (
            _normalize_pg_connection_string("postgres://u:p@host/db")
            == "postgresql+psycopg://u:p@host/db"
        )

    def test_explicit_psycopg_unchanged(self) -> None:
        assert (
            _normalize_pg_connection_string("postgresql+psycopg://u:p@host/db")
            == "postgresql+psycopg://u:p@host/db"
        )

    def test_scheme_case_insensitive(self) -> None:
        assert (
            _normalize_pg_connection_string("PostgreSQL://u:p@host/db")
            == "postgresql+psycopg://u:p@host/db"
        )

    def test_other_dialects_untouched(self) -> None:
        # A self-hoster with extra drivers installed keeps them working;
        # the FairTier API rejects unsupported dialects at save time.
        assert (
            _normalize_pg_connection_string("mysql+pymysql://u:p@host/db")
            == "mysql+pymysql://u:p@host/db"
        )

    def test_non_url_untouched(self) -> None:
        assert (
            _normalize_pg_connection_string("host=localhost dbname=prod")
            == "host=localhost dbname=prod"
        )


@patch("dlt.sources.sql_database.sql_database")
class TestBuildSqlDatabaseSource:
    """Tests for _build_sql_database_source."""

    def test_writer_buffers_only_for_sql_database(self, mock_sql_db: MagicMock) -> None:
        from dlt_worker.pipeline_runner import _sql_writer_buffers

        before = dict(os.environ)
        cfg = _make_config(source_config={"tables": ["orders"]})
        with _sql_writer_buffers(cfg):
            assert os.environ["SOURCES__DATA_WRITER__BUFFER_MAX_ITEMS"] == "1"
        assert dict(os.environ) == before
        other = _make_config(source_type="rest_api")
        with _sql_writer_buffers(other):
            assert "SOURCES__DATA_WRITER__BUFFER_MAX_ITEMS" not in os.environ

    def test_simple_tables_list(self, mock_sql_db: MagicMock) -> None:
        """Simple tables config works unchanged (full load)."""
        cfg = _make_config(source_config={"tables": ["orders", "customers"]})

        _build_sql_database_source(cfg)

        mock_sql_db.assert_called_once_with(
            credentials="postgresql+psycopg://u:p@host/db",
            table_names=["orders", "customers"],
            backend="sqlalchemy",
            table_loader_class=ByteBudgetTableLoader,
        )

    @pytest.mark.parametrize("backend", ["pyarrow", "sqlalchemy"])
    def test_backend_from_source_config(
        self, mock_sql_db: MagicMock, backend: str
    ) -> None:
        cfg = _make_config(source_config={"tables": ["orders"], "backend": backend})

        _build_sql_database_source(cfg)

        assert mock_sql_db.call_args.kwargs["backend"] == backend

    def test_backend_absent_is_sqlalchemy_even_with_config(
        self, mock_sql_db: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Permanently: dlt's own config must not move an existing pipeline."""
        monkeypatch.setenv("SOURCES__SQL_DATABASE__BACKEND", "pyarrow")
        cfg = _make_config(source_config={"tables_config": [{"name": "orders"}]})

        _build_sql_database_source(cfg)

        assert mock_sql_db.call_args.kwargs["backend"] == "sqlalchemy"

    def test_chunks_sized_by_bytes_up_to_dlts_default(
        self, mock_sql_db: MagicMock
    ) -> None:
        """No chunk_size: dlt's own (default or config) is the cap, not passed."""
        cfg = _make_config(source_config={"tables": ["orders"]})

        _build_sql_database_source(cfg)

        kwargs = mock_sql_db.call_args.kwargs
        assert "chunk_size" not in kwargs
        assert kwargs["table_loader_class"] is ByteBudgetTableLoader

    def test_explicit_chunk_size_is_the_cap(self, mock_sql_db: MagicMock) -> None:
        cfg = _make_config(source_config={"tables": ["orders"], "chunk_size": 200_000})

        _build_sql_database_source(cfg)

        kwargs = mock_sql_db.call_args.kwargs
        assert kwargs["chunk_size"] == 200_000
        loader = kwargs["table_loader_class"]
        assert issubclass(loader, ByteBudgetTableLoader)
        assert loader.explicit_chunk_size is True
        assert ByteBudgetTableLoader.explicit_chunk_size is False

    @pytest.mark.parametrize("bad", [0, -5, "1000", 1.5, True])
    def test_bad_chunk_size_is_refused(
        self, mock_sql_db: MagicMock, bad: object
    ) -> None:
        cfg = _make_config(source_config={"tables": ["orders"], "chunk_size": bad})

        with pytest.raises(ValueError, match="source_config.chunk_size"):
            _build_sql_database_source(cfg)
        mock_sql_db.assert_not_called()

    def test_unknown_backend_is_refused(self, mock_sql_db: MagicMock) -> None:
        cfg = _make_config(source_config={"tables": ["orders"], "backend": "pandas"})

        with pytest.raises(ValueError, match="source_config.backend"):
            _build_sql_database_source(cfg)
        mock_sql_db.assert_not_called()

    def test_tables_config_without_incremental(self, mock_sql_db: MagicMock) -> None:
        """tables_config with no incremental behaves like a simple table list."""
        cfg = _make_config(
            source_config={
                "tables_config": [
                    {"name": "orders"},
                    {"name": "customers"},
                ],
            },
        )

        _build_sql_database_source(cfg)

        mock_sql_db.assert_called_once_with(
            credentials="postgresql+psycopg://u:p@host/db",
            table_names=["orders", "customers"],
            backend="sqlalchemy",
            table_loader_class=ByteBudgetTableLoader,
        )
        # No apply_hints called when there's no incremental config
        source = mock_sql_db.return_value
        source.resources.__getitem__.return_value.apply_hints.assert_not_called()

    def test_tables_config_with_incremental(self, mock_sql_db: MagicMock) -> None:
        """tables_config with incremental applies hints to the right resources."""
        cfg = _make_config(
            source_config={
                "tables_config": [
                    {
                        "name": "orders",
                        "incremental": {
                            "cursor_path": "updated_at",
                            "initial_value": "2024-01-01T00:00:00Z",
                        },
                    },
                    {"name": "customers"},
                ],
            },
        )

        source = mock_sql_db.return_value
        orders_resource = MagicMock()
        customers_resource = MagicMock()
        source.resources.__getitem__.side_effect = lambda name: {
            "orders": orders_resource,
            "customers": customers_resource,
        }[name]

        _build_sql_database_source(cfg)

        mock_sql_db.assert_called_once_with(
            credentials="postgresql+psycopg://u:p@host/db",
            table_names=["orders", "customers"],
            backend="sqlalchemy",
            table_loader_class=ByteBudgetTableLoader,
        )

        # Only orders should get apply_hints (it has incremental config)
        orders_resource.apply_hints.assert_called_once()
        call_kwargs = orders_resource.apply_hints.call_args.kwargs
        inc = call_kwargs["incremental"]
        assert isinstance(inc, dlt.sources.incremental)
        assert inc.cursor_path == "updated_at"
        assert inc.initial_value == "2024-01-01T00:00:00Z"

        # customers has no incremental — no apply_hints
        customers_resource.apply_hints.assert_not_called()

    def test_tables_config_incremental_without_initial_value(
        self, mock_sql_db: MagicMock
    ) -> None:
        """Incremental without initial_value loads all rows on first run."""
        cfg = _make_config(
            source_config={
                "tables_config": [
                    {"name": "events", "incremental": {"cursor_path": "id"}},
                ],
            },
        )

        resource = MagicMock()
        source = mock_sql_db.return_value
        source.resources.__getitem__.return_value = resource

        _build_sql_database_source(cfg)

        resource.apply_hints.assert_called_once()
        inc = resource.apply_hints.call_args.kwargs["incremental"]
        assert inc.cursor_path == "id"
        assert inc.initial_value is None

    def test_tables_config_takes_precedence_over_tables(
        self, mock_sql_db: MagicMock, caplog: pytest.LogCaptureFixture
    ) -> None:
        """When both tables and tables_config are present, tables_config wins with a warning."""
        cfg = _make_config(
            source_config={
                "tables": ["ignored_table"],
                "tables_config": [{"name": "used_table"}],
            },
        )

        with caplog.at_level(logging.WARNING, logger="dlt_worker.pipeline_runner"):
            _build_sql_database_source(cfg)

        mock_sql_db.assert_called_once_with(
            credentials="postgresql+psycopg://u:p@host/db",
            table_names=["used_table"],
            backend="sqlalchemy",
            table_loader_class=ByteBudgetTableLoader,
        )
        assert "'tables' will be ignored" in caplog.text

    def test_no_tables_and_no_tables_config(self, mock_sql_db: MagicMock) -> None:
        """When neither tables nor tables_config is set, table_names is None."""
        cfg = _make_config(source_config={})

        _build_sql_database_source(cfg)

        mock_sql_db.assert_called_once_with(
            credentials="postgresql+psycopg://u:p@host/db",
            table_names=None,
            backend="sqlalchemy",
            table_loader_class=ByteBudgetTableLoader,
        )

    def test_missing_connection_string_raises(self, mock_sql_db: MagicMock) -> None:
        """Missing connection_string gives a descriptive ValueError."""
        cfg = _make_config(source_credentials={})

        with pytest.raises(ValueError, match="missing required 'connection_string'"):
            _build_sql_database_source(cfg)

    def test_tables_config_missing_name_raises(self, mock_sql_db: MagicMock) -> None:
        """tables_config entry without 'name' gives a descriptive ValueError."""
        cfg = _make_config(
            source_config={"tables_config": [{"incremental": {"cursor_path": "id"}}]},
        )

        with pytest.raises(ValueError, match="missing required 'name'"):
            _build_sql_database_source(cfg)

    def test_incremental_missing_cursor_path_raises(
        self, mock_sql_db: MagicMock
    ) -> None:
        """Incremental config without cursor_path gives a descriptive ValueError."""
        cfg = _make_config(
            source_config={
                "tables_config": [
                    {"name": "orders", "incremental": {"initial_value": "2024-01-01"}},
                ],
            },
        )

        with pytest.raises(ValueError, match="missing required 'cursor_path'"):
            _build_sql_database_source(cfg)

    def test_incremental_with_replace_warns(
        self, mock_sql_db: MagicMock, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Incremental + write_disposition=replace logs a warning."""
        cfg = _make_config(
            write_disposition="replace",
            source_config={
                "tables_config": [
                    {"name": "orders", "incremental": {"cursor_path": "updated_at"}},
                ],
            },
        )

        source = mock_sql_db.return_value
        source.resources.__getitem__.return_value = MagicMock()

        with caplog.at_level(logging.WARNING, logger="dlt_worker.pipeline_runner"):
            _build_sql_database_source(cfg)

        assert "write_disposition is 'replace'" in caplog.text
        assert "consider 'append' or 'merge'" in caplog.text

    def test_incremental_with_append_no_warning(
        self, mock_sql_db: MagicMock, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Incremental + write_disposition=append does not warn."""
        cfg = _make_config(
            write_disposition="append",
            source_config={
                "tables_config": [
                    {"name": "orders", "incremental": {"cursor_path": "updated_at"}},
                ],
            },
        )

        source = mock_sql_db.return_value
        source.resources.__getitem__.return_value = MagicMock()

        with caplog.at_level(logging.WARNING, logger="dlt_worker.pipeline_runner"):
            _build_sql_database_source(cfg)

        assert "write_disposition" not in caplog.text


@patch("dlt.sources.filesystem.filesystem")
class TestBuildFilesystemSource:
    """Tests for _build_filesystem_source."""

    def _fs_config(self, **overrides: Any) -> PipelineConfig:
        defaults: dict[str, Any] = {
            "id": "p1",
            "name": "test-fs-pipeline",
            "source_type": "filesystem",
            "source_config": {"bucket_url": "s3://my-bucket/data"},
            "source_credentials": {
                "access_key_id": "AKID",
                "secret_access_key": "SECRET",
                "endpoint_url": "https://s3.example.com",
                "region": "eu-central-1",
            },
            "dataset_name": "raw",
            "schedule": None,
            "write_disposition": "append",
            "enabled": True,
        }
        defaults.update(overrides)
        return PipelineConfig(**defaults)

    def test_basic_config(self, mock_fs: MagicMock) -> None:
        """Happy path with all fields provided."""
        cfg = self._fs_config()

        _build_filesystem_source(cfg)

        mock_fs.assert_called_once()
        call_kwargs = mock_fs.call_args.kwargs
        assert call_kwargs["bucket_url"] == "s3://my-bucket/data"
        assert call_kwargs["file_glob"] == "**/*"
        creds = call_kwargs["credentials"]
        assert creds.aws_access_key_id == "AKID"
        assert creds.aws_secret_access_key == "SECRET"
        assert creds.endpoint_url == "https://s3.example.com"
        assert creds.region_name == "eu-central-1"

    def test_default_file_glob(self, mock_fs: MagicMock) -> None:
        """Omitted file_glob defaults to **/*."""
        cfg = self._fs_config(source_config={"bucket_url": "s3://b"})

        _build_filesystem_source(cfg)

        assert mock_fs.call_args.kwargs["file_glob"] == "**/*"

    def test_custom_file_glob(self, mock_fs: MagicMock) -> None:
        """Explicit file_glob is passed through."""
        cfg = self._fs_config(
            source_config={"bucket_url": "s3://b", "file_glob": "*.csv"},
        )

        _build_filesystem_source(cfg)

        assert mock_fs.call_args.kwargs["file_glob"] == "*.csv"

    def test_optional_credentials_fields(self, mock_fs: MagicMock) -> None:
        """Omitted endpoint_url → None, omitted region → 'auto'."""
        cfg = self._fs_config(
            source_credentials={
                "access_key_id": "AKID",
                "secret_access_key": "SECRET",
            },
        )

        _build_filesystem_source(cfg)

        creds = mock_fs.call_args.kwargs["credentials"]
        assert creds.endpoint_url is None
        assert creds.region_name == "auto"

    def test_missing_bucket_url_raises(self, mock_fs: MagicMock) -> None:
        """Missing bucket_url gives a descriptive ValueError."""
        cfg = self._fs_config(source_config={})

        with pytest.raises(ValueError, match="missing required 'bucket_url'"):
            _build_filesystem_source(cfg)

    @pytest.mark.parametrize(
        "bucket_url",
        [
            "file:///var/run/secrets/kubernetes.io/serviceaccount",
            "/dlt-state",
            "relative/dir",
            "FILE:///etc",
            "memory://x",
            "s3://",
        ],
    )
    def test_local_bucket_url_refused(
        self, mock_fs: MagicMock, bucket_url: str
    ) -> None:
        """A file:// URL or a bare path would read the worker's own disk."""
        cfg = self._fs_config(source_config={"bucket_url": bucket_url})

        with pytest.raises(ValueError, match="bucket_url must be a URL"):
            _build_filesystem_source(cfg)
        mock_fs.assert_not_called()

    @pytest.mark.parametrize(
        "bucket_url",
        ["s3://b/x", "S3A://b", "r2://b", "gs://b", "gcs://b", "az://c", "abfs://c"],
    )
    def test_remote_bucket_url_accepted(
        self, mock_fs: MagicMock, bucket_url: str
    ) -> None:
        cfg = self._fs_config(source_config={"bucket_url": bucket_url})

        _build_filesystem_source(cfg)
        assert mock_fs.call_args.kwargs["bucket_url"] == bucket_url

    def test_missing_access_key_id_raises(self, mock_fs: MagicMock) -> None:
        """Missing access_key_id gives a descriptive ValueError."""
        cfg = self._fs_config(
            source_credentials={"secret_access_key": "SECRET"},
        )

        with pytest.raises(ValueError, match="missing required 'access_key_id'"):
            _build_filesystem_source(cfg)

    def test_missing_secret_access_key_raises(self, mock_fs: MagicMock) -> None:
        """Missing secret_access_key gives a descriptive ValueError."""
        cfg = self._fs_config(
            source_credentials={"access_key_id": "AKID"},
        )

        with pytest.raises(ValueError, match="missing required 'secret_access_key'"):
            _build_filesystem_source(cfg)


class TestGoogleSheetsHelpers:
    """Tests for the pure google_sheets helpers."""

    def test_spreadsheet_id_from_url(self) -> None:
        url = "https://docs.google.com/spreadsheets/d/1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms/edit#gid=0"
        assert _spreadsheet_id(url) == "1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms"

    def test_spreadsheet_id_passthrough(self) -> None:
        assert _spreadsheet_id("1BxiMVs0XRA5nFMdKvBdBZ") == "1BxiMVs0XRA5nFMdKvBdBZ"

    def test_range_table_name_with_a1_range(self) -> None:
        assert _range_table_name("Orders 2024!A1:D") == "orders_2024"

    def test_range_table_name_quoted_sheet(self) -> None:
        assert _range_table_name("'My Sheet'!A:C") == "my_sheet"

    def test_range_table_name_named_range(self) -> None:
        assert _range_table_name("monthly_totals") == "monthly_totals"

    def test_range_table_name_all_symbols_falls_back(self) -> None:
        assert _range_table_name("!!!") == "sheet"

    def test_normalize_headers(self) -> None:
        assert _normalize_headers(["Name", "", "Name", None, 42]) == [
            "Name",
            "col_2",
            "Name_2",
            "col_4",
            "42",
        ]

    def test_rows_to_records_pads_and_skips_empty(self) -> None:
        rows = [
            ["id", "name", "amount"],
            [1, "a", 10],
            ["", "", ""],  # fully empty -> skipped
            [2, "b"],  # short -> padded with None
            [3, "c", 30, "extra"],  # long -> extra cell dropped
        ]
        assert _rows_to_records("p", "Sheet1", rows) == [
            {"id": 1, "name": "a", "amount": 10},
            {"id": 2, "name": "b", "amount": None},
            {"id": 3, "name": "c", "amount": 30},
        ]

    def test_rows_to_records_keeps_falsy_cells(self) -> None:
        rows = [["id", "flag"], [0, False]]
        assert _rows_to_records("p", "Sheet1", rows) == [{"id": 0, "flag": False}]

    def test_rows_to_records_header_only_warns(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger="dlt_worker.pipeline_runner"):
            assert _rows_to_records("p", "Sheet1", [["id"]]) == []
        assert "no data rows" in caplog.text


@patch("google.auth.transport.requests.AuthorizedSession")
@patch("google.oauth2.service_account.Credentials.from_service_account_info")
class TestBuildGoogleSheetsSource:
    """Tests for _build_google_sheets_source (Sheets API mocked)."""

    KEY: ClassVar[dict[str, str]] = {
        "type": "service_account",
        "client_email": "pipe@proj.iam.gserviceaccount.com",
        "private_key": "-----BEGIN PRIVATE KEY-----\nMII\n-----END PRIVATE KEY-----\n",
    }

    def _sheets_config(self, **overrides: Any) -> PipelineConfig:
        defaults: dict[str, Any] = {
            "id": "p1",
            "name": "test-sheets-pipeline",
            "source_type": "google_sheets",
            "source_config": {
                "spreadsheet_url_or_id": "1BxiMVs0XRA5nFMdKvBdBZ",
                "range_names": ["Orders"],
            },
            "source_credentials": {"service_account_key": self.KEY},
            "dataset_name": "raw",
            "schedule": None,
            "write_disposition": "replace",
            "enabled": True,
        }
        defaults.update(overrides)
        return PipelineConfig(**defaults)

    @staticmethod
    def _response(payload: dict[str, Any], status_code: int = 200) -> MagicMock:
        resp = MagicMock()
        resp.json.return_value = payload
        resp.status_code = status_code
        resp.ok = 200 <= status_code < 300
        resp.raise_for_status = MagicMock()
        return resp

    def test_explicit_ranges(
        self, mock_creds: MagicMock, mock_session_cls: MagicMock
    ) -> None:
        """With range_names set, only batchGet is called; one resource per range."""
        session = mock_session_cls.return_value
        session.get.return_value = self._response(
            {
                "valueRanges": [
                    {"values": [["id", "name"], [1, "a"], [2, "b"]]},
                ],
            }
        )

        resources = _build_google_sheets_source(self._sheets_config())

        mock_creds.assert_called_once()
        assert mock_creds.call_args.args[0] == self.KEY
        session.get.assert_called_once()
        url = session.get.call_args.args[0]
        assert url.endswith("/1BxiMVs0XRA5nFMdKvBdBZ/values:batchGet")
        params = session.get.call_args.kwargs["params"]
        assert ("ranges", "Orders") in params

        assert len(resources) == 1
        assert resources[0].name == "orders"
        assert list(resources[0]) == [
            {"id": 1, "name": "a"},
            {"id": 2, "name": "b"},
        ]

    def test_default_ranges_from_sheet_tabs(
        self, mock_creds: MagicMock, mock_session_cls: MagicMock
    ) -> None:
        """Without range_names, sheet tabs are discovered via spreadsheet metadata."""
        session = mock_session_cls.return_value
        session.get.side_effect = [
            self._response(
                {
                    "sheets": [
                        {"properties": {"title": "Orders"}},
                        {"properties": {"title": "Customers"}},
                    ]
                }
            ),
            self._response(
                {
                    "valueRanges": [
                        {"values": [["id"], [1]]},
                        {"values": [["id"], [9]]},
                    ],
                }
            ),
        ]
        cfg = self._sheets_config(
            source_config={"spreadsheet_url_or_id": "1BxiMVs0XRA5nFMdKvBdBZ"},
        )

        resources = _build_google_sheets_source(cfg)

        assert [r.name for r in resources] == ["orders", "customers"]
        batch_params = session.get.call_args_list[1].kwargs["params"]
        assert ("ranges", "Orders") in batch_params
        assert ("ranges", "Customers") in batch_params

    def test_bad_range_surfaces_api_message(
        self, mock_creds: MagicMock, mock_session_cls: MagicMock
    ) -> None:
        """A 400 from batchGet surfaces Google's message + a tab-name hint."""
        session = mock_session_cls.return_value
        session.get.return_value = self._response(
            {
                "error": {
                    "code": 400,
                    "message": "Unable to parse range: Sheet1!A1:D",
                    "status": "INVALID_ARGUMENT",
                }
            },
            status_code=400,
        )
        cfg = self._sheets_config(
            source_config={
                "spreadsheet_url_or_id": "1BxiMVs0XRA5nFMdKvBdBZ",
                "range_names": ["Sheet1!A1:D"],
            },
        )

        with pytest.raises(ValueError, match="Unable to parse range: Sheet1!A1:D"):
            _build_google_sheets_source(cfg)
        with pytest.raises(ValueError, match="tab name"):
            _build_google_sheets_source(cfg)

    def test_string_encoded_key(
        self, mock_creds: MagicMock, mock_session_cls: MagicMock
    ) -> None:
        """A JSON-string service_account_key is decoded before use."""
        import json

        session = mock_session_cls.return_value
        session.get.return_value = self._response(
            {"valueRanges": [{"values": [["id"], [1]]}]}
        )
        cfg = self._sheets_config(
            source_credentials={"service_account_key": json.dumps(self.KEY)},
        )

        _build_google_sheets_source(cfg)

        assert mock_creds.call_args.args[0] == self.KEY

    def test_duplicate_table_names_get_suffix(
        self, mock_creds: MagicMock, mock_session_cls: MagicMock
    ) -> None:
        """Two ranges on the same tab yield distinct resource names."""
        session = mock_session_cls.return_value
        session.get.return_value = self._response(
            {
                "valueRanges": [
                    {"values": [["id"], [1]]},
                    {"values": [["id"], [2]]},
                ],
            }
        )
        cfg = self._sheets_config(
            source_config={
                "spreadsheet_url_or_id": "1BxiMVs0XRA5nFMdKvBdBZ",
                "range_names": ["Orders!A1:D", "Orders!F1:H"],
            },
        )

        resources = _build_google_sheets_source(cfg)

        assert [r.name for r in resources] == ["orders", "orders_2"]

    def test_missing_spreadsheet_raises(
        self, mock_creds: MagicMock, mock_session_cls: MagicMock
    ) -> None:
        cfg = self._sheets_config(source_config={"range_names": ["Orders"]})

        with pytest.raises(
            ValueError, match="missing required 'spreadsheet_url_or_id'"
        ):
            _build_google_sheets_source(cfg)

    def test_missing_credentials_raises(
        self, mock_creds: MagicMock, mock_session_cls: MagicMock
    ) -> None:
        cfg = self._sheets_config(source_credentials={})

        with pytest.raises(
            ValueError, match="missing required 'oauth' or 'service_account_key'"
        ):
            _build_google_sheets_source(cfg)

    @patch("google.oauth2.credentials.Credentials")
    def test_oauth_credentials(
        self,
        mock_oauth_creds: MagicMock,
        mock_creds: MagicMock,
        mock_session_cls: MagicMock,
    ) -> None:
        """OAuth creds build a refreshable user credential, not a service account."""
        session = mock_session_cls.return_value
        session.get.return_value = self._response(
            {"valueRanges": [{"values": [["id"], [1]]}]}
        )
        cfg = self._sheets_config(
            source_credentials={
                "oauth": {
                    "client_id": "cid",
                    "client_secret": "csecret",
                    "refresh_token": "rtok",
                }
            },
        )

        _build_google_sheets_source(cfg)

        mock_creds.assert_not_called()
        mock_oauth_creds.assert_called_once()
        kwargs = mock_oauth_creds.call_args.kwargs
        assert kwargs["refresh_token"] == "rtok"
        assert kwargs["client_id"] == "cid"
        assert kwargs["client_secret"] == "csecret"
        assert mock_oauth_creds.call_args.args[0] is None

    def test_oauth_missing_field_raises(
        self, mock_creds: MagicMock, mock_session_cls: MagicMock
    ) -> None:
        cfg = self._sheets_config(
            source_credentials={"oauth": {"client_id": "cid"}},
        )

        with pytest.raises(ValueError, match="oauth missing required"):
            _build_google_sheets_source(cfg)

    def test_empty_spreadsheet_raises(
        self, mock_creds: MagicMock, mock_session_cls: MagicMock
    ) -> None:
        """A spreadsheet with no tabs fails loudly instead of loading nothing."""
        session = mock_session_cls.return_value
        session.get.return_value = self._response({"sheets": []})
        cfg = self._sheets_config(
            source_config={"spreadsheet_url_or_id": "1BxiMVs0XRA5nFMdKvBdBZ"},
        )

        with pytest.raises(ValueError, match="no sheets to load"):
            _build_google_sheets_source(cfg)


@patch("dlt.sources.filesystem.read_jsonl")
@patch("dlt.sources.filesystem.read_parquet")
@patch("dlt.sources.filesystem.read_csv")
@patch("dlt.sources.filesystem.filesystem")
class TestBuildFilesystemTables:
    """Tables mode (FairTier file drop): one parsed resource per table entry."""

    def _tables_config(self, tables: list[dict[str, Any]]) -> PipelineConfig:
        return _make_config(
            source_type="filesystem",
            source_config={
                "bucket_url": "s3://ft-acme/uploads/p1/",
                "tables": tables,
            },
            source_credentials={
                "access_key_id": "AKID",
                "secret_access_key": "SECRET",
                "endpoint_url": "https://acct.r2.cloudflarestorage.com",
                "region": "auto",
            },
        )

    def test_one_resource_per_table_with_matching_reader(
        self,
        mock_fs: MagicMock,
        mock_read_csv: MagicMock,
        mock_read_parquet: MagicMock,
        mock_read_jsonl: MagicMock,
    ) -> None:
        cfg = self._tables_config(
            [
                {"name": "orders", "file_glob": "orders.csv"},
                {"name": "users", "file_glob": "users.parquet"},
                {"name": "events", "file_glob": "events.jsonl"},
            ]
        )

        resources = _build_filesystem_source(cfg)

        assert isinstance(resources, list)
        assert len(resources) == 3
        # One filesystem listing per table, scoped to that table's glob.
        globs = [c.kwargs["file_glob"] for c in mock_fs.call_args_list]
        assert globs == ["orders.csv", "users.parquet", "events.jsonl"]
        mock_read_csv.assert_called_once_with()
        # Parquet takes dlt's Arrow-native fast path (skips the slow normalize).
        mock_read_parquet.assert_called_once_with(
            use_pyarrow=True, chunksize=config.DATA_WRITER_CHUNK_ROWS
        )
        mock_read_jsonl.assert_called_once_with()
        # Each piped resource is named after its table.
        piped = mock_fs.return_value.__or__.return_value
        named = [c.args[0] for c in piped.with_name.call_args_list]
        assert named == ["orders", "users", "events"]

    def test_tsv_uses_tab_separator(
        self,
        mock_fs: MagicMock,
        mock_read_csv: MagicMock,
        mock_read_parquet: MagicMock,
        mock_read_jsonl: MagicMock,
    ) -> None:
        cfg = self._tables_config([{"name": "t", "file_glob": "data.tsv"}])

        _build_filesystem_source(cfg)

        mock_read_csv.assert_called_once_with(sep="\t")

    def test_unsupported_extension_raises(
        self,
        mock_fs: MagicMock,
        mock_read_csv: MagicMock,
        mock_read_parquet: MagicMock,
        mock_read_jsonl: MagicMock,
    ) -> None:
        cfg = self._tables_config([{"name": "t", "file_glob": "report.xlsx"}])

        with pytest.raises(ValueError, match="unsupported file type"):
            _build_filesystem_source(cfg)

    def test_incomplete_table_entry_raises(
        self,
        mock_fs: MagicMock,
        mock_read_csv: MagicMock,
        mock_read_parquet: MagicMock,
        mock_read_jsonl: MagicMock,
    ) -> None:
        cfg = self._tables_config([{"name": "t"}])

        with pytest.raises(
            ValueError, match=r"tables\[0\] missing required 'file_glob'"
        ):
            _build_filesystem_source(cfg)

    def test_empty_tables_falls_back_to_listing_mode(
        self,
        mock_fs: MagicMock,
        mock_read_csv: MagicMock,
        mock_read_parquet: MagicMock,
        mock_read_jsonl: MagicMock,
    ) -> None:
        """tables: [] behaves like the pre-tables contract (bare filesystem)."""
        cfg = self._tables_config([])

        _build_filesystem_source(cfg)

        mock_fs.assert_called_once()
        assert mock_fs.call_args.kwargs["file_glob"] == "**/*"
        mock_read_csv.assert_not_called()


_REST_CONFIG: dict[str, Any] = {
    "client": {
        "base_url": "https://api.example.com/v1/",
        "auth": {
            "type": "api_key",
            "name": "X-API-Key",
            "location": "header",
            "api_key": {"$secret": "api_key"},
        },
        "paginator": {
            "type": "cursor",
            "cursor_path": "data[-1].id",
            "cursor_param": "starting_after",
        },
    },
    "resources": [
        {
            "name": "orders",
            "primary_key": "id",
            "endpoint": {"path": "orders", "data_selector": "data"},
        },
        {
            "name": "order_items",
            "write_disposition": "append",
            "endpoint": {"path": "orders/{resources.orders.id}/items"},
        },
    ],
}
_REST_CREDENTIALS: dict[str, Any] = {
    "secrets": {"api_key": "k3y-value-123"},
    "origins": ["https://api.example.com"],
}


def _rest_cfg(**overrides: Any) -> PipelineConfig:
    import copy

    values: dict[str, Any] = {
        "source_type": "rest_api",
        "source_config": copy.deepcopy(_REST_CONFIG),
        "source_credentials": copy.deepcopy(_REST_CREDENTIALS),
        "write_disposition": "merge",
        "merge_strategy": "upsert",
    }
    values.update(overrides)
    return _make_config(**values)


@patch("dlt.sources.rest_api.rest_api_source")
class TestBuildRestApiSource:
    """source_config is handed to dlt whole: checked, secrets in, disposition
    injected."""

    def test_the_whole_config_reaches_dlt(self, mock_rest: MagicMock) -> None:
        _build_rest_api_source(_rest_cfg())
        given = mock_rest.call_args[0][0]
        assert given["client"]["paginator"] == _REST_CONFIG["client"]["paginator"]
        assert given["resources"][0]["endpoint"]["data_selector"] == "data"
        assert given["resources"][1]["endpoint"]["path"] == (
            "orders/{resources.orders.id}/items"
        )

    def test_secrets_are_resolved(self, mock_rest: MagicMock) -> None:
        _build_rest_api_source(_rest_cfg())
        auth = mock_rest.call_args[0][0]["client"]["auth"]
        assert auth["api_key"] == "k3y-value-123"

    def test_pipeline_disposition_is_a_resource_default(
        self, mock_rest: MagicMock
    ) -> None:
        _build_rest_api_source(_rest_cfg())
        given = mock_rest.call_args[0][0]
        assert given["resource_defaults"]["write_disposition"] == {
            "disposition": "merge",
            "strategy": "upsert",
        }
        assert given["resources"][1]["write_disposition"] == "append"

    def test_the_old_format_is_refused(self, mock_rest: MagicMock) -> None:
        cfg = _rest_cfg(
            source_config={
                "base_url": "https://api.example.com",
                "resources": [{"name": "users", "endpoint": "/users"}],
            },
            source_credentials={"api_key": "abc12345"},
        )
        with pytest.raises(ValueError, match="old source_config format"):
            _build_rest_api_source(cfg)
        mock_rest.assert_not_called()

    def test_old_credentials_are_refused(self, mock_rest: MagicMock) -> None:
        cfg = _rest_cfg(source_credentials={"api_key": "abc12345"})
        with pytest.raises(ValueError, match=r'credentials must be \{"secrets"'):
            _build_rest_api_source(cfg)
        mock_rest.assert_not_called()


class TestBuildRestApiSourceReal:
    """Against real dlt: what the checks let through, dlt builds."""

    def test_the_contract_example_builds(self) -> None:
        source = _build_rest_api_source(_rest_cfg())
        assert set(source.resources) == {"orders", "order_items"}
        assert source.resources["orders"].write_disposition == {
            "disposition": "merge",
            "strategy": "upsert",
        }
        assert source.resources["order_items"].write_disposition == "append"


class TestRunPipelineRestApiRefusal:
    """A refused config fails the run before anything is built."""

    @patch("dlt_worker.pipeline_runner.dlt.pipeline")
    def test_refused_before_the_pipeline_is_made(
        self, mock_pipeline: MagicMock
    ) -> None:
        cfg = _rest_cfg()
        cfg.source_config["resources"][0].pop("primary_key")
        report = run_pipeline(cfg)
        assert report.status == "failed"
        assert "resources[0].primary_key" in report.error_message
        mock_pipeline.assert_not_called()

    @patch("dlt_worker.pipeline_runner.dlt.pipeline")
    def test_a_moved_base_url_is_refused(self, mock_pipeline: MagicMock) -> None:
        cfg = _rest_cfg()
        cfg.source_config["client"]["base_url"] = "https://elsewhere.example.net/"
        report = run_pipeline(cfg)
        assert report.status == "failed"
        assert "https://elsewhere.example.net" in report.error_message
        assert "Re-enter the secrets" in report.error_message
        mock_pipeline.assert_not_called()

    @patch("dlt_worker.pipeline_runner._build_source")
    @patch("dlt_worker.pipeline_runner.dlt.pipeline")
    def test_errors_keep_the_base_url_and_lose_the_secret(
        self, mock_pipeline: MagicMock, mock_build_source: MagicMock
    ) -> None:
        """origins are not secrets: scrubbing them would hide the URL."""
        mock_build_source.side_effect = RuntimeError(
            "401 for https://api.example.com/v1/orders?key=k3y-value-123"
        )
        report = run_pipeline(_rest_cfg())
        assert report.status == "failed"
        assert "https://api.example.com/v1/orders" in report.error_message
        assert "k3y-value-123" not in report.error_message


def _table_metrics(items_count: Any) -> MagicMock:
    """Helper: create a mock table_metrics object with given items_count."""
    m = MagicMock()
    m.items_count = items_count
    return m


class TestCountRows:
    """Tests for _count_rows."""

    def test_none_normalize_info(self) -> None:
        """None normalize_info returns 0."""
        assert _count_rows(None) == 0

    def test_excludes_dlt_internal_tables(self) -> None:
        """Tables starting with _dlt_ are excluded from the count."""
        normalize_info = MagicMock()
        normalize_info.metrics = {
            "job1": [
                {
                    "table_metrics": {
                        "_dlt_loads": _table_metrics(3),
                        "_dlt_version": _table_metrics(1),
                        "orders": _table_metrics(100),
                    },
                },
            ],
        }
        assert _count_rows(normalize_info) == 100

    def test_counts_data_tables(self) -> None:
        """Normal data tables are counted correctly across jobs and metrics."""
        normalize_info = MagicMock()
        normalize_info.metrics = {
            "job1": [
                {"table_metrics": {"orders": _table_metrics(50)}},
                {"table_metrics": {"customers": _table_metrics(30)}},
            ],
            "job2": [
                {"table_metrics": {"products": _table_metrics(20)}},
            ],
        }
        assert _count_rows(normalize_info) == 100

    def test_handles_none_items_count(self) -> None:
        """None items_count is safely skipped (not an int/float)."""
        normalize_info = MagicMock()
        normalize_info.metrics = {
            "job1": [
                {
                    "table_metrics": {
                        "orders": _table_metrics(None),
                        "customers": _table_metrics(10),
                    },
                },
            ],
        }
        assert _count_rows(normalize_info) == 10

    def test_empty_table_metrics(self) -> None:
        """Empty table_metrics dict returns 0."""
        normalize_info = MagicMock()
        normalize_info.metrics = {
            "job1": [{"table_metrics": {}}],
        }
        assert _count_rows(normalize_info) == 0


class TestReaderFor:
    """_reader_for picks the right dlt filesystem reader per extension.

    These tests actually *call* the readers' import path (unlike the mocked
    filesystem-source tests), which is what catches missing runtime deps like
    pandas — the gap that let file-drop CSV ship broken in 0.0.6.
    """

    def test_csv_uses_read_csv_no_kwargs(self) -> None:
        from dlt.sources.filesystem import read_csv

        reader, kwargs = _reader_for("p", "uploads/1/data.csv")
        assert reader is read_csv
        assert kwargs == {}

    def test_tsv_uses_read_csv_tab_sep(self) -> None:
        from dlt.sources.filesystem import read_csv

        reader, kwargs = _reader_for("p", "uploads/1/data.tsv")
        assert reader is read_csv
        assert kwargs == {"sep": "\t"}

    def test_parquet_and_jsonl(self) -> None:
        from dlt.sources.filesystem import read_jsonl, read_parquet

        assert _reader_for("p", "a.parquet")[0] is read_parquet
        assert _reader_for("p", "a.jsonl")[0] is read_jsonl
        assert _reader_for("p", "a.ndjson")[0] is read_jsonl

    def test_parquet_uses_arrow_fast_path(self) -> None:
        """Parquet must yield native pyarrow batches so dlt skips the slow
        row-by-row normalize. Without use_pyarrow, dlt converts every batch to
        Python dicts (batch.to_pylist()) — a multi-minute bulk load became
        seconds once this was set. Guard the regression."""
        _, kwargs = _reader_for("p", "uploads/1/trips.parquet")
        # chunksize is aligned to the configured row-group cap (default 100k).
        assert kwargs == {
            "use_pyarrow": True,
            "chunksize": config.DATA_WRITER_CHUNK_ROWS,
        }

    def test_unsupported_extension_raises(self) -> None:
        with pytest.raises(ValueError, match="unsupported file type"):
            _reader_for("p", "a.xlsx")

    def test_csv_reader_dependency_is_importable(self) -> None:
        """read_csv parses via pandas — guard the packaging regression."""
        import pandas  # noqa: F401


class TestScrubCredentials:
    """Tests for _scrub_credentials (S1: credentials must never reach run reports)."""

    def test_scrubs_nested_values_and_url_encoded_variants(self) -> None:
        creds = {
            "connection_string": "postgresql://user:s3cret!pw@db.internal/prod",
            "oauth": {"client_secret": "topsecret", "tokens": ["tok_abcd"]},
        }
        text = (
            "connect failed for postgresql://user:s3cret!pw@db.internal/prod "
            "using topsecret and tok_abcd, encoded "
            "postgresql%3A%2F%2Fuser%3As3cret%21pw%40db.internal%2Fprod"
        )
        scrubbed = _scrub_credentials(text, creds)
        assert "s3cret!pw" not in scrubbed
        assert "topsecret" not in scrubbed
        assert "tok_abcd" not in scrubbed
        assert "s3cret%21pw" not in scrubbed
        assert "***" in scrubbed

    def test_short_values_are_left_alone(self) -> None:
        """1-3 char values would mangle unrelated text if replaced."""
        scrubbed = _scrub_credentials("a database error", {"region": "a"})
        assert scrubbed == "a database error"

    def test_no_credentials_is_a_noop(self) -> None:
        assert _scrub_credentials("boom", {}) == "boom"


class TestRunPipelineErrorScrubbing:
    """The failure report's error_message must not contain credential values."""

    @patch("dlt_worker.pipeline_runner._build_source")
    @patch("dlt_worker.pipeline_runner.dlt.pipeline")
    def test_failed_run_report_is_scrubbed(
        self, mock_pipeline: MagicMock, mock_build_source: MagicMock
    ) -> None:
        cfg = _make_config(
            source_credentials={"connection_string": "postgresql://u:hunter22@h/db"}
        )
        mock_build_source.side_effect = RuntimeError(
            "could not connect: postgresql://u:hunter22@h/db"
        )
        report = run_pipeline(cfg)
        assert report.status == "failed"
        assert "hunter22" not in report.error_message
        assert "***" in report.error_message


class TestRunPipelineErrorRootCause:
    """An exception dlt did not wrap is reported as it is."""

    @patch("dlt_worker.pipeline_runner._build_source")
    @patch("dlt_worker.pipeline_runner.dlt.pipeline")
    def test_a_plain_exception_is_not_prefixed(
        self, mock_pipeline: MagicMock, mock_build_source: MagicMock
    ) -> None:
        try:
            raise KeyError("x")
        except KeyError as inner:
            mock_build_source.side_effect = ValueError("bad source config")
            mock_build_source.side_effect.__cause__ = inner
        report = run_pipeline(_make_config())
        assert report.status == "failed"
        assert report.error_message == "bad source config"


class TestRunPipelineRowsLoaded:
    """rows_loaded against real dlt, local filesystem destination, Iceberg.

    When a previous run died after normalize, dlt's ``run()`` loads the
    pending package and RETURNS without extracting — so this run's trace
    carries a load step and no normalize step, and counting rows from the
    normalize metrics alone reported 0 for a run that loaded every row of
    the package.
    """

    _NAME = "rows-loaded-test"

    @pytest.fixture(autouse=True)
    def _local_destination(
        self, tmp_path: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # A test that ran config.load() in-process must not point this one
        # at a REST catalog or an S3 bucket.
        for key in list(os.environ):
            if key.startswith(("DESTINATION__", "ICEBERG_CATALOG__")):
                monkeypatch.delenv(key)
        monkeypatch.setenv(
            "DESTINATION__FILESYSTEM__BUCKET_URL", (tmp_path / "bucket").as_uri()
        )
        monkeypatch.setattr(config, "DLT_STATE_DIR", str(tmp_path / "state"))

    def _pipeline(self) -> Any:
        return dlt.pipeline(
            pipeline_name=self._NAME,
            destination="filesystem",
            dataset_name="raw",
            pipelines_dir=config.DLT_STATE_DIR,
        )

    @staticmethod
    def _rows(n: int, start: int = 0) -> Any:
        return dlt.resource([{"id": i} for i in range(start, start + n)], name="items")

    def _run(self, source: Any) -> Any:
        cfg = _make_config(name=self._NAME, source_type="test")
        with patch("dlt_worker.pipeline_runner._build_source", return_value=source):
            return run_pipeline(cfg)

    def test_fresh_run_counts_normalized_rows(self) -> None:
        report = self._run(self._rows(5))
        assert report.status == "success", report.error_message
        assert report.rows_loaded == 5

    def _loaded_ids(self) -> list[int]:
        from dlt.common.libs.pyiceberg import get_iceberg_tables

        table = get_iceberg_tables(self._pipeline(), "items")["items"]
        return sorted(table.scan().to_arrow().column("id").to_pylist())

    @staticmethod
    def _incremental_rows(n: int) -> Any:
        @dlt.resource(name="items", primary_key="id")
        def items(
            cursor: Any = dlt.sources.incremental("id"),  # noqa: B008
        ) -> Any:
            yield [{"id": i} for i in range(n)]

        return items

    def _die_after_normalize(self, source: Any) -> None:
        """A run that got as far as normalize and died before loading."""
        p = self._pipeline()
        p.extract(source, table_format="iceberg")
        p.normalize()
        assert len(p.list_normalized_load_packages()) == 1

    def test_pending_only_resume_also_extracts_the_new_data(self) -> None:
        """dlt's run() loads the pending package and returns WITHOUT
        extracting what it was given; the worker runs again, so this run
        delivers today's data too, not just yesterday's."""
        # An earlier run that loaded fine (so the destination is initialised
        # and dlt keeps the local state instead of wiping it) ...
        assert self._run(self._rows(3)).rows_loaded == 3
        self._die_after_normalize(self._rows(7, start=100))

        report = self._run(self._rows(1, start=1000))

        assert report.status == "success", report.error_message
        assert self._pipeline().list_normalized_load_packages() == []
        # The pending package's 7 rows plus the 1 row offered this time.
        assert report.rows_loaded == 8
        assert self._loaded_ids() == [0, 1, 2, *range(100, 107), 1000]

    def test_extracted_only_resume_also_extracts_the_new_data(self) -> None:
        """A package that died before normalize: normalized and loaded by
        the first run() (counted once, from its normalize metrics), then the
        new data by the second."""
        assert self._run(self._rows(3)).rows_loaded == 3
        p = self._pipeline()
        p.extract(self._rows(7, start=100), table_format="iceberg")
        assert len(p.list_extracted_load_packages()) == 1

        report = self._run(self._rows(1, start=1000))

        assert report.status == "success", report.error_message
        assert report.rows_loaded == 8
        assert self._loaded_ids() == [0, 1, 2, *range(100, 107), 1000]

    def test_incremental_resume_extracts_only_what_is_new(self) -> None:
        """The pending package's extract already moved the cursor in the
        local state, so the second run picks up after it: nothing is loaded
        twice and nothing is skipped."""
        assert self._run(self._incremental_rows(3)).rows_loaded == 3
        # Died after normalize with ids 3..4 (the cursor dropped 0..2).
        self._die_after_normalize(self._incremental_rows(5))

        report = self._run(self._incremental_rows(7))

        assert report.status == "success", report.error_message
        assert report.rows_loaded == 2 + 2
        assert self._loaded_ids() == list(range(7))

    def test_a_failing_fresh_run_fails_the_run_but_keeps_the_resumed_load(
        self,
    ) -> None:
        assert self._run(self._rows(3)).rows_loaded == 3
        self._die_after_normalize(self._rows(7, start=100))

        @dlt.resource(name="items")
        def broken() -> Any:
            raise RuntimeError("source exploded")
            yield  # pragma: no cover

        report = self._run(broken)

        assert report.status == "failed"
        assert "source exploded" in report.error_message
        assert "pending package" in report.error_message
        # The resumed package is loaded and counted; it is not pending again.
        assert report.rows_loaded == 7
        assert self._pipeline().list_normalized_load_packages() == []
        assert self._loaded_ids() == [0, 1, 2, *range(100, 107)]

    def test_a_failure_leads_with_its_root_cause(self) -> None:
        """dlt's own text opens with a preamble ("Pipeline execution failed
        at `step=extract` ... with exception:") that names no cause; every
        one-line view of the error reads the first line, so the cause goes
        first and dlt's full text follows it unchanged."""

        @dlt.resource(name="items")
        def broken() -> Any:
            try:
                raise KeyError("an implementation detail")
            except KeyError as exc:
                raise RuntimeError("source exploded") from exc
            yield  # pragma: no cover

        report = self._run(broken)

        assert report.status == "failed"
        first, _, rest = report.error_message.partition("\n")
        # The first exception dlt did not raise: the source's own, not the
        # KeyError it chose to wrap.
        assert first == "RuntimeError: source exploded"
        assert "Pipeline execution failed at `step=extract`" in rest
        assert "source exploded" in rest

    def test_runs_again_at_most_once(self) -> None:
        """If the second run() also only drained pending packages, the worker
        does not loop: it stops and fails rather than report a success that
        delivered no fresh data."""
        assert self._run(self._rows(3)).rows_loaded == 3
        self._die_after_normalize(self._rows(7, start=100))

        with patch(
            "dlt_worker.pipeline_runner._extracted", return_value=False
        ) as extracted:
            report = self._run(self._rows(1, start=1000))

        assert extracted.call_count == 2
        assert report.status == "failed"
        assert "did not extract" in report.error_message
        assert report.rows_loaded == 8

    def test_a_normal_run_runs_once(self) -> None:
        with patch(
            "dlt_worker.pipeline_runner.dlt.Pipeline.run",
            autospec=True,
            side_effect=dlt.Pipeline.run,
        ) as run:
            report = self._run(self._rows(5))
        assert report.status == "success", report.error_message
        assert run.call_count == 1


class TestPublicHttpFilesystemSource:
    """A filesystem source over a public, listing-less HTTP(S) origin.

    Public object stores serve objects by key and refuse to list a directory.
    dlt's own filesystem source is unusable there in two ways worth naming:
    a wildcard glob finds nothing and yields ZERO ROWS WITHOUT AN ERROR, and
    an exact filename fails inside fsspec on a doubled URL scheme. So this
    path never lists — the files are declared, and a declared file that is
    missing is fatal rather than quietly skipped.
    """

    def _http_config(self, tables: Any, **overrides: Any) -> PipelineConfig:
        defaults: dict[str, Any] = {
            "id": "p-http",
            "name": "demo-trips",
            "source_type": "filesystem",
            "source_config": {
                "bucket_url": "https://demo-data.example.com",
                "tables": tables,
            },
            # The point of a public origin: nothing to authenticate with.
            "source_credentials": {},
            "dataset_name": "raw",
            "schedule": None,
            "write_disposition": "append",
            "enabled": True,
        }
        defaults.update(overrides)
        return PipelineConfig(**defaults)

    def test_needs_no_credentials(self) -> None:
        cfg = self._http_config([{"name": "trips", "files": ["a.parquet"]}])

        resources = _build_filesystem_source(cfg)

        assert len(resources) == 1
        assert resources[0].name == "trips"

    def test_a_glob_is_refused_rather_than_silently_empty(self) -> None:
        """The failure this whole path exists to prevent."""
        cfg = self._http_config([{"name": "trips", "file_glob": "*.parquet"}])

        with pytest.raises(ValueError, match="missing 'files'"):
            _build_filesystem_source(cfg)

    def test_tables_are_required(self) -> None:
        cfg = self._http_config(None)
        cfg.source_config = {"bucket_url": "https://demo-data.example.com"}

        with pytest.raises(ValueError, match="requires 'tables'"):
            _build_filesystem_source(cfg)

    def test_table_name_is_required(self) -> None:
        cfg = self._http_config([{"files": ["a.parquet"]}])

        with pytest.raises(ValueError, match="missing 'name'"):
            _build_filesystem_source(cfg)

    def test_s3_url_still_takes_the_credentialled_path(self) -> None:
        """http(s) is the discriminator; s3:// must be unaffected."""
        cfg = self._http_config(
            [{"name": "trips", "file_glob": "*.parquet"}],
            source_config={
                "bucket_url": "s3://my-bucket/data",
                "tables": [{"name": "trips", "file_glob": "*.parquet"}],
            },
            source_credentials={"access_key_id": "AKID", "secret_access_key": "S"},
        )

        # Reaches the S3 branch, which requires credentials — proving the
        # http branch was not taken.
        resources = _build_filesystem_source(cfg)
        assert len(resources) == 1

    def test_s3_url_without_credentials_still_fails(self) -> None:
        cfg = self._http_config(
            [{"name": "trips", "file_glob": "*.parquet"}],
            source_config={
                "bucket_url": "s3://my-bucket/data",
                "tables": [{"name": "trips", "file_glob": "*.parquet"}],
            },
        )

        with pytest.raises(ValueError, match="access_key_id"):
            _build_filesystem_source(cfg)


class TestDltPipelineName:
    """The name dlt gets is never just what the Console shows."""

    _ID = "3f2b8c1e-0a4d-4b1e-9d3a-2c5e7f9a1b3d"

    def test_the_files_own(self) -> None:
        cfg = _make_config(id=self._ID, name="Orders", dlt_name="pipeline_abc")
        assert dlt_pipeline_name(cfg) == "pipeline_abc"

    @pytest.mark.parametrize(
        "name", ["merge-check", "NYC Taxi Trips", "Basic Auth test", "test"]
    )
    def test_without_one_the_display_name_it_ran_under(self, name: str) -> None:
        assert dlt_pipeline_name(_make_config(id=self._ID, name=name)) == name

    @pytest.mark.parametrize("name", ["merge-0.27-check", "50%", "CON", "trail "])
    def test_without_one_and_a_name_dlt_refuses_the_ids(
        self, name: str, tmp_path: Any
    ) -> None:
        cfg = _make_config(id=self._ID, name=name)
        # What workspace-api's IDDltName and migration 000013 derive.
        assert dlt_pipeline_name(cfg) == "pipeline_3f2b8c1e0a4d4b1e9d3a2c5e7f9a1b3d"
        dlt.pipeline(
            pipeline_name=dlt_pipeline_name(cfg),
            destination="filesystem",
            pipelines_dir=str(tmp_path),
        )

    def test_one_dlt_refuses_is_an_error(self) -> None:
        cfg = _make_config(id=self._ID, name="Orders", dlt_name="a.b")
        with pytest.raises(ValueError, match="put back the dlt_name"):
            dlt_pipeline_name(cfg)


class TestRunPipelineUnknownKeyRefusal:
    """A key the workspace's schema refuses fails the run before anything is
    built (source_config_check), for every source type but rest_api."""

    @patch("dlt_worker.pipeline_runner.dlt.pipeline")
    def test_sql_database_schema_is_refused(self, mock_pipeline: MagicMock) -> None:
        cfg = _make_config(
            source_type="sql_database",
            source_config={"schema": "sales", "tables": ["orders"]},
            source_credentials={
                "connection_string": "postgresql://u:p@db.example.com/app"
            },
        )
        report = run_pipeline(cfg)
        assert report.status == "failed"
        assert "source_config.schema: is not a sql_database setting" in (
            report.error_message or ""
        )
        mock_pipeline.assert_not_called()
