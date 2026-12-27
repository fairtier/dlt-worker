"""sql_database's two connection forms (pgurl.sql_database_url): the
connection in source_config with the password alone as the credential, or a
whole connection_string credential. Never a mix."""

from __future__ import annotations

import json
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy.engine import make_url

from dlt_worker import pgurl
from dlt_worker.scrub import scrub_credentials
from dlt_worker.source_config_check import SCHEMA_PATH, problems


def _url(config: dict[str, Any], creds: dict[str, Any]) -> str:
    return pgurl.sql_database_url(config, creds)


class TestTheSplitForm:
    def test_every_field(self) -> None:
        url = make_url(
            _url(
                {
                    "host": "db.example.com",
                    "port": 6432,
                    "database": "shop",
                    "username": "reader",
                    "sslmode": "verify-full",
                    "tables": ["orders"],
                },
                {"password": "p@ss:w/rd %+"},
            )
        )
        assert url.drivername == "postgresql+psycopg"
        assert (url.host, url.port, url.database) == ("db.example.com", 6432, "shop")
        assert url.username == "reader"
        assert url.password == "p@ss:w/rd %+"
        assert dict(url.query) == {"sslmode": "verify-full"}

    def test_host_alone(self) -> None:
        url = make_url(
            _url({"host": "10.0.0.5", "username": "reader"}, {"password": "secret"})
        )
        assert (url.host, url.port, url.database, url.username) == (
            "10.0.0.5",
            None,
            None,
            "reader",
        )
        assert dict(url.query) == {}

    def test_ipv6(self) -> None:
        url = make_url(_url({"host": "fe80::1", "username": "r"}, {"password": "x"}))
        assert url.host == "fe80::1"

    @pytest.mark.parametrize(
        "host",
        [
            "db.example.com,evil.example.net",
            "db.example.com:5432",
            "/var/run/postgresql",
            "db.example.com/x",
            "u@db.example.com",
            "db example.com",
        ],
    )
    def test_one_host_only(self, host: str) -> None:
        with pytest.raises(ValueError, match="one host name"):
            _url({"host": host, "username": "r"}, {"password": "secret"})

    def test_no_username_is_refused(self) -> None:
        with pytest.raises(ValueError, match="username is required"):
            _url({"host": "db.example.com"}, {"password": "secret"})

    @pytest.mark.parametrize("field", ["username", "database"])
    def test_control_characters_are_refused(self, field: str) -> None:
        config = {"host": "db.example.com", "username": "r", field: "a\nb"}
        with pytest.raises(ValueError, match="control characters"):
            _url(config, {"password": "secret"})

    def test_names_are_escaped_not_joined(self) -> None:
        url = make_url(
            _url(
                {
                    "host": "db.example.com",
                    "username": "u@evil:1",
                    "database": "d?host=evil",
                },
                {"password": "secret"},
            )
        )
        assert (url.host, url.username, url.database) == (
            "db.example.com",
            "u@evil:1",
            "d?host=evil",
        )
        assert dict(url.query) == {}

    def test_the_patterns_are_the_schemas(self) -> None:
        schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
        props = schema["$defs"]["source_config.sql_database"]["properties"]
        assert props["host"]["pattern"] == pgurl.HOST_PATTERN
        assert props["username"]["pattern"] == pgurl.NAME_PATTERN
        assert props["database"]["pattern"] == pgurl.NAME_PATTERN

    def test_no_password_is_refused(self) -> None:
        with pytest.raises(ValueError, match="no password"):
            _url({"host": "db.example.com", "username": "r"}, {})

    def test_fields_without_host_are_refused(self) -> None:
        with pytest.raises(ValueError, match="host is required"):
            _url({"port": 5432, "database": "shop"}, {"password": "secret"})

    def test_a_connection_string_beside_it_is_refused(self) -> None:
        with pytest.raises(ValueError, match="password alone"):
            _url(
                {"host": "db.example.com", "username": "r"},
                {"password": "x", "connection_string": "postgresql://u:p@h/db"},
            )

    def test_the_schema_takes_the_fields(self) -> None:
        config = {
            "host": "db.example.com",
            "port": 5432,
            "database": "shop",
            "username": "reader",
            "sslmode": "require",
            "tables": ["orders"],
        }
        assert problems("sql_database", config) == []

    def test_the_password_is_scrubbed_as_the_url_writes_it(self) -> None:
        creds = {"password": "p@ss w+rd/x"}
        url = _url({"host": "db.example.com", "username": "reader"}, creds)
        assert "p@ss w+rd/x" not in scrub_credentials(f"failed: {url}", creds)
        assert "w+rd" not in scrub_credentials(f"failed: {url}", creds)


class TestTheConnectionStringForm:
    def test_is_read_and_normalized(self) -> None:
        assert (
            _url({"tables": ["a"]}, {"connection_string": "postgres://u:p@h:5432/db"})
            == "postgresql+psycopg://u:p@h:5432/db"
        )

    def test_a_password_alone_without_host_is_refused(self) -> None:
        with pytest.raises(ValueError, match="names no host"):
            _url({"tables": ["a"]}, {"password": "secret"})

    def test_nothing_is_refused(self) -> None:
        with pytest.raises(ValueError, match="no connection_string"):
            _url({}, {})


class TestTheRunAndTheProbeUseIt:
    @patch("dlt.sources.sql_database.sql_database")
    def test_run(self, mock_sql_db: MagicMock) -> None:
        from dlt_worker.pipeline_runner import _build_sql_database_source
        from tests.test_credential_binding import _cfg

        cfg = _cfg(
            source_type="sql_database",
            source_config={
                "host": "db.example.com",
                "username": "reader",
                "database": "shop",
                "tables": ["t"],
            },
            source_credentials={"password": "secret"},
        )
        _build_sql_database_source(cfg)
        sent = make_url(mock_sql_db.call_args.kwargs["credentials"])
        assert (sent.host, sent.database, sent.password) == (
            "db.example.com",
            "shop",
            "secret",
        )

    @patch("sqlalchemy.create_engine")
    def test_probe(self, create_engine: MagicMock) -> None:
        from dlt_worker.api_client import SourceTest
        from dlt_worker.source_test import _probe_sql_database

        create_engine.side_effect = RuntimeError("stop here")
        test = SourceTest(
            id="t",
            source_type="sql_database",
            source_config={"host": "db.example.com", "username": "r", "tables": ["t"]},
            source_credentials={"password": "secret"},
        )
        with pytest.raises(RuntimeError, match="stop here"):
            _probe_sql_database(test)
        assert make_url(create_engine.call_args.args[0]).host == "db.example.com"
