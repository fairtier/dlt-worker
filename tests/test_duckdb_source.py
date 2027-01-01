"""Tests for the `duckdb` source type (duckdb_source.py).

These run against a real in-memory DuckDB but load only the `json`
extension (statically linked into the duckdb wheel), so they need no
network and none of the baked extension binaries.
"""

from __future__ import annotations

from typing import Any, ClassVar

import duckdb
import pytest

from dlt_worker import config
from dlt_worker.api_client import PipelineConfig
from dlt_worker.duckdb_source import (
    SUPPORTED_DUCKDB_EXTENSIONS,
    _connect,
    _secret_sql,
    build_duckdb_source,
    load_extensions,
    lock_down,
    read_query,
    render_attach,
    source_extensions,
)


def _make_config(**overrides: Any) -> PipelineConfig:
    defaults: dict[str, Any] = {
        "id": "p1",
        "name": "duck-pipeline",
        "source_type": "duckdb",
        "source_config": {
            "extension": "json",
            "tables": [{"name": "t", "query": "SELECT 1 AS id"}],
        },
        "source_credentials": {},
        "dataset_name": "raw",
        "schedule": None,
        "write_disposition": "append",
        "enabled": True,
    }
    defaults.update(overrides)
    return PipelineConfig(**defaults)


class TestRenderAttach:
    def test_substitutes_params(self) -> None:
        out = render_attach(
            "p",
            "host={host} user={user} password={password} database=shop",
            {"host": "db.example.com", "user": "u", "password": "s3cret"},
        )
        assert out == "host=db.example.com user=u password=s3cret database=shop"

    def test_no_placeholders_passthrough(self) -> None:
        assert render_attach("p", "database=shop", {}) == "database=shop"

    def test_missing_params_named_but_never_valued(self) -> None:
        with pytest.raises(ValueError) as exc_info:
            render_attach("p", "host={host} password={password}", {"host": "h"})
        msg = str(exc_info.value)
        assert "'password'" in msg
        # The one provided value must not leak into the error either.
        assert "h" not in msg.replace("host", "").replace("attach", "")

    def test_extra_params_ignored(self) -> None:
        assert render_attach("p", "host={host}", {"host": "h", "junk": "x"}) == "host=h"


class TestLocalPathParameters:
    """A parameter an extension opens as a file is read natively, before
    lock_down, so it is refused before anything connects."""

    @pytest.mark.parametrize(
        ("key", "value"),
        [
            ("key_file", "/proc/self/environ"),
            ("KEY_FILE", "/var/run/secrets/kubernetes.io/serviceaccount/token"),
            ("krb5_keytabfile", "~/.ssh/id_rsa"),
            ("ssl_key", "./secrets/key.pem"),
            ("ssl_ca", "../../proc/self/environ"),
            ("key_file", "data/../../../proc/self/environ"),
            ("key_file", "file:///proc/self/environ"),
            ("key_file", "FILE:/proc/self/environ"),
            ("key_file", "/dir://../../proc/self/environ"),
            # An unknown parameter is covered too, not only known file names.
            ("some_future_option", "/etc/passwd"),
            # Kerberos reads its own files whatever the value.
            ("authenticator", "krb5"),
            ("krb5_credcachefile", "DIR:/tmp"),
        ],
    )
    def test_secret_parameter_is_refused(self, key: str, value: str) -> None:
        with pytest.raises(ValueError, match="on the worker") as exc:
            _secret_sql("p", "gdrive", {key: value})
        assert value not in str(exc.value)

    @pytest.mark.parametrize(
        ("key", "value"),
        [
            ("ssl_ca", "/etc/ssl/certs/ca-certificates.crt"),
            ("password", "/starts-with-a-slash"),
            ("secret", "/abc+def/ghi=="),
            ("http_proxy_password", "/pw"),
            ("bearer_token", "/base64+value=="),
            ("refresh_token", "1//0g-token/with/slashes"),
            ("endpoint", "storage.example.com"),
            ("scope", "s3://bucket/prefix/"),
            ("key_file", "https://example.com/key.json"),
            ("schema_filter", ".*"),
            ("region", "auto"),
        ],
    )
    def test_other_values_pass(self, key: str, value: str) -> None:
        assert "CREATE OR REPLACE SECRET" in _secret_sql("p", "s3", {key: value})

    @pytest.mark.parametrize(
        "template",
        [
            "host={host} user=u password={pw} ssl_key=/proc/self/environ",
            "host={host} ssl_ca='/etc/passwd' password={pw}",
            "Server={host},1433;Database=d;Krb5_ConfigFile=/proc/self/environ",
            "Server={host};User Id=u;Password={pw};Some Option = ~/x",
            # Review findings against the first version: mssql {...} quoting,
            # the mssql:// form with & and percent-encoding, quote tricks the
            # extensions don't share, and mysql quoted keys.
            "Server={host},1433;Database=d;authenticator=krb5;Krb5_ConfigFile={/tmp/x}",
            "mssql://{host}:1433/d?authenticator=krb5&krb5_configfile=/tmp/x",
            "mssql://{host}:1433/d?a=b&krb5%5Fconfigfile=%2Ftmp%2Fx",
            "host={host} password='x ssl_key=/tmp/x db='",
            'Server={host};User Id="x;krb5_keytabfile=/tmp/x;y="',
            'host={host} "ssl_key"=/tmp/x',
            'host={host} "ssl_ca"=/tmp/x',
            "host={host} ssl_ca=/etc/ssl/certs/ca-certificates.crt ssl_ca=/tmp/x",
            "host={host} socket=/var/run/x.sock",
            "Server={host};Trusted_Connection=yes",
            "Server={host};Integrated Security=SSPI",
            # Second review: the hyphen spellings.
            "Server={host},1;Database=d;Trusted-Connection=yes",
            "Server={host},1;Database=d;Integrated-Security=SSPI",
            "mssql://{host}:1/d?trusted-connection=yes",
            "mssql://{host}:1/d?integrated-security=true",
        ],
    )
    def test_attach_string_is_refused(self, template: str) -> None:
        # By the extension's own reading, and with the extension unknown.
        own = "mssql" if template.startswith(("Server", "mssql://")) else "mysql"
        for extension in (own, ""):
            with pytest.raises(ValueError, match="on the worker"):
                render_attach("p", template, {"host": "h", "pw": "pw"}, extension)

    @pytest.mark.parametrize(
        ("extension", "template"),
        [
            ("mssql", "Server={host},1433;User Id={user};Password={pw};Encrypt=true"),
            ("mysql", "host={host} user={user} password={pw} ssl_mode=REQUIRED"),
            (
                "mysql",
                "host={host} user={user} ssl_ca=/etc/ssl/certs/ca-certificates.crt",
            ),
            ("mysql", 'host={host} ssl_ca="/etc/ssl/certs/ca-certificates.crt" db=d'),
            ("mssql", "Server={host};Database=d;TableFilter=.*_fact"),
        ],
    )
    def test_attach_strings_that_pass(self, extension: str, template: str) -> None:
        render_attach(
            "p", template, {"host": "h", "user": "/u", "pw": "/p/w"}, extension
        )

    @pytest.mark.parametrize(
        ("extension", "template"),
        [
            # Auth turned off explicitly, as copied connection strings do.
            ("mssql", "Server=h;Integrated Security=False;User Id=u;Password=p"),
            ("mssql", "Server=h;Trusted_Connection=no;User Id=u;Password=p"),
            # Option names inside hosts, databases and passwords.
            ("mssql", "Server=websocket-db.example.com,1433;User Id=u;Password=p"),
            ("mysql", "host=h user=u password=MySocketPw1 database=krb5_reports"),
            ("mssql", "Server=h;Database=keytab_audit;Password=Krb5Pass"),
        ],
    )
    def test_option_names_outside_keys_pass(
        self, extension: str, template: str
    ) -> None:
        render_attach("p", template, {}, extension)

    def test_secret_values_are_not_option_names(self) -> None:
        sql = _secret_sql("p", "s3", {"scope": "s3://krb5-backups/"})
        assert "krb5-backups" in sql

    def test_refused_before_anything_connects(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import dlt_worker.duckdb_source as ds

        def no_connect(_: str) -> None:
            raise AssertionError("connected before the parameters were checked")

        monkeypatch.setattr(ds, "_connect", no_connect)
        for creds in (
            {"secret": {"type": "s3", "key_file": "/proc/self/environ"}},
            {"attach_params": {"p": "/proc/self/environ"}},
        ):
            source = {
                "extension": "json",
                "tables": [{"name": "t", "query": "SELECT 1 AS id"}],
            }
            if "attach_params" in creds:
                source["attach"] = "host=h ssl_key={p}"
            cfg = _make_config(source_config=source, source_credentials=creds)
            with pytest.raises(ValueError, match="on the worker"):
                build_duckdb_source(cfg)


class TestSecretSql:
    def test_type_defaults_to_extension(self) -> None:
        sql = _secret_sql("p", "gsheets", {"provider": "access_token"})
        assert sql == (
            "CREATE OR REPLACE SECRET pipeline_secret "
            "(TYPE gsheets, provider 'access_token')"
        )

    def test_explicit_type_wins(self) -> None:
        sql = _secret_sql("p", "whatever", {"type": "s3", "region": "auto"})
        assert "TYPE s3" in sql
        assert "region 'auto'" in sql

    def test_values_are_quote_escaped(self) -> None:
        sql = _secret_sql("p", "x", {"token": "it's"})
        assert "token 'it''s'" in sql

    def test_invalid_key_rejected(self) -> None:
        with pytest.raises(ValueError, match="invalid secret key"):
            _secret_sql("p", "x", {"bad key; DROP": "v"})

    def test_invalid_type_rejected(self) -> None:
        with pytest.raises(ValueError, match="invalid secret type"):
            _secret_sql("p", "x", {"type": "s3; DROP"})


class TestSourceExtensions:
    """The LOAD list. One key or the other, ordered, first is primary."""

    def test_single_extension(self) -> None:
        assert source_extensions("p", {"extension": "gdrive"}) == ["gdrive"]

    def test_list_keeps_order(self) -> None:
        # Order is the contract: the first is the ATTACH TYPE and the
        # default secret type, so [gdrive, pdf] is not [pdf, gdrive].
        assert source_extensions("p", {"extensions": ["gdrive", "pdf"]}) == [
            "gdrive",
            "pdf",
        ]

    def test_duplicates_named_once(self) -> None:
        assert source_extensions("p", {"extensions": ["pdf", "pdf"]}) == ["pdf"]

    def test_both_keys_refused(self) -> None:
        with pytest.raises(ValueError, match="both 'extension' and 'extensions'"):
            source_extensions("p", {"extension": "pdf", "extensions": ["gdrive"]})

    def test_list_must_be_a_list(self) -> None:
        with pytest.raises(ValueError, match="'extensions' must be a list"):
            source_extensions("p", {"extensions": "gdrive"})

    def test_every_name_is_an_identifier(self) -> None:
        with pytest.raises(ValueError, match="invalid extension name"):
            source_extensions("p", {"extensions": ["gdrive", "pdf; DROP"]})

    def test_empty_is_missing(self) -> None:
        with pytest.raises(ValueError, match="missing required 'extension'"):
            source_extensions("p", {"extensions": []})


class TestBuildValidation:
    def test_missing_extension(self) -> None:
        cfg = _make_config(source_config={"tables": [{"name": "t"}]})
        with pytest.raises(ValueError, match="missing required 'extension'"):
            build_duckdb_source(cfg)

    def test_invalid_extension_name(self) -> None:
        cfg = _make_config(
            source_config={"extension": "my ext; DROP", "tables": [{"name": "t"}]}
        )
        with pytest.raises(ValueError, match="invalid extension name"):
            build_duckdb_source(cfg)

    def test_missing_tables(self) -> None:
        cfg = _make_config(source_config={"extension": "json"})
        with pytest.raises(ValueError, match="missing required 'tables'"):
            build_duckdb_source(cfg)

    def test_table_without_query_needs_attach(self) -> None:
        cfg = _make_config(
            source_config={"extension": "json", "tables": [{"name": "orders"}]}
        )
        with pytest.raises(ValueError, match="needs an explicit 'query'"):
            build_duckdb_source(cfg)

    def test_table_without_name(self) -> None:
        cfg = _make_config(
            source_config={
                "extension": "json",
                "tables": [{"query": "SELECT 1"}],
            }
        )
        with pytest.raises(ValueError, match="missing required 'name'"):
            build_duckdb_source(cfg)

    def test_every_extension_is_loaded(self) -> None:
        # Two statically-linked extensions, so the assertion is about the
        # LOAD list rather than about any binary: both names reach DuckDB.
        cfg = _make_config(
            source_config={
                "extensions": ["json", "icu"],
                "tables": [{"name": "t", "query": "SELECT 1 AS id"}],
            }
        )
        assert len(build_duckdb_source(cfg)) == 1

    def test_extension_outside_the_baked_set_is_refused(self) -> None:
        assert "spatial" not in SUPPORTED_DUCKDB_EXTENSIONS
        cfg = _make_config(
            source_config={
                "extension": "spatial",
                "tables": [{"name": "t", "query": "SELECT 1 AS id"}],
            }
        )
        with pytest.raises(ValueError, match="'spatial' is not one this worker"):
            build_duckdb_source(cfg)

    def test_statically_linked_extensions_are_allowed(self) -> None:
        # json is in the wheel itself, not in the baked set: nothing to
        # install, nothing to refuse.
        assert "json" not in SUPPORTED_DUCKDB_EXTENSIONS
        assert len(build_duckdb_source(_make_config())) == 1


class TestExtraction:
    def test_streams_arrow_batches(self) -> None:
        cfg = _make_config(
            source_config={
                "extension": "json",
                "tables": [
                    {
                        "name": "nums",
                        "query": (
                            "SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (3, 'c')) "
                            "AS t(id, label)"
                        ),
                    }
                ],
            }
        )
        resources = build_duckdb_source(cfg)
        assert len(resources) == 1
        assert resources[0].name == "nums"
        batches = list(resources[0])
        assert sum(b.num_rows for b in batches) == 3
        assert batches[0].schema.names == ["id", "label"]

    def test_multiple_tables_multiple_resources(self) -> None:
        cfg = _make_config(
            source_config={
                "extension": "json",
                "tables": [
                    {"name": "a", "query": "SELECT 1 AS x"},
                    {"name": "b", "query": "SELECT 2 AS y", "primary_key": "y"},
                ],
            }
        )
        resources = build_duckdb_source(cfg)
        assert [r.name for r in resources] == ["a", "b"]

    def test_incremental_pushdown(self) -> None:
        cfg = _make_config(
            source_config={
                "extension": "json",
                "tables": [
                    {
                        "name": "events",
                        "query": (
                            "SELECT * FROM (VALUES (1, 10), (2, 20), (3, 30)) "
                            "AS t(id, v)"
                        ),
                        "cursor_column": "id",
                        "initial_value": 1,
                    }
                ],
            }
        )
        resources = build_duckdb_source(cfg)
        rows = sum(b.num_rows for b in resources[0])
        # initial_value=1 becomes WHERE id > 1: only ids 2 and 3 come back.
        assert rows == 2

    def test_incremental_invalid_cursor_column(self) -> None:
        cfg = _make_config(
            source_config={
                "extension": "json",
                "tables": [
                    {
                        "name": "t",
                        "query": "SELECT 1 AS id",
                        "cursor_column": "id; DROP TABLE x",
                    }
                ],
            }
        )
        with pytest.raises(ValueError, match="invalid cursor_column"):
            build_duckdb_source(cfg)


class TestReadQuery:
    """A table's query must be one read, judged by DuckDB's parser before
    anything runs; what passes has to nest in a subquery (incremental)."""

    ACCEPTED: ClassVar[dict[str, str]] = {
        "select": "SELECT 1 AS id",
        "cte": "WITH x AS (SELECT 1 AS id) SELECT * FROM x",
        "values": "VALUES (1), (2)",
        "from_first": "FROM range(3)",
        "union": "SELECT 1 AS id UNION ALL SELECT 2",
        "pivot_with_in": (
            "PIVOT (SELECT 1 AS k, 'a' AS c, 2 AS v) ON c IN ('a') USING sum(v)"
        ),
        # Without an IN list DuckDB parses PIVOT as MULTI (it creates the
        # enum it pivots on first); it is still a read.
        "pivot": "PIVOT (SELECT 1 AS k, 'a' AS c, 2 AS v) ON c USING sum(v)",
        "pivot_in_cte": (
            "WITH s AS (SELECT 1 AS k, 'a' AS c, 2 AS v) PIVOT s ON c USING sum(v)"
        ),
        "unpivot": "UNPIVOT (SELECT 1 AS a, 2 AS b) ON a, b INTO NAME k VALUE v",
        "trailing_semicolon": "SELECT 1 AS id;",
        "two_semicolons": "SELECT 1 AS id;;",
        "semicolon_then_comment": "SELECT 1 AS id ;\n-- done\n",
        "trailing_line_comment": "SELECT 1 AS id -- the id",
        "trailing_block_comment": "SELECT 1 AS id /* x */ ;",
        "leading_comments": "-- read\n/* all */ SELECT 1 AS id",
        "semicolon_in_string": "SELECT ';' AS s",
        "semicolon_in_comment": "SELECT 1 AS id -- a; b",
    }

    @pytest.mark.parametrize("query", ACCEPTED.values(), ids=ACCEPTED.keys())
    def test_reads_pass_and_nest(self, query: str) -> None:
        import duckdb

        text = read_query("t", query)
        con = duckdb.connect()
        assert con.sql(text).fetchall() == con.sql(query).fetchall()
        # Nestable as the incremental path nests it.
        assert con.sql(f"SELECT * FROM (\n{text}\n) AS _q").fetchall()

    REFUSED: ClassVar[dict[str, tuple[str, str]]] = {
        "insert": ("INSERT INTO t VALUES (1)", "got INSERT"),
        "create": ("CREATE TABLE t (id INT)", "got CREATE"),
        "ctas": ("CREATE TABLE t AS SELECT 1", "got CREATE"),
        "ctas_pivot": (
            "CREATE TABLE p AS PIVOT (SELECT 'a' AS c, 1 AS v) ON c USING sum(v)",
            "not a query",
        ),
        "insert_pivot": (
            "INSERT INTO p PIVOT (SELECT 'a' AS c, 1 AS v) ON c USING sum(v)",
            "not a query",
        ),
        "update": ("UPDATE t SET id = 1", "got UPDATE"),
        "delete": ("DELETE FROM t", "got DELETE"),
        "copy": ("COPY (SELECT 1) TO 'out.csv'", "got COPY"),
        "attach": ("ATTACH 'x.db'", "got ATTACH"),
        "set": ("SET threads = 1", "got SET"),
        "call": ("CALL pragma_version()", "got CALL"),
        "pragma": ("PRAGMA version", "got PRAGMA"),
        "explain": ("EXPLAIN SELECT 1", "got EXPLAIN"),
        "install": ("INSTALL spatial", "got"),
        "two_statements": ("SELECT 1; DROP TABLE t", "has 2 (SELECT, DROP)"),
        "escape_attempt": (
            "SELECT 1) AS x; DROP TABLE t; SELECT * FROM (SELECT 1",
            "does not parse",
        ),
        # DuckDB runs a writing CTE even when nothing reads it.
        "copy_cte": (
            "WITH x AS (COPY (SELECT 1) TO 'out.csv') SELECT 1",
            "holds COPY",
        ),
        "insert_cte": (
            "WITH x AS (INSERT INTO t VALUES (1) RETURNING *) SELECT * FROM x",
            "holds INSERT",
        ),
        "delete_cte_in_subquery": (
            "SELECT * FROM (WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x)",
            "holds DELETE",
        ),
        "update_cte": (
            "WITH x AS (UPDATE t SET id = 7 RETURNING *) SELECT * FROM x",
            "holds UPDATE",
        ),
        "copy_cte_before_pivot_in": (
            (
                "WITH x AS (COPY (SELECT 1) TO 'out.csv') "
                "PIVOT (SELECT 'a' AS c, 1 AS v) ON c IN ('a') USING sum(v)"
            ),
            "holds COPY",
        ),
        # A PIVOT without IN runs its enum statements before any binding.
        "copy_cte_before_pivot": (
            (
                "WITH x AS (COPY (SELECT 1) TO 'out.csv') "
                "PIVOT (SELECT 'a' AS c, 1 AS v) ON c USING sum(v)"
            ),
            "may not contain COPY",
        ),
        # SELECT-shaped writers: each wrote through a READ_ONLY attach or to
        # a file in the worker's image (see _WRITE_FUNCTIONS).
        "mssql_scan": (
            "SELECT * FROM mssql_scan('src', 'INSERT INTO t VALUES (1); SELECT 1')",
            "may not call mssql_scan()",
        ),
        "mssql_scan_params_unsafe": (
            (
                "SELECT * FROM MSSQL_SCAN_PARAMS_UNSAFE('src', 'x', {'a': 1}, "
                "columns := {'x': 'INTEGER'})"
            ),
            "may not call mssql_scan_params_unsafe()",
        ),
        "mssql_exec_in_lateral": (
            "SELECT * FROM range(1), LATERAL (SELECT mssql_exec('src', 'x'))",
            "may not call mssql_exec()",
        ),
        "mysql_query_in_subquery": (
            (
                "SELECT * FROM range(3) WHERE range IN (SELECT * FROM mysql_query("
                "'src', 'SELECT 1', preliminary_queries := ['COMMIT']))"
            ),
            "may not call mysql_query()",
        ),
        "mysql_execute": (
            "SELECT * FROM mysql_execute('src', 'DROP TABLE t')",
            "may not call mysql_execute()",
        ),
        "write_blob_schema_qualified": (
            "SELECT main.write_blob('gdrive://id:x', 'x'::BLOB)",
            "may not call write_blob()",
        ),
        "write_pdf_quoted": ("SELECT \"write_pdf\"('x')", "may not call write_pdf()"),
        "write_blob_in_lambda": (
            "SELECT list_transform([1], x -> write_blob('f', 'b'::BLOB))",
            "may not call write_blob()",
        ),
        "query_string": (
            "SELECT * FROM query('SELECT * FROM mssql_scan(''src'', ''x'')')",
            "may not call query()",
        ),
        "json_execute": (
            "SELECT * FROM json_execute_serialized_sql('{}')",
            "may not call json_execute_serialized_sql()",
        ),
        "remove_file": ("SELECT remove_file('/etc/x')", "may not call remove_file()"),
        "move_file": ("SELECT move_file('a', 'b')", "may not call move_file()"),
        "pdf_split": (
            "SELECT * FROM pdf_split('in.pdf', '/tmp/out')",
            "may not call pdf_split()",
        ),
        "pdf_fill_form": (
            "SELECT pdf_fill_form('in.pdf', '/tmp/out.pdf', {'name': 'x'})",
            "may not call pdf_fill_form()",
        ),
        "enable_logging": (
            "FROM enable_logging(storage := 'file', storage_path := '/tmp/l')",
            "may not call enable_logging()",
        ),
        "mysql_configure_pool": (
            "FROM mysql_configure_pool(health_check_query := 'DROP TABLE t')",
            "may not call mysql_configure_pool()",
        ),
        "duckdb_secrets": (
            "SELECT * FROM duckdb_secrets(redact := false)",
            "may not call duckdb_secrets()",
        ),
        "pivot_comment_before_paren": (
            (
                "PIVOT (SELECT write_blob/**/('f', 'x'::BLOB)::VARCHAR AS a, 1 AS b) "
                "ON a USING sum(b)"
            ),
            "may not call write_blob()",
        ),
        "pivot_line_comment_before_paren": (
            (
                "PIVOT (SELECT write_blob\n-- c\n('f', 'x'::BLOB)::VARCHAR AS a, 1 AS b) "
                "ON a USING sum(b)"
            ),
            "may not call write_blob()",
        ),
        # A PIVOT without IN is checked on its tokens.
        "write_function_in_pivot": (
            "PIVOT (SELECT * FROM mssql_scan('src', 'x')) ON c USING sum(v)",
            "may not call mssql_scan()",
        ),
        "empty": ("  ;  -- nothing", "is empty"),
        "garbage": ("SELEC 1", "does not parse"),
    }

    @pytest.mark.parametrize(("query", "message"), REFUSED.values(), ids=REFUSED.keys())
    def test_everything_else_is_refused(self, query: str, message: str) -> None:
        with pytest.raises(ValueError, match="^Pipeline 'p': table 't': ") as exc:
            read_query("Pipeline 'p': table 't'", query)
        assert message in str(exc.value)

    def test_refused_before_anything_opens(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import dlt_worker.duckdb_source as mod

        def no_connect(_id: str) -> Any:
            raise AssertionError("connected before the query was checked")

        monkeypatch.setattr(mod, "_connect", no_connect)
        cfg = _make_config(
            source_config={
                "extension": "json",
                "tables": [
                    {"name": "ok", "query": "SELECT 1 AS id"},
                    {"name": "orders", "query": "CREATE TABLE x AS SELECT 1"},
                ],
            }
        )
        with pytest.raises(ValueError) as exc:
            build_duckdb_source(cfg)
        msg = str(exc.value)
        assert msg.startswith("Pipeline 'duck-pipeline': table 'orders': ")
        assert "must be a read" in msg and "Nothing was run" in msg

    @pytest.mark.parametrize(
        "query",
        [
            "WITH x AS (COPY (SELECT 1) TO '{f}') SELECT 1",
            (
                "WITH x AS (COPY (SELECT 1) TO '{f}') "
                "PIVOT (SELECT 'a' AS c, 1 AS v) ON c USING sum(v)"
            ),
        ],
        ids=["select", "pivot"],
    )
    def test_writing_cte_is_not_executed(self, tmp_path: Any, query: str) -> None:
        target = tmp_path / "out.csv"
        cfg = _make_config(
            source_config={
                "extension": "json",
                "tables": [{"name": "t", "query": query.format(f=target)}],
            }
        )
        with pytest.raises(ValueError, match="COPY"):
            build_duckdb_source(cfg)
        assert not target.exists()

    def test_a_writing_cte_that_got_past_the_check_still_cannot_run(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Any
    ) -> None:
        # The run nests every query, and DuckDB refuses a writing WITH
        # clause below the top level: the second guard holds on its own.
        import dlt_worker.duckdb_source as mod

        target = tmp_path / "out.csv"
        monkeypatch.setattr(mod, "_write_node", lambda _q: None)
        cfg = _make_config(
            source_config={
                "extension": "json",
                "tables": [
                    {
                        "name": "t",
                        "query": f"WITH x AS (COPY (SELECT 1) TO '{target}') SELECT 1",
                    }
                ],
            }
        )
        resources = build_duckdb_source(cfg)
        with pytest.raises(Exception, match="top level"):
            list(resources[0])
        assert not target.exists()

    def test_function_lists_do_not_overlap(self) -> None:
        from dlt_worker.duckdb_source import (
            _EXTENSION_READ_FUNCTIONS,
            _WRITE_FUNCTIONS,
        )

        assert not _EXTENSION_READ_FUNCTIONS & _WRITE_FUNCTIONS

    def test_names_of_refused_functions_are_fine_as_columns_and_strings(
        self,
    ) -> None:
        import duckdb

        con = duckdb.connect()
        con.sql("CREATE TABLE q AS SELECT 1 AS query, 'mssql_scan(' AS note, 2 AS v")
        for q in (
            "SELECT query, note FROM q WHERE note = 'mssql_scan('",
            "PIVOT q ON note USING sum(query)",
        ):
            assert con.sql(read_query("t", q)).fetchall()

    def test_a_column_named_like_a_keyword_is_fine_in_a_select(self) -> None:
        import duckdb

        con = duckdb.connect()
        con.sql("CREATE TABLE ev AS SELECT 1 AS load, 'delete' AS action")
        text = read_query("t", "SELECT load, action FROM ev WHERE action = 'delete'")
        assert con.sql(text).fetchall() == [(1, "delete")]

    def test_statement_is_not_executed(self, tmp_path: Any) -> None:
        # The old path ran the statement and loaded its Count row.
        target = tmp_path / "out.csv"
        cfg = _make_config(
            source_config={
                "extension": "json",
                "tables": [{"name": "t", "query": f"COPY (SELECT 1) TO '{target}'"}],
            }
        )
        with pytest.raises(ValueError, match="got COPY"):
            build_duckdb_source(cfg)
        assert not target.exists()

    def test_incremental_query_may_end_in_a_comment(self) -> None:
        cfg = _make_config(
            source_config={
                "extension": "json",
                "tables": [
                    {
                        "name": "events",
                        "query": (
                            "SELECT * FROM (VALUES (1), (2), (3)) AS t(id); "
                            "-- all of them"
                        ),
                        "cursor_column": "id",
                        "initial_value": 1,
                    }
                ],
            }
        )
        resources = build_duckdb_source(cfg)
        assert sum(b.num_rows for b in resources[0]) == 2


class TestConnect:
    @pytest.mark.parametrize(
        ("limit", "threads"),
        [("64MB", 1), ("128MB", 1), ("256MB", 3), ("512MB", 7), ("2GiB", 32)],
    )
    def test_thread_count_for_a_limit(self, limit: str, threads: int) -> None:
        from dlt_worker.duckdb_source import _threads_for

        con = duckdb.connect()
        con.execute(f"SET memory_limit = '{limit}'")
        con.execute("SET threads = 64")  # as on a 64-core machine
        assert _threads_for(con) == threads
        con.close()

    @pytest.mark.parametrize(
        ("limit", "most"),
        [("64MB", 1), ("128MB", 1), ("256MB", 3), ("512MB", 7), ("2GiB", 32)],
    )
    def test_threads_follow_the_memory_limit(
        self,
        tmp_path: Any,
        monkeypatch: pytest.MonkeyPatch,
        limit: str,
        most: int,
    ) -> None:
        monkeypatch.setattr(config, "PIPELINE_DUCKDB_TEMP_DIR", str(tmp_path))
        monkeypatch.setattr(config, "PIPELINE_DUCKDB_MEMORY_LIMIT", limit)
        cores = (
            duckdb.connect()
            .execute("SELECT current_setting('threads')")
            .fetchall()[0][0]
        )
        con = _connect("threads")
        threads = con.execute("SELECT current_setting('threads')").fetchall()[0][0]
        con.close()
        assert threads == min(most, cores)

    def test_a_tight_limit_spills_instead_of_running_out(
        self, tmp_path: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # With one thread per core this sort fails with Out of Memory at
        # 64MB on any machine with more than a few cores.
        monkeypatch.setattr(config, "PIPELINE_DUCKDB_TEMP_DIR", str(tmp_path))
        monkeypatch.setattr(config, "PIPELINE_DUCKDB_MEMORY_LIMIT", "64MB")
        con = _connect("spill")
        rows = con.execute(
            "SELECT count(*) FROM (SELECT i, md5(i::VARCHAR) AS h, "
            "repeat('x', 50) AS p FROM range(4000000) t(i) ORDER BY h)"
        ).fetchall()
        con.close()
        assert rows == [(4000000,)]

    def test_memory_and_spill_bounds_applied(self, tmp_path: Any) -> None:
        cfg = _make_config()
        old_tmp = config.PIPELINE_DUCKDB_TEMP_DIR
        config.PIPELINE_DUCKDB_TEMP_DIR = str(tmp_path)
        try:
            con = _connect(cfg.id)
            temp_dir = con.execute(
                "SELECT current_setting('temp_directory')"
            ).fetchone()[0]
            assert temp_dir.endswith(f"duckdb-pipeline-{cfg.id}")
            assert temp_dir.startswith(str(tmp_path))
            limit = con.execute("SELECT current_setting('memory_limit')").fetchone()[0]
            assert limit  # bounded, not DuckDB's 80%-of-RAM default
            con.close()
        finally:
            config.PIPELINE_DUCKDB_TEMP_DIR = old_tmp


class TestLockDown:
    """After setup a query reaches the source and remote paths, nothing local
    but its own spill, and cannot change any of that back."""

    @pytest.fixture
    def con(self, tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> Any:
        monkeypatch.setattr(config, "PIPELINE_DUCKDB_TEMP_DIR", str(tmp_path))
        monkeypatch.setattr(config, "PIPELINE_DUCKDB_MEMORY_LIMIT", "64MB")
        c = _connect("lock")
        load_extensions("p", c, ["json"])
        lock_down(c)
        yield c
        c.close()

    @pytest.mark.parametrize(
        "query",
        [
            "SELECT content FROM read_text('/proc/self/environ')",
            "SELECT * FROM read_csv('/etc/passwd')",
            "SELECT * FROM read_blob('/etc/hostname')",
            "SELECT * FROM glob('/*')",
            "SELECT * FROM read_json_auto('/proc/self/status')",
        ],
    )
    def test_local_files_are_out_of_reach(self, con: Any, query: str) -> None:
        with pytest.raises(Exception, match=r"(?i)permission|disabled|access"):
            con.execute(query).fetchall()

    @pytest.mark.parametrize(
        "statement",
        [
            "SET enable_external_access = true",
            "SET allowed_directories = ['/']",
            "SET autoload_known_extensions = true",
            "SET autoinstall_known_extensions = true",
            "SET lock_configuration = false",
            "RESET lock_configuration",
        ],
    )
    def test_a_query_cannot_undo_it(self, con: Any, statement: str) -> None:
        with pytest.raises(Exception, match=r"(?i)lock|external access"):
            con.execute(statement)

    def test_loading_another_extension_is_refused(self, con: Any) -> None:
        with pytest.raises(Exception):  # noqa: B017 - any refusal will do
            con.execute("LOAD spatial")

    def test_the_workers_storage_keys_are_not_in_reach(
        self, tmp_path: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # httpfs copies AWS_* into its settings on LOAD; current_setting()
        # would hand them to a query, and S3 requests would be signed with
        # them. Only meaningful where httpfs is installed (the image, a dev
        # machine that has it); CI's bare wheel has no httpfs to load.
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "worker-key-id")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "worker-secret")
        monkeypatch.setenv("AWS_SESSION_TOKEN", "worker-token")
        monkeypatch.setattr(config, "PIPELINE_DUCKDB_TEMP_DIR", str(tmp_path))
        c = _connect("keys")
        load_extensions("p", c, ["json"])
        loaded = c.execute(
            "SELECT count(*) FROM duckdb_extensions() "
            "WHERE extension_name = 'httpfs' AND loaded"
        ).fetchall()[0][0]
        if not loaded:
            c.close()
            pytest.skip("httpfs is not installed here")
        lock_down(c)
        # Through a cursor, as _stream_batches reads: a session-level SET
        # would leave the global keys there.
        cur = c.cursor()
        for name in (
            "s3_access_key_id",
            "s3_secret_access_key",
            "s3_session_token",
            "s3_region",
        ):
            got = cur.execute(f"SELECT current_setting('{name}')").fetchall()
            assert got == [("",)], name
        c.close()

    def test_secrets_stay_in_the_run_directory(self, con: Any) -> None:
        secret_dir = con.execute(
            "SELECT current_setting('secret_directory')"
        ).fetchall()[0][0]
        temp_dir = con.execute("SELECT current_setting('temp_directory')").fetchall()[
            0
        ][0]
        assert secret_dir.startswith(temp_dir)

    def test_spilling_still_works(self, con: Any) -> None:
        # A 3M-row sort under 64MB has to spill (it fails when the spill
        # directory cannot be created), and its directory stays writable.
        rows = con.execute(
            "SELECT count(*) FROM (SELECT i, md5(i::VARCHAR) AS h "
            "FROM range(3000000) t(i) ORDER BY h)"
        ).fetchall()
        assert rows == [(3000000,)]

    def test_a_built_source_is_locked(self) -> None:
        cfg = _make_config(
            source_config={
                "extension": "json",
                "tables": [
                    {
                        "name": "env",
                        "query": "SELECT content FROM read_text('/proc/self/environ')",
                    }
                ],
            }
        )
        resources = build_duckdb_source(cfg)
        with pytest.raises(Exception, match=r"(?i)permission|disabled"):
            list(resources[0])


class TestSourceTypeDispatch:
    def test_build_source_routes_duckdb(self) -> None:
        from dlt_worker.pipeline_runner import _build_source

        cfg = _make_config()
        resources = _build_source(cfg)
        assert resources[0].name == "t"


class _CountingSource:
    """A connection stand-in whose every cursor sees ``src``: a lazily
    generated Arrow stream that counts how many batches DuckDB has pulled.

    Registered per cursor because a registration is connection-local and
    _stream_batches opens its own cursor — the same per-resource cursor the
    real source uses, so this exercises that path, not the parent's.
    """

    def __init__(self, batches: int, rows_per_batch: int) -> None:
        import duckdb

        self.batches = batches
        self.rows_per_batch = rows_per_batch
        self.pulled = 0
        self._con = duckdb.connect(":memory:")
        # Fixed parallelism: how far DuckDB reads ahead of the consumer
        # scales with its thread count, so the margin below must not
        # depend on the CI machine's core count.
        self._con.execute("SET threads = 2")

    def _reader(self) -> Any:
        import pyarrow as pa

        schema = pa.schema([("id", pa.int64()), ("payload", pa.string())])

        def gen() -> Any:
            for i in range(self.batches):
                self.pulled += 1
                start = i * self.rows_per_batch
                yield pa.record_batch(
                    [
                        pa.array(range(start, start + self.rows_per_batch)),
                        pa.array(["x" * 32] * self.rows_per_batch),
                    ],
                    schema=schema,
                )

        return pa.RecordBatchReader.from_batches(schema, gen())

    def cursor(self) -> Any:
        cur = self._con.cursor()
        cur.register("src", self._reader())
        return cur


class TestStreaming:
    """Batches must leave DuckDB while the source is still being read.

    DuckDB 2.0 regressed the execute()+to_arrow_reader() path into
    materialising the whole result before the first batch (4.4 GB on
    2.0.0 against 143 MB on 1.5.6, 20M rows); peak RSS is what that costs on a box, but RSS is a
    noisy CI signal. What streaming *means* is observable exactly instead:
    when the first batch reaches the consumer, DuckDB has pulled only a
    read-ahead's worth of the source, not all of it. Materialising pulls
    every batch first, so this fails deterministically, without a big
    dataset or a memory threshold.
    """

    BATCHES = 1000
    ROWS = 2048

    def _first_batch_pull_fraction(self, table: dict[str, Any]) -> float:
        from dlt_worker.duckdb_source import _table_resource

        src = _CountingSource(self.BATCHES, self.ROWS)
        resource = _table_resource("stream-test", src, table, self.ROWS)
        it = iter(resource)
        first = next(it)
        pulled_at_first = src.pulled
        rows = first.num_rows + sum(b.num_rows for b in it)
        assert rows == self.BATCHES * self.ROWS  # and it still reads everything
        return pulled_at_first / self.BATCHES

    def test_full_table_streams(self) -> None:
        frac = self._first_batch_pull_fraction(
            {"name": "t", "query": "SELECT * FROM src"}
        )
        assert frac < 0.5, f"first batch arrived after {frac:.0%} of the source"

    def test_incremental_pushdown_streams(self) -> None:
        # The cursor path binds the last value as a parameter — a different
        # code path in DuckDB's relation API, checked separately.
        frac = self._first_batch_pull_fraction(
            {
                "name": "t",
                "query": "SELECT * FROM src",
                "cursor_column": "id",
                "initial_value": -1,
            }
        )
        assert frac < 0.5, f"first batch arrived after {frac:.0%} of the source"
