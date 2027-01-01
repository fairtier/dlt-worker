"""The `duckdb` source type: extract through a DuckDB extension, land via dlt.

DuckDB is the extractor, dlt is the loader. The builder opens an in-memory
DuckDB, LOADs the configured extension (or extensions), optionally ATTACHes
the external system, and
exposes each configured table as a dlt resource that streams Arrow record
batches out of a query — so the existing pipeline machinery (write
dispositions, merge, incremental cursor state, the chunked Iceberg load in
iceberg_stream.py, credential scrubbing) applies unchanged. The extension
only ever reads; landing in the lake is dlt's job.

source_config:
    extension: mysql              # which DuckDB extension to LOAD (required)
    extensions: [gdrive, pdf]     # ...or several, when one extension's reader
                                  # has to run over another's filesystem (a PDF
                                  # in Google Drive). Ordered: the FIRST is the
                                  # primary one — the ATTACH TYPE and the
                                  # default CREATE SECRET type. Set `extension`
                                  # or `extensions`, never both.
    attach: "host={host} user={user} password={password} database=shop"
                                  # ATTACH template (optional; see below)
    tables:
      - name: orders              # destination table (required)
        query: "SELECT * FROM src.orders"   # optional; defaults to
                                            # SELECT * FROM src."<name>"
        cursor_column: updated_at # optional -> incremental loading
        initial_value: null       # optional incremental start
        primary_key: id           # optional -> merge hint

source_credentials:
    attach_params: {host: "...", user: "...", password: "..."}
        # fill the {placeholders} in the attach template; values are part of
        # source_credentials, so pipeline_runner._scrub_credentials keeps
        # them out of every error message and log line
    secret: {type: gsheets, KEY: "VALUE", ...}
        # optional; rendered as CREATE SECRET (TYPE <type>, KEY 'VALUE', ...)
        # for extensions that authenticate via DuckDB secrets instead of an
        # ATTACH string. `type` defaults to the extension name.

When `attach` is present the external system is attached read-only as `src`
(ATTACH '...' AS src (TYPE <extension>, READ_ONLY)); table queries refer to
it as src.<table>. Extensions with no ATTACH concept (table functions like
read_gsheet) omit `attach` and give every table an explicit `query`.

A table's `query` must be one read: a SELECT in any of DuckDB's forms (WITH,
FROM-first, VALUES, TABLE, PIVOT/UNPIVOT, SHOW/DESCRIBE/SUMMARIZE). Anything
else (INSERT, CREATE, COPY, ATTACH, SET, a second statement) is refused
before the connection is even opened; see read_query.

Memory is bounded the way the dbt path bounds it (spill, don't shrink): a
`memory_limit` SET plus a per-pipeline temp directory that is wiped on the
next build, so DuckDB spills to disk instead of growing past the ceiling.
Batches leave DuckDB through an Arrow reader at DATA_WRITER_CHUNK_ROWS
rows, so peak RSS is a function of the chunk size, not the table size.
"""

from __future__ import annotations

import logging
import os
import re
import shutil
import tempfile
from collections.abc import Iterator
from typing import Any

import dlt

from dlt_worker import config
from dlt_worker.api_client import PipelineConfig

logger = logging.getLogger(__name__)

# The extensions baked into the image, mapping name -> DuckDB extension
# repository ("core" or "community"). The Dockerfile prefetches exactly this
# set into DUCKDB_EXTENSION_DIR at build time, keyed to the duckdb wheel's
# own version/platform — the DuckFlight extension image is NOT consumed
# here, its binaries are ABI-locked to a different DuckDB build. This is
# also the parity anchor for the FairTier API's `duckdb` extension
# allowlist (workspace-api pipeline_schema.go) and the drafter's capability
# prompt (workspace-api llm/drafter.go): the three move in the same change.
SUPPORTED_DUCKDB_EXTENSIONS: dict[str, str] = {
    # Databases (ATTACH-style: attach template + tables).
    "mysql": "core",
    "mssql": "community",
    # Document/file readers (table-function style: no attach, query-only —
    # read_pdf/read_pdf_tables, read_html/read_xml/html_extract_tables).
    "pdf": "community",
    "webbed": "community",
    # Google Drive virtual filesystem: gdrive:// paths for the readers,
    # native Sheets via read_csv. Query-only, no attach. It is a filesystem
    # and nothing else, so a PDF *in* Drive needs `pdf` loaded beside it
    # (extensions: [gdrive, pdf]) — DuckDB autoloads no community
    # extension's functions. Auth via secret {PROVIDER: config,
    # REFRESH_TOKEN, CLIENT_ID, CLIENT_SECRET} — the customer's own OAuth
    # client, the google_sheets precedent. Needs duckdb >= 1.5.5.
    "gdrive": "community",
    # Helper: not a source by itself, but the transport for http(s) and
    # object-store paths (read_pdf('https://…') and friends). Autoloading is
    # off (lock_down), so every duckdb source LOADs it next to its own
    # extensions. Also lets a query-only pipeline read remote csv/parquet/json.
    "httpfs": "core",
}

# The remote filesystems a duckdb source may read once the connection is
# locked down: httpfs's schemes and gdrive's. No local path is among them,
# so a query cannot read the worker's files, its /proc or its secrets; only
# the run's own spill directory and the CA bundle httpfs verifies TLS with
# stay reachable.
_REMOTE_PREFIXES = (
    "http://",
    "https://",
    "s3://",
    "s3a://",
    "s3n://",
    "r2://",
    "gcs://",
    "gs://",
    "hf://",
    "gdrive://",
)
_ENV_CREDENTIAL_SETTINGS = (
    "s3_access_key_id",
    "s3_secret_access_key",
    "s3_session_token",
    "s3_region",
)
_CA_BUNDLES = (
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/cert.pem",
)

# An extension name is interpolated into LOAD/ATTACH statements, so it must
# be a bare identifier — everything else is refused before touching SQL.
_IDENT_RE = re.compile(r"^[a-z0-9_]+$")

_PLACEHOLDER_RE = re.compile(r"\{([A-Za-z0-9_]+)\}")

# Fallback batch size when DATA_WRITER_CHUNK_ROWS is configured 0 (which
# disables the parquet row-group bound, not the wish for bounded batches).
_DEFAULT_BATCH_ROWS = 100_000


def _sql_string(value: str) -> str:
    """Escape a value for embedding in a single-quoted SQL string literal."""
    return value.replace("'", "''")


def _quote_ident(name: str) -> str:
    """Double-quote an identifier, escaping embedded quotes."""
    return '"' + name.replace('"', '""') + '"'


# What extract_statements calls a read. PIVOT without an IN list parses as
# MULTI (DuckDB first creates the enum types it pivots on), and so do
# CREATE TABLE ... AS PIVOT and INSERT ... PIVOT: a MULTI passes only if it
# also parses as a subquery, which only a query expression does.
_READ_TYPES = {"SELECT"}
_PIVOT_TYPE = "MULTI"

# A SELECT can still write: DuckDB 2.0 takes COPY, INSERT, UPDATE, DELETE
# (and MERGE) as a CTE, and runs that CTE even when nothing reads it. In the
# parsed tree such a CTE is a *_QUERY_NODE; a read has only SELECT_NODE,
# SET_OPERATION_NODE, CTE_NODE and RECURSIVE_CTE_NODE.
_WRITE_NODE_SUFFIX = "_QUERY_NODE"

# Functions a SELECT can call that write, change engine state, hand out
# secrets, or run SQL from a string the parse check never sees. Tested against
# MySQL 8.4 and SQL Server 2022 attached READ_ONLY as the worker attaches
# them: mssql_scan* committed an INSERT and a CREATE TABLE placed in front of
# its SELECT; mysql_query's preliminary_queries := ['COMMIT', <DDL>] ran the
# DDL; write_blob, write_pdf (and remove_file, move_file) wrote, deleted and
# moved files in the image. The rest write by purpose (the other mssql_* and
# mysql_* entry points, the pdf_* tools that take an output path) or change
# the engine (logging, profiling, grammar, resources, checkpoints).
# Every function the baked extensions add is either here or in
# _EXTENSION_READ_FUNCTIONS: the image build fails on one that is in neither
# (check_extension_functions), so a new extension version is classified
# before it ships rather than read as harmless.
_WRITE_FUNCTIONS = frozenset(
    {
        # mssql
        "mssql_scan",
        "mssql_scan_unsafe",
        "mssql_scan_params",
        "mssql_scan_params_unsafe",
        "mssql_exec",
        "mssql_exec_params",
        "mssql_dml",
        "mssql_catalog_scan",
        "mssql_invalidate_cache",
        "mssql_refresh_cache",
        "mssql_preload_catalog",
        "mssql_azure_auth_test",
        "mssql_kerberos_auth_test",
        "mssql_kerberos_auth_test_secret",
        "mssql_winsspi_auth_test",
        "mssql_winsspi_auth_test_spn",
        # mysql
        "mysql_query",
        "mysql_execute",
        "mysql_configure_pool",
        "mysql_clear_cache",
        "mysql_pin_connection",
        "mysql_close_pinned_connection",
        "mysql_bind_params",
        "mysql_create_params",
        # gdrive: a filesystem, so these reach local files and Drive alike
        "write_blob",
        "remove_file",
        "move_file",
        "gdrive_reset_stats",
        # pdf: everything that takes an output path
        "write_pdf",
        "to_pdf",
        "pdf_rewrite",
        "pdf_merge",
        "pdf_ocr",
        "pdf_pages",
        "pdf_redact",
        "pdf_redact_lateral",
        "pdf_render",
        "pdf_sign",
        "pdf_split",
        "pdf_stamp",
        "pdf_fill_form",
        # webbed
        "xml_oom_selftest",
        # core: SQL from a string, engine state, secrets
        "query",
        "json_execute_serialized_sql",
        "enable_logging",
        "disable_logging",
        "truncate_duckdb_logs",
        "enable_profiling",
        "disable_profiling",
        "add_grammar_extension",
        "remove_grammar_extension",
        "create_external_resource",
        "register_external_resource",
        "register_external_resource_type",
        "deregister_external_resource",
        "destroy_external_resource",
        "checkpoint",
        "force_checkpoint",
        "duckdb_secrets",
        "which_secret",
    }
)

# What the baked extensions add that only reads (see _WRITE_FUNCTIONS).
_EXTENSION_READ_FUNCTIONS = frozenset(
    {
        # gdrive
        "read_gdrive_files",
        "search_gdrive",
        "read_sheet_range",
        "gdrive_changes",
        "gdrive_drives",
        "gdrive_permissions",
        "gdrive_versions",
        "gdrive_stats",
        "gdrive_version",
        "file_size",
        # pdf
        "read_pdf",
        "read_pdf_elements",
        "read_pdf_words",
        "pdf_info",
        "pdf_objects",
        "pdf_text",
        "pdf_check",
        "pdf_to_text",
        "poppler_version",
        "ocr_image",
        "image_barcodes",
        # mssql
        "mssql_version",
        "mssql_pool_stats",
        # webbed
        "read_html",
        "read_html_blocks",
        "read_html_objects",
        "read_xml",
        "read_xml_objects",
        "parse_html",
        "parse_html_blocks",
        "parse_html_objects",
        "parse_xml",
        "parse_xml_objects",
        "html_escape",
        "html_unescape",
        "html_extract_images",
        "html_extract_links",
        "html_extract_table_rows",
        "html_extract_tables",
        "html_extract_tables_json",
        "html_extract_text",
        "html_to_duck_blocks",
        "duck_blocks_to_html",
        "json_to_xml",
        "to_xml",
        "xml",
        "xml_add_namespace_declarations",
        "xml_common_namespaces",
        "xml_detect_prefixes",
        "xml_extract_all_text",
        "xml_extract_attributes",
        "xml_extract_cdata",
        "xml_extract_comments",
        "xml_extract_elements",
        "xml_extract_elements_string",
        "xml_extract_text",
        "xml_extract_text_each",
        "xml_find_undefined_prefixes",
        "xml_libxml2_version",
        "xml_lookup_namespace",
        "xml_minify",
        "xml_mock_namespaces",
        "xml_namespaces",
        "xml_pretty_print",
        "xml_stats",
        "xml_to_json",
        "xml_valid",
        "xml_validate_schema",
        "xml_well_formed",
        "xml_wrap_fragment",
    }
)


def check_extension_functions(extension_directory: str) -> list[str]:
    """Functions the baked extensions add that are in neither
    _WRITE_FUNCTIONS nor _EXTENSION_READ_FUNCTIONS; the image build fails
    unless this is empty."""
    import duckdb

    def names(con: Any) -> set[str]:
        rows = con.sql("SELECT DISTINCT function_name FROM duckdb_functions()")
        return {row[0] for row in rows.fetchall()}

    core = names(duckdb.connect())
    con = duckdb.connect(config={"extension_directory": extension_directory})
    for name in SUPPORTED_DUCKDB_EXTENSIONS:
        con.execute(f"LOAD {name}")
    added = names(con) - core
    return sorted(added - _WRITE_FUNCTIONS - _EXTENSION_READ_FUNCTIONS)


def check_lock_down(extension_directory: str) -> list[str]:
    """What a locked connection with every baked extension loaded still
    exposes to a query, seen through a cursor as the extraction reads; the
    image build fails unless this is empty. Run with a canary in AWS_* so
    the httpfs key check means something; CI's bare wheel has no httpfs."""
    problems: list[str] = []
    old_dir, old_tmp = config.DUCKDB_EXTENSION_DIR, config.PIPELINE_DUCKDB_TEMP_DIR
    config.DUCKDB_EXTENSION_DIR = extension_directory
    config.PIPELINE_DUCKDB_TEMP_DIR = tempfile.mkdtemp()
    try:
        con = _connect("lock-check")
        load_extensions("lock-check", con, list(SUPPORTED_DUCKDB_EXTENSIONS))
        lock_down(con)
        cur = con.cursor()
        for name in _ENV_CREDENTIAL_SETTINGS:
            if cur.execute(f"SELECT current_setting('{name}')").fetchall() != [("",)]:
                problems.append(f"{name} is set on a cursor after lock_down")
        try:
            cur.execute("SELECT * FROM read_text('/proc/self/environ')").fetchall()
            problems.append("/proc/self/environ is readable after lock_down")
        except Exception:  # noqa: BLE001, S110 - refused is the expected outcome
            pass
        con.close()
    finally:
        shutil.rmtree(config.PIPELINE_DUCKDB_TEMP_DIR, ignore_errors=True)
        config.DUCKDB_EXTENSION_DIR = old_dir
        config.PIPELINE_DUCKDB_TEMP_DIR = old_tmp
    return problems


# A MULTI (PIVOT without IN) cannot be serialized, and DuckDB runs the
# statements it creates for the pivot's enum before anything binds the
# query, so a writing CTE in one runs even nested in a subquery. Its tokens
# are checked instead: conservative, as an unquoted column named like one of
# these is refused too.
_WRITE_KEYWORDS = frozenset(
    {
        "ALTER",
        "ATTACH",
        "CALL",
        "CHECKPOINT",
        "COPY",
        "CREATE",
        "DELETE",
        "DETACH",
        "DROP",
        "EXPORT",
        "IMPORT",
        "INSERT",
        "INSTALL",
        "LOAD",
        "MERGE",
        "PRAGMA",
        "SET",
        "UPDATE",
        "VACUUM",
    }
)


def read_query(where: str, query: str) -> str:
    """Check that `query` is exactly one read, and return it ready to run.

    DuckDB's own parser decides, not a keyword match, so CTEs, VALUES,
    PIVOT, FROM-first syntax and comments anywhere are judged the way the
    engine will run them. Nothing executes: extract_statements only parses.
    The result has its trailing semicolons and comments removed, so it can
    be nested in a subquery (the incremental path does).

    Raises ValueError, prefixed with `where` (which pipeline and table), for
    a query that does not parse, is empty, holds more than one statement,
    or is not a read.
    """
    import duckdb

    try:
        statements = duckdb.extract_statements(query)
    except duckdb.Error as exc:
        raise ValueError(
            f"{where}: query does not parse: {str(exc).splitlines()[0]}"
        ) from exc
    if not statements:
        raise ValueError(f"{where}: query is empty")
    if len(statements) > 1:
        kinds = ", ".join(st.type.name for st in statements)
        raise ValueError(
            f"{where}: query must be one statement, a read; it has "
            f"{len(statements)} ({kinds}). Nothing was run."
        )
    statement = statements[0]
    text = _strip_trailing(statement.query)
    kind = statement.type.name
    if kind == _PIVOT_TYPE:
        try:
            wrapped = duckdb.extract_statements(f"SELECT * FROM (\n{text}\n)")
        except duckdb.Error:
            wrapped = []
        if len(wrapped) == 1:
            keyword = _write_keyword(text)
            if keyword is None:
                return text
            if keyword.endswith("()"):
                raise ValueError(_function_refusal(where, keyword))
            raise ValueError(
                f"{where}: a PIVOT query may not contain {keyword} (if it is a "
                "column name, double-quote it). Nothing was run."
            )
    elif kind in _READ_TYPES:
        node = _write_node(text)
        if node is None:
            return text
        if node.endswith("()"):
            raise ValueError(_function_refusal(where, node))
        raise ValueError(
            f"{where}: query must only read, but it holds {node} (a WITH "
            "clause that writes runs even when nothing reads it). Nothing "
            "was run."
        )
    got = "a statement that is not a query" if kind == _PIVOT_TYPE else kind
    raise ValueError(
        f"{where}: query must be a read (SELECT, WITH, FROM, VALUES, PIVOT, "
        f"...); got {got}. Nothing was run."
    )


def _write_node(query: str) -> str | None:
    """What in `query` writes: the statement of a writing query node
    ("COPY", "INSERT", ...) or a refused function ("mssql_scan()"), or
    None. Parses only: json_serialize_sql executes nothing. A SELECT it
    cannot serialize falls back to the token check."""
    import json

    import duckdb

    con = duckdb.connect()
    try:
        row = con.execute("SELECT json_serialize_sql(?)", [query]).fetchone()
    finally:
        con.close()
    tree = json.loads(row[0]) if row else {"error": True}
    if tree.get("error"):
        return _write_keyword(query)
    stack: list[Any] = [tree]
    while stack:
        item = stack.pop()
        if isinstance(item, dict):
            kind = item.get("type")
            if isinstance(kind, str) and kind.endswith(_WRITE_NODE_SUFFIX):
                return kind.removesuffix(_WRITE_NODE_SUFFIX).replace("_", " ")
            name = item.get("function_name")
            if isinstance(name, str) and name.lower() in _WRITE_FUNCTIONS:
                return f"{name.lower()}()"
            stack.extend(item.values())
        elif isinstance(item, list):
            stack.extend(item)
    return None


def _write_keyword(query: str) -> str | None:
    """The first keyword token in `query` that only a write or a change of
    engine state uses, or a name of a refused function ("mssql_scan()"),
    or None. Strings and comments are separate tokens, so they never
    match."""
    import duckdb

    tokens = duckdb.tokenize(query)
    for i, (offset, kind) in enumerate(tokens):
        if kind not in (duckdb.token_type.keyword, duckdb.token_type.identifier):
            continue
        start = offset + 1 if query[offset] == '"' else offset
        end = start
        while end < len(query) and (query[end].isalnum() or query[end] == "_"):
            end += 1
        word = query[start:end]
        if kind == duckdb.token_type.keyword and word.upper() in _WRITE_KEYWORDS:
            return word.upper()
        if word.lower() in _WRITE_FUNCTIONS and _next_code_is(tokens, i, query, "("):
            return f"{word.lower()}()"
    return None


def _next_code_is(tokens: list[Any], i: int, query: str, text: str) -> bool:
    """Whether the token after tokens[i], comments skipped, is `text`."""
    import duckdb

    for offset, kind in tokens[i + 1 :]:
        if kind != duckdb.token_type.comment:
            return query[offset:].startswith(text)
    return False


def _function_refusal(where: str, function: str) -> str:
    return (
        f"{where}: query may not call {function}: it can write through the "
        "source or to files even on a read-only connection, or run SQL this "
        "check never sees. Read the source's tables as src.<table>, or "
        "with the extension's own readers. Nothing was run."
    )


def _strip_trailing(query: str) -> str:
    """Drop trailing semicolons and comments, using DuckDB's tokenizer so a
    ';' inside a string or a comment is never mistaken for one."""
    import duckdb

    text = query
    while True:
        tokens = duckdb.tokenize(text)
        while tokens and tokens[-1][1] == duckdb.token_type.comment:
            text = text[: tokens[-1][0]]
            tokens = tokens[:-1]
        if (
            tokens
            and tokens[-1][1] == duckdb.token_type.operator
            and text[tokens[-1][0] :].strip() == ";"
        ):
            text = text[: tokens[-1][0]]
            continue
        return text.rstrip()


def source_extensions(pipeline_name: str, src_cfg: dict[str, Any]) -> list[str]:
    """The extensions this pipeline LOADs, in order; the first is primary.

    A pipeline used to load exactly one, which made a whole shape
    unreachable: DuckDB does not autoload a *community* extension's
    functions, so with only ``gdrive`` loaded ``read_pdf`` does not exist and
    a PDF in Google Drive — the headline of the gdrive work — could be saved
    and never run. Measured against duckdb 1.5.5: with ``gdrive`` and ``pdf``
    both loaded, ``read_pdf('gdrive://id:…')`` reaches the gdrive filesystem
    (it asks for the secret) where ``pdf`` alone reports "No such file or
    directory". Core extensions are the exception that hid this — httpfs
    autoloads, so a PDF at an http(s) URL always worked. Since 0.24.3 nothing
    autoloads (lock_down); load_extensions LOADs httpfs for every source.

    Ordered rather than a set because the primary extension is what ATTACH
    names as its TYPE and what a CREATE SECRET defaults its type to.
    """
    single = src_cfg.get("extension")
    many = src_cfg.get("extensions")
    if single and many:
        raise ValueError(
            f"Pipeline {pipeline_name!r}: source_config sets both 'extension' "
            "and 'extensions'; use one of them"
        )
    if many is not None and not isinstance(many, list):
        raise ValueError(
            f"Pipeline {pipeline_name!r}: source_config 'extensions' must be a list"
        )
    names = [str(n) for n in (many or ([single] if single else []))]
    if not names:
        raise ValueError(
            f"Pipeline {pipeline_name!r}: source_config missing required 'extension'"
        )
    ordered: list[str] = []
    for name in names:
        if not _IDENT_RE.match(name):
            raise ValueError(
                f"Pipeline {pipeline_name!r}: invalid extension name {name!r}"
            )
        # A repeated LOAD is harmless, but the list is also what error
        # messages name — say each extension once.
        if name not in ordered:
            ordered.append(name)
    return ordered


# Secret and connection-string parameters can name a file the extension
# opens itself, natively and before lock_down. Two checks, both before
# anything connects:
#
# 1. The options known to read a local file or to start Kerberos (which reads
#    its own config and keytab) are refused by key name. Every "=" is taken
#    as the end of a key, read back to the dialect's separator, on the raw and
#    the percent-decoded string, so no quoting, brace, URI or encoding the
#    extension allows hides one; a stray "=" in a value can only refuse more: mysql's ssl_* and socket, mssql's krb5_*, keytab and
#    credcache files, authenticator and integrated / trusted Windows auth.
#    mysql's ssl_ca may name the system CA bundle and nothing else.
# 2. Any other parameter whose value is a local path is refused too, except
#    opaque credentials (a password may start with "/"), so an option a later
#    extension adds is covered without a name.
_FILE_OPTION_RE = re.compile(
    r"krb5|keytab|credcache|authenticator|trusted[\s_-]*connection"
    r"|integrated[\s_-]*security|ssl[\s_-]*(?:ca|capath|cert|key|crl)|socket",
    re.IGNORECASE,
)
_AUTH_SWITCH_RE = re.compile(
    r"trusted[\s_-]*connection|integrated[\s_-]*security", re.IGNORECASE
)
_OFF_VALUES = frozenset({"false", "no", "0"})
_OPAQUE_KEYS = frozenset(
    {
        "password",
        "passwd",
        "pwd",
        "secret",
        "token",
        "key_id",
        "client_id",
        "user",
        "username",
        "uid",
        "user_id",
    }
)
_OPAQUE_SUFFIXES = ("_password", "_secret", "_token", "_key_id")
# key=value pairs in a mysql (space-separated) or mssql (;-separated)
# connection string, for check 2 only: check 1 does not depend on parsing.
_CONN_PAIR_RE = re.compile(
    r"""([A-Za-z][A-Za-z0-9_ ]*?)\s*=\s*('[^']*'|"[^"]*"|\{[^}]*\}|[^;\s&]*)"""
)
_SCHEME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*://")


def _opaque(key: str) -> bool:
    name = key.strip().lower().replace(" ", "_")
    return name in _OPAQUE_KEYS or name.endswith(_OPAQUE_SUFFIXES)


def _local_path(value: str) -> bool:
    """True for a value an extension would open on the worker's disk."""
    v = value.strip().strip("'\"{}")
    if v.lower().startswith("file:"):
        return True
    if not v or _SCHEME_RE.match(v):
        return False
    parts = v.replace("\\", "/").split("/")
    # Absolute, home-relative, or a path segment . or .. (walking out of the
    # working directory /app, where a plain relative name finds nothing).
    return v.startswith(("/", "~")) or "." in parts[:1] or ".." in parts


def _option_pairs(text: str, dialect: str) -> list[tuple[str, str]]:
    """(key, value) for every = in a connection string, the key read back to
    the dialect's separator: whitespace for mysql, ; ? & for mssql (whose keys
    may hold spaces). Generous on purpose: a value holding = yields an extra
    pair, which can only refuse more, while every key the extension reads is
    a suffix-free match of one of these."""
    key_stops = " \t\r\n=;?&" if dialect == "mysql" else "=;?&"
    value_stops = " \t\r\n" if dialect == "mysql" else ";&"
    pairs = []
    for match in re.finditer("=", text):
        i = match.start()
        start = max(text.rfind(c, 0, i) for c in key_stops) + 1
        end = min(
            (j for j in (text.find(c, i + 1) for c in value_stops) if j >= 0),
            default=len(text),
        )
        key = text[start:i].strip().strip("\"'{}")
        pairs.append((key, text[i + 1 : end].strip().strip("\"'{}")))
    return pairs


def _refuse_file_option(pipeline_name: str, where: str, key: str, value: str) -> None:
    match = _FILE_OPTION_RE.search(key)
    if not match:
        return
    name = key.strip().lower()
    if name == "ssl_ca" and value in _CA_BUNDLES:
        return
    if _AUTH_SWITCH_RE.fullmatch(name) and value.strip().lower() in _OFF_VALUES:
        return
    raise ValueError(
        f"Pipeline {pipeline_name!r}: {where} uses {match.group(0).lower()!r}, "
        "which reads a file on the worker or starts Kerberos. Only ssl_ca "
        "naming the system CA bundle is allowed. Nothing was run."
    )


def _refuse_file_options(
    pipeline_name: str, where: str, text: str, dialect: str = ""
) -> None:
    """Check 1 on a connection string, raw and percent-decoded; both dialects
    when the extension is not known."""
    from urllib.parse import unquote

    dialects = [dialect] if dialect in ("mysql", "mssql") else ["mysql", "mssql"]
    for candidate in {text, unquote(text)}:
        for d in dialects:
            for key, value in _option_pairs(candidate, d):
                _refuse_file_option(pipeline_name, where, key, value)


def _refuse_local_paths(
    pipeline_name: str, where: str, pairs: list[tuple[str, str]]
) -> None:
    """Check 2."""
    for key, value in pairs:
        if _opaque(key) or not _local_path(value):
            continue
        if value.strip().strip("'\"{}") in _CA_BUNDLES:
            continue
        # The key only: the value may be a credential.
        raise ValueError(
            f"Pipeline {pipeline_name!r}: {where} {key.strip()!r} names a file on "
            "the worker; only the system CA bundle may be named. Nothing was run."
        )


def render_attach(
    pipeline_name: str, template: str, params: dict[str, Any], extension: str = ""
) -> str:
    """Fill {placeholder}s in the attach template from attach_params.

    Missing keys are reported by name only — never echo values, the
    template with placeholders filled is a credential.
    """
    missing = sorted(
        {m.group(1) for m in _PLACEHOLDER_RE.finditer(template)} - set(params)
    )
    if missing:
        raise ValueError(
            f"Pipeline {pipeline_name!r}: source_credentials attach_params "
            f"missing required {', '.join(repr(m) for m in missing)}"
        )
    rendered = _PLACEHOLDER_RE.sub(lambda m: str(params[m.group(1)]), template)
    _refuse_file_options(pipeline_name, "the attach string", rendered, extension)
    _refuse_local_paths(
        pipeline_name,
        "attach parameter",
        [(m.group(1), m.group(2)) for m in _CONN_PAIR_RE.finditer(rendered)],
    )
    return rendered


def _secret_sql(pipeline_name: str, extension: str, secret: dict[str, Any]) -> str:
    """Render source_credentials.secret as a CREATE SECRET statement."""
    secret_type = str(secret.get("type") or extension)
    if not _IDENT_RE.match(secret_type):
        raise ValueError(
            f"Pipeline {pipeline_name!r}: invalid secret type {secret_type!r}"
        )
    pairs = []
    for key, value in secret.items():
        if key == "type":
            continue
        if not _IDENT_RE.match(str(key).lower()):
            raise ValueError(f"Pipeline {pipeline_name!r}: invalid secret key {key!r}")
        pairs.append(f"{key} '{_sql_string(str(value))}'")
    for key, value in secret.items():
        if key == "type" or _opaque(str(key)):
            continue
        _refuse_file_option(
            pipeline_name, f"secret parameter {str(key)!r}", str(key), str(value)
        )
    _refuse_local_paths(
        pipeline_name,
        "secret parameter",
        [(str(k), str(v)) for k, v in secret.items() if k != "type"],
    )
    clauses = ", ".join([f"TYPE {secret_type}"] + pairs)
    return f"CREATE OR REPLACE SECRET pipeline_secret ({clauses})"


def _spill_dir(pipeline_id: str) -> str:
    """Per-pipeline DuckDB spill directory, wiped on every build.

    DuckDB removes its temp files on a clean close, but a SIGKILLed run
    child cannot — wiping at the next build keeps a long-lived worker pod
    from accumulating orphaned spill.
    """
    base = config.PIPELINE_DUCKDB_TEMP_DIR or tempfile.gettempdir()
    path = os.path.join(base, f"duckdb-pipeline-{pipeline_id}")
    shutil.rmtree(path, ignore_errors=True)
    os.makedirs(path, exist_ok=True)
    return path


def _connect(pipeline_id: str) -> Any:
    """Open a bounded in-memory DuckDB for one extraction.

    Takes the id rather than the config because the source-test probe opens
    the same bounded connection with no pipeline behind it.
    """
    import duckdb

    spill = _spill_dir(pipeline_id)
    # Extensions are loaded by name only (load_extensions): nothing installs
    # or loads itself because a query called it. Persistent secrets live in
    # the run's own (empty, wiped) spill directory rather than the worker's
    # ~/.duckdb: the mysql scanner looks the secret storage up on ATTACH and
    # fails without one (allow_persistent_secrets=false breaks it), and
    # after lock_down the default directory is unreadable anyway.
    ddb_config: dict[str, Any] = {
        "autoinstall_known_extensions": False,
        "autoload_known_extensions": False,
        "secret_directory": os.path.join(spill, "secrets"),
    }
    if config.DUCKDB_EXTENSION_DIR:
        ddb_config["extension_directory"] = config.DUCKDB_EXTENSION_DIR
    con = duckdb.connect(":memory:", config=ddb_config)
    if config.PIPELINE_DUCKDB_MEMORY_LIMIT:
        con.execute(
            f"SET memory_limit = '{_sql_string(config.PIPELINE_DUCKDB_MEMORY_LIMIT)}'"
        )
    con.execute(f"SET temp_directory = '{_sql_string(spill)}'")
    if config.PIPELINE_DUCKDB_MAX_TEMP_SIZE:
        con.execute(
            "SET max_temp_directory_size = "
            f"'{_sql_string(config.PIPELINE_DUCKDB_MAX_TEMP_SIZE)}'"
        )
    con.execute(f"SET threads = {_threads_for(con)}")
    return con


# Memory a DuckDB thread needs for a spilling operator to spill rather than
# fail: each thread pins its own buffers, so a tight memory_limit with one
# thread per core runs out before anything is written to disk. Measured on
# duckdb 2.0.1 with an ORDER BY over 4M rows: 64MB fails from 4 threads,
# 128MB from 8, i.e. at about 32MiB a thread; twice that leaves room for
# wider rows and a second operator.
_BYTES_PER_THREAD = 64 * 1024 * 1024
_SIZE_UNITS = {
    "bytes": 1,
    "KiB": 1024,
    "MiB": 1024**2,
    "GiB": 1024**3,
    "TiB": 1024**4,
    "PiB": 1024**5,
}


def _threads_for(con: Any) -> int:
    """Threads for the memory limit in force: one per _BYTES_PER_THREAD, at
    least one, at most what DuckDB found (its default is one per core the
    process may use)."""
    limit = str(con.execute("SELECT current_setting('memory_limit')").fetchall()[0][0])
    cores = int(con.execute("SELECT current_setting('threads')").fetchall()[0][0])
    match = re.fullmatch(r"([0-9.]+)\s*([A-Za-z]+)", limit.strip())
    if not match or match.group(2) not in _SIZE_UNITS:
        return cores
    limit_bytes = float(match.group(1)) * _SIZE_UNITS[match.group(2)]
    return max(1, min(cores, int(limit_bytes // _BYTES_PER_THREAD)))


def load_extensions(label: str, con: Any, extensions: list[str]) -> None:
    """LOAD a source's extensions, plus httpfs when it is installed.

    Only the baked set (SUPPORTED_DUCKDB_EXTENSIONS) and what is statically
    linked into the duckdb wheel (json, parquet, icu, ...) may be named:
    autoinstall is off, and an extension nobody classified could add
    functions read_query does not know to refuse.
    """
    rows = con.execute(
        "SELECT extension_name, install_mode = 'STATICALLY_LINKED', installed "
        "FROM duckdb_extensions()"
    ).fetchall()
    builtin = {name for name, static, _ in rows if static}
    installed = {name for name, _, inst in rows if inst}
    for name in extensions:
        if name not in SUPPORTED_DUCKDB_EXTENSIONS and name not in builtin:
            raise ValueError(
                f"Pipeline {label!r}: DuckDB extension {name!r} is not one this "
                "worker ships; supported: "
                + ", ".join(sorted(SUPPORTED_DUCKDB_EXTENSIONS))
                + ". Nothing was run."
            )
    wanted = [n for n in extensions if n not in builtin]
    # The image always bakes httpfs; a dev checkout without it simply has no
    # remote reads.
    if "httpfs" in installed:
        wanted.append("httpfs")
    for name in dict.fromkeys(wanted):
        try:
            con.execute(f"LOAD {name}")
        except Exception as exc:
            raise ValueError(
                f"Pipeline {label!r}: failed to load DuckDB extension {name!r}: {exc}"
            ) from exc


def lock_down(con: Any) -> None:
    """Close the connection to everything but the source and remote paths.

    Runs after LOAD, SECRET and ATTACH and before any user query: local file
    access is limited to the run's spill directory (and the CA bundle httpfs
    needs), external access can no longer be widened, and the configuration
    is locked so a query cannot undo any of it — not the extension settings
    from _connect either. A query can then read the attached source and
    remote paths, never the worker's own files or environment
    (/proc/self/environ).
    """
    # GLOBAL, not session: every extraction reads through con.cursor(), and
    # a cursor starts from the global values. (If the chart ever sets
    # MYSQL_PWD, AZURE_* or GOOGLE_APPLICATION_CREDENTIALS, the mysql,
    # mssql and gdrive extensions read those the same way.)
    # httpfs copies the worker's own AWS_* environment (its lakehouse
    # storage keys) into these settings when it loads. A query could read
    # them with current_setting(), and httpfs signs any S3, R2 or GCS request
    # whose secret names no key with them, with no secret at all as well.
    # Cleared, an object-store read carries only the keys its own secret
    # names; after lock_configuration they stay cleared. (They are not in
    # duckdb_settings(), hence the extension check.)
    httpfs_loaded = con.execute(
        "SELECT count(*) FROM duckdb_extensions() "
        "WHERE extension_name = 'httpfs' AND loaded"
    ).fetchall()[0][0]
    if httpfs_loaded:
        for name in _ENV_CREDENTIAL_SETTINGS:
            con.execute(f"SET GLOBAL {name} = ''")
    spill = con.execute("SELECT current_setting('temp_directory')").fetchall()[0][0]
    con.execute("SET allowed_directories = ?", [[spill, *_REMOTE_PREFIXES]])
    con.execute(
        "SET allowed_paths = ?", [[p for p in _CA_BUNDLES if os.path.exists(p)]]
    )
    con.execute("SET enable_external_access = false")
    con.execute("SET lock_configuration = true")


def _stream_batches(
    con: Any, query: str, params: list[Any], batch_rows: int
) -> Iterator[Any]:
    """Execute a query on its own cursor and yield Arrow record batches.

    A cursor per resource: dlt may pull resources from worker threads, and
    a duckdb cursor is a connection clone that is safe to drive
    independently of its siblings.

    The reader comes from a relation (``cur.sql(...)``), not from
    ``cur.execute(...)`` + ``cur.to_arrow_reader()``: on DuckDB 2.0 the
    latter materialises the WHOLE result before the first batch (on 2.0.1,
    20M synthetic rows, a 512MB memory_limit, this function's own cursor
    and bound parameters: 1,709 MB peak RSS against 173 MB through the
    relation), while a relation's reader streams. On 1.5.x the relation
    path is the one that doesn't stream (16.5 GB on 1.5.6 in the same
    probe), which is why pyproject pins duckdb to 2.x together with this. test_duckdb_source.TestStreaming fails if batches stop arriving
    before the source is drained.
    """
    cur = con.cursor()
    try:
        reader = cur.sql(query, params=params or None).to_arrow_reader(batch_rows)
        while True:
            try:
                batch = reader.read_next_batch()
            except StopIteration:
                break
            if batch.num_rows:
                yield batch
    finally:
        cur.close()


def _table_resource(
    pipeline_name: str, con: Any, table: dict[str, Any], batch_rows: int
) -> Any:
    name = table.get("name")
    if not name:
        raise ValueError(
            f"Pipeline {pipeline_name!r}: tables entry missing required 'name'"
        )
    base_query = read_query(
        f"Pipeline {pipeline_name!r}: table {name!r}",
        str(table.get("query") or f"SELECT * FROM src.{_quote_ident(name)}"),
    )
    # Always run nested: DuckDB's binder refuses a writing WITH clause below
    # the top level, a second guard behind read_query's. Newlines: a query
    # may end in a -- comment.
    nested = f"SELECT * FROM (\n{base_query}\n) AS _q"
    cursor_column = table.get("cursor_column")

    hints: dict[str, Any] = {"name": name}
    if table.get("primary_key"):
        hints["primary_key"] = table["primary_key"]

    if cursor_column:
        if not _IDENT_RE.match(str(cursor_column).lower()):
            raise ValueError(
                f"Pipeline {pipeline_name!r}: invalid cursor_column "
                f"{cursor_column!r} for table {name!r}"
            )

        initial_value = table.get("initial_value")

        # The call in the default is dlt's API, not an oversight (B008): dlt
        # reads the cursor off the signature to wire up incremental state, so
        # it cannot move into the body.
        def read(
            incremental: Any = dlt.sources.incremental(  # noqa: B008
                cursor_path=str(cursor_column),
                initial_value=initial_value,
            ),
        ) -> Iterator[Any]:
            # Push the cursor down into the query so the source only sends
            # new rows; dlt's own incremental filter stays as the state
            # keeper and the exact boundary arbiter.
            query, params = nested, []
            last = incremental.last_value if incremental else None
            if last is not None:
                query = f"{nested} WHERE {_quote_ident(str(cursor_column))} > ?"
                params = [last]
            yield from _stream_batches(con, query, params, batch_rows)

    else:

        def read() -> Iterator[Any]:
            yield from _stream_batches(con, nested, [], batch_rows)

    return dlt.resource(read, **hints)


def build_duckdb_source(cfg: PipelineConfig) -> Any:
    """Build the list of dlt resources for a `duckdb` pipeline."""
    src_cfg = cfg.source_config

    extensions = source_extensions(cfg.name, src_cfg)
    # The one ATTACH names as its TYPE, and the default type of a secret.
    extension = extensions[0]
    tables = src_cfg.get("tables")
    if not tables:
        raise ValueError(
            f"Pipeline {cfg.name!r}: source_config missing required 'tables'"
        )

    attach_template = src_cfg.get("attach")
    if not attach_template:
        for table in tables:
            if not table.get("query"):
                raise ValueError(
                    f"Pipeline {cfg.name!r}: table "
                    f"{table.get('name')!r} needs an explicit 'query' when "
                    "source_config has no 'attach'"
                )

    # Every table's query is checked before anything opens or runs: a
    # refused query must not have loaded an extension or attached anything.
    for table in tables:
        if table.get("query"):
            read_query(
                f"Pipeline {cfg.name!r}: table {table.get('name')!r}",
                str(table["query"]),
            )

    # Secret and attach string are rendered, and their parameters checked,
    # before anything opens: an extension reads a file named there natively.
    secret_sql = None
    secret = cfg.source_credentials.get("secret")
    if secret:
        if not isinstance(secret, dict):
            raise ValueError(
                f"Pipeline {cfg.name!r}: source_credentials 'secret' must be an object"
            )
        secret_sql = _secret_sql(cfg.name, str(extension), secret)
    rendered = None
    if attach_template:
        attach_params = cfg.source_credentials.get("attach_params") or {}
        if not isinstance(attach_params, dict):
            raise ValueError(
                f"Pipeline {cfg.name!r}: source_credentials 'attach_params' "
                "must be an object"
            )
        rendered = render_attach(
            cfg.name, str(attach_template), attach_params, str(extension)
        )

    con = _connect(cfg.id)
    load_extensions(cfg.name, con, extensions)
    if secret_sql:
        con.execute(secret_sql)
    if rendered is not None:
        con.execute(
            f"ATTACH '{_sql_string(rendered)}' AS src (TYPE {extension}, READ_ONLY)"
        )

    lock_down(con)

    batch_rows = config.DATA_WRITER_CHUNK_ROWS or _DEFAULT_BATCH_ROWS
    return [_table_resource(cfg.name, con, table, batch_rows) for table in tables]
