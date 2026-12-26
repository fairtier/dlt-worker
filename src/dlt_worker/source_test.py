"""Probing a source: "can this thing read my X?", answered before a save.

The Console queues a test, this worker claims it on its next test poll,
opens the source the same way a run would, and reports what it found. The
probe runs HERE rather than in the FairTier API for the reason every part
of the extraction path runs here: this is where the drivers, the baked
DuckDB extensions, the box's own network path and the credentials are. A
test that ran anywhere else would be testing a different thing than the one
that will run at 03:00.

What a probe is allowed to do is deliberately narrow:

* it opens the connection and reads at most one row per table, so a test is
  bounded no matter how large the source is;
* it lands nothing — no dlt pipeline, no Iceberg table, no state;
* it reports per-table lines, because "connected" and "connected, and the
  table you named is there" are different answers and only the second one
  is the question the user asked.

Everything leaving here goes through scrub.scrub_credentials: a driver
error quotes the connection string it failed on, and this text is stored,
shipped and shown.
"""

from __future__ import annotations

import logging
from typing import Any

from dlt_worker import pgurl, scrub
from dlt_worker.api_client import SourceTest, SourceTestReport

logger = logging.getLogger(__name__)

# At most this many tables are probed. A source with 300 tables must not
# turn one button press into 300 queries; the first few answer the question.
MAX_PROBED_TABLES = 10

# The label the duckdb builder's shared validators put in their messages.
# They say "Pipeline <label>: …" because that is what they normally serve;
# a test has no pipeline, so the prefix is stripped back off rather than
# shown to someone who has not saved one yet.
_LABEL = "the source"
_LABEL_PREFIX = f"Pipeline {_LABEL!r}: "


def probe_source(test: SourceTest) -> SourceTestReport:
    """Run one probe and return its report. Never raises."""
    try:
        if test.source_type in ("duckdb", "sql_database"):
            # A run's first check, so a test refuses what a run would.
            from dlt_worker import source_config_check

            source_config_check.check(test.source_type, test.source_config)
        if test.source_type == "duckdb":
            message, details = _probe_duckdb(test)
        elif test.source_type == "sql_database":
            message, details = _probe_sql_database(test)
        elif test.source_type == "rest_api":
            message, details = _probe_rest_api(test)
        else:
            return _failed(
                test, f"testing a {test.source_type!r} source is not supported here"
            )
        return SourceTestReport(
            id=test.id, status="success", message=message, details=details
        )
    except Exception as exc:  # noqa: BLE001 — a probe reports, it does not raise
        # Type and message both, scrubbed: the message is the whole value of
        # a failed test ("Access denied for user 'readonly'"), and losing it
        # would leave the user with "it did not work".
        text = f"{type(exc).__name__}: {exc}".replace(_LABEL_PREFIX, "")
        logger.info(
            "Source test %s failed: %s",
            test.id,
            scrub.scrub_credentials(text, _scrub_set(test)),
        )
        return _failed(test, text)


def _scrub_set(test: SourceTest) -> dict[str, Any]:
    # A rest_api pipeline's origins are addresses, not secrets (see
    # rest_api_config.scrubbable).
    if test.source_type == "rest_api":
        from dlt_worker.rest_api_config import scrubbable

        return scrubbable(test.source_credentials)
    from dlt_worker.credential_binding import without_binding

    return without_binding(test.source_credentials)


def _failed(test: SourceTest, message: str) -> SourceTestReport:
    return SourceTestReport(
        id=test.id,
        status="failed",
        message=scrub.scrub_credentials(message, _scrub_set(test)),
        details=[],
    )


def _probe_duckdb(test: SourceTest) -> tuple[str, list[str]]:
    """Open a duckdb source: LOAD, SECRET, ATTACH, then one row per table.

    The same steps build_duckdb_source takes, in the same order (locking
    the connection down last), so a test that passes and a run that fails
    would be a real bug rather than two different code paths disagreeing.
    """
    from dlt_worker.duckdb_source import (
        _connect,
        _quote_ident,
        _secret_sql,
        _sql_string,
        load_extensions,
        lock_down,
        read_query,
        render_attach,
        source_extensions,
    )

    cfg = test.source_config
    creds = test.source_credentials
    extensions = source_extensions(_LABEL, cfg)
    tables = cfg.get("tables") or []
    if not tables:
        raise ValueError("source_config has no tables to read")

    # Rendered and checked before anything opens, as in build_duckdb_source.
    secret = creds.get("secret")
    secret_sql = _secret_sql(_LABEL, extensions[0], secret) if secret else None
    attach_template = cfg.get("attach")
    rendered = (
        render_attach(
            _LABEL,
            str(attach_template),
            creds.get("attach_params") or {},
            extensions[0],
        )
        if attach_template
        else None
    )

    # A probe gets its own spill directory, keyed by the test id, so it can
    # never share (or wipe) a real pipeline's.
    con = _connect(f"source-test-{test.id}")
    try:
        load_extensions(_LABEL, con, extensions)
        if secret_sql:
            con.execute(secret_sql)
        if rendered is not None:
            con.execute(
                f"ATTACH '{_sql_string(rendered)}' "
                f"AS src (TYPE {extensions[0]}, READ_ONLY)"
            )
        lock_down(con)

        details: list[str] = []
        failures: list[str] = []
        for table in tables[:MAX_PROBED_TABLES]:
            name = str(table.get("name") or "")
            query = table.get("query") or f"SELECT * FROM src.{_quote_ident(name)}"
            try:
                query = read_query(name, str(query))
            except ValueError as exc:
                ok, line = False, str(exc)
            else:
                ok, line = _probe_query(con, name, query)
            details.append(line)
            if not ok:
                failures.append(line)
        if len(tables) > MAX_PROBED_TABLES:
            details.append(
                f"({len(tables) - MAX_PROBED_TABLES} more tables not checked)"
            )
    finally:
        con.close()

    if failures:
        raise ValueError("; ".join(failures))
    return f"Read {len(details)} table(s) with {', '.join(extensions)}", details


def _probe_query(con: Any, name: str, query: str) -> tuple[bool, str]:
    """Read at most one row, and describe what came back.

    One table failing is a detail line, not the end of the probe: "orders is
    there, customers is not" is a better answer than the first error.
    """
    try:
        cur = con.cursor()
        try:
            cur.execute(f"SELECT * FROM (\n{query}\n) AS _probe LIMIT 1")
            columns = [d[0] for d in cur.description or []]
            rows = cur.fetchall()
        finally:
            cur.close()
    except Exception as exc:  # noqa: BLE001 — reported, not raised
        return False, f"{name}: {type(exc).__name__}: {exc}"
    if not rows:
        return True, f"{name}: readable, {len(columns)} columns, no rows yet"
    return True, f"{name}: readable, {len(columns)} columns"


def _probe_sql_database(test: SourceTest) -> tuple[str, list[str]]:
    """Open the PostgreSQL connection and look for the configured tables.

    A wrong password, an unreachable host and a table that does not exist
    are three different answers, and all three used to arrive as one failed
    run hours later.
    """
    from sqlalchemy import create_engine, inspect, text

    connection_string = test.source_credentials.get("connection_string")
    if not connection_string:
        raise ValueError("source_credentials has no connection_string")

    engine = create_engine(pgurl.normalize_pg_connection_string(str(connection_string)))
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
            inspector = inspect(conn)
            # The default schema, as a run reads it: sql_database takes no
            # schema setting (source_config_check refuses one).
            existing = set(inspector.get_table_names()) | set(
                inspector.get_view_names()
            )
    finally:
        engine.dispose()

    # Both shapes the sql_database source accepts: the plain name list and
    # the detailed tables_config the incremental form uses.
    wanted = [str(t) for t in (test.source_config.get("tables") or [])]
    for entry in test.source_config.get("tables_config") or []:
        if isinstance(entry, dict) and entry.get("name"):
            wanted.append(str(entry["name"]))
    details = [
        f"{name}: found" if name in existing else f"{name}: not found"
        for name in wanted[:MAX_PROBED_TABLES]
    ]
    missing = [name for name in wanted if name not in existing]
    if missing:
        raise ValueError(
            "connected, but these tables do not exist: " + ", ".join(missing)
        )
    if not wanted:
        return f"Connected. {len(existing)} tables visible", details
    return f"Connected. All {len(wanted)} configured table(s) found", details


def _probe_rest_api(test: SourceTest) -> tuple[str, list[str]]:
    """Check the config as a run would, then read one page per resource.

    Nothing lands: the resources are iterated outside any dlt pipeline. A
    child resource reads from the one page its parent read. The pipeline's
    write disposition is not part of a test, so only a resource's own merge
    is checked for a primary key here; the save checks the rest.
    """
    from dlt.sources.rest_api import rest_api_source

    from dlt_worker import rest_api_config

    creds = test.source_credentials
    prepared = rest_api_config.prepare(
        test.source_config,
        creds,
        # As a run: the sender attaches the origins the secrets were entered
        # for (for secrets typed into this test, the config's own).
    )
    source = rest_api_source(prepared)  # ty: ignore[invalid-argument-type]
    names = list(source.resources)
    details: list[str] = []
    failures: list[str] = []
    for name in names[:MAX_PROBED_TABLES]:
        try:
            rows = _first_page_rows(source.resources[name])
        except Exception as exc:  # noqa: BLE001 — reported, not raised
            line = f"{name}: {_root_text(exc)}"
            failures.append(line)
        else:
            line = f"{name}: {rows} row(s) read, first page only"
        details.append(line)
    if len(names) > MAX_PROBED_TABLES:
        details.append(f"({len(names) - MAX_PROBED_TABLES} more resources not checked)")
    if failures:
        raise ValueError("; ".join(failures))
    return f"Read the first page of {len(details)} resource(s)", details


def _first_page_rows(resource: Any) -> int:
    """Rows in one page of ``resource``; a child resource reads for the
    parents on its parent's first page."""
    rows = 0
    for item in resource.add_limit(1):
        rows += len(item) if isinstance(item, list) else 1
    return rows


def _root_text(exc: BaseException) -> str:
    """dlt wraps a request's error (ResourceExtractionError around the
    HTTPError); the cause is the part worth reading."""
    seen: set[int] = set()
    current: BaseException = exc
    while current.__cause__ is not None and id(current) not in seen:
        seen.add(id(current))
        current = current.__cause__
    return f"{type(current).__name__}: {current}"
