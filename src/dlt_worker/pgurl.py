"""PostgreSQL URL normalization, shared by the run path and the probe path.

Its own module for the same reason scrub.py is: the source-test probe needs
it, and the probe child has no reason to import dlt (~115 MB) to rewrite a
URL scheme.
"""

from __future__ import annotations

import re
from typing import Any

# The connection fields of a sql_database source_config (workspace-api's
# sqlDatabaseConnection): with host set, the credentials are the password
# alone and the URL is built from these.
CONNECTION_KEYS = ("host", "port", "database", "username", "sslmode")

# workspace-api's sqlDatabaseHostPattern (the published schema's
# source_config.sql_database host pattern; a test holds the two equal): one
# host name or IP address. libpq reads "a,b" as a host list and would send
# the password to b whenever a fails.
HOST_PATTERN = (
    r"^([A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?)"
    r"(\.([A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?))*$"
    r"|^[0-9A-Fa-f:]*:[0-9A-Fa-f:.]*$"
)
# sqlDatabaseNamePattern: database and username without control characters.
NAME_PATTERN = r"^[^\x00-\x1f\x7f]+$"
_HOST = re.compile(HOST_PATTERN)
_NAME = re.compile(NAME_PATTERN)


def normalize_pg_connection_string(connection_string: str) -> str:
    """Map the common PostgreSQL URL schemes onto the installed driver.

    This image deliberately ships psycopg (v3) as its only database driver,
    but SQLAlchemy resolves a plain ``postgresql://`` to psycopg2 and knows
    no ``postgres`` dialect at all — so the natural forms users paste would
    crash at engine creation. Anything that is not a PostgreSQL scheme is
    left untouched (the FairTier API rejects those at save time; a
    self-hoster who installed extra drivers keeps them working).
    """
    scheme, sep, rest = connection_string.partition("://")
    if sep and scheme.lower() in ("postgres", "postgresql"):
        return "postgresql+psycopg://" + rest
    return connection_string


def names_its_connection(source_config: Any) -> bool:
    """Whether a sql_database source_config names its connection (host and
    the rest) rather than leaving all of it to a connection_string credential.
    workspace-api's sqlDatabaseConnection.split."""
    return isinstance(source_config, dict) and any(
        source_config.get(k) not in (None, "") for k in CONNECTION_KEYS
    )


def sql_database_url(source_config: Any, credentials: Any) -> str:
    """The URL a sql_database source connects to, for the installed driver.

    Two forms, never both, as workspace-api accepts them: the config names
    host, port, database, username and sslmode and the credentials hold the
    password alone; or the config names none of them and the credentials
    hold a whole ``connection_string``. A mix is refused rather than guessed
    at, so a repo file that adds a host cannot send a stored connection
    string's password somewhere else, nor take one half from each.
    """
    creds = credentials if isinstance(credentials, dict) else {}
    connection_string = creds.get("connection_string")
    password = creds.get("password")
    if not names_its_connection(source_config):
        if password:
            raise ValueError(
                "sql_database: the credentials are a password alone, but"
                " source_config names no host: set host (and port, database,"
                " username, sslmode) in source_config, or enter a whole"
                " connection_string"
            )
        if not connection_string:
            raise ValueError(
                "sql_database: source_credentials has no connection_string"
                " (or set host in source_config and enter the password alone)"
            )
        return normalize_pg_connection_string(str(connection_string))
    if connection_string:
        raise ValueError(
            "sql_database: source_config names its host, so the credentials"
            " must be the password alone, not a connection_string: enter the"
            " password again in the Console, or drop host, port, database,"
            " username and sslmode from source_config"
        )
    host = source_config.get("host")
    if not isinstance(host, str) or not host:
        raise ValueError(
            "sql_database: host is required with port, database, username or sslmode"
        )
    if not _HOST.fullmatch(host):
        raise ValueError(
            "sql_database: host must be one host name or IP address, without a"
            " port, a path or a second host"
        )
    username = source_config.get("username")
    if not isinstance(username, str) or not username:
        # Without a user, libpq signs in as the worker's OS user.
        raise ValueError("sql_database: username is required with host")
    database = source_config.get("database")
    for field, value in (("username", username), ("database", database)):
        if value is not None and not (
            isinstance(value, str) and _NAME.fullmatch(value)
        ):
            raise ValueError(
                f"sql_database: {field} must be text without control characters"
            )
    if not password:
        raise ValueError("sql_database: source_credentials has no password")
    from sqlalchemy.engine import URL

    port = source_config.get("port")
    sslmode = source_config.get("sslmode")
    url = URL.create(
        "postgresql+psycopg",
        username=username,
        password=str(password),
        host=host,
        port=int(port) if port else None,
        database=database or None,
        query={"sslmode": str(sslmode)} if sslmode else {},
    )
    return url.render_as_string(hide_password=False)
