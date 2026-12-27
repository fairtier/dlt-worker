"""A filesystem, duckdb or sql_database credential goes only where it was saved for.

Source credentials are write-only: the Console never shows them again, and a
pipeline edit that leaves them blank keeps the stored ones. workspace-api
therefore refuses an edit that keeps them while changing where they would be
sent (``checkStoredCredentialReuse`` there). A definition can also arrive by a
push to the box's ``pipelines`` repo, which the worker reads directly; this
module is the worker's half of that rule, so a repo edit cannot aim a stored
key at another bucket or another database either.

workspace-api derives the destination from the saved definition (never
stores it) and serves it twice: inside the credentials, under the
``destination`` key, both the polled ones and the ``.credentials.age`` file it
renders; and beside them in the poll record (``credentialDestination``), also
when it does not serve the credentials themselves. The second is what checks
a file that carries no binding: one rendered before the binding existed, one
workspace-api cannot read, or an older one replayed from the repository's
history::

    {"access_key_id": "...", "secret_access_key": "...", "endpoint_url": "...",
     "destination": {"source_type": "filesystem", "bucket_url": "s3://b/p/"}}

    {"attach_params": {...}, "secret": {...},
     "destination": {"source_type": "duckdb", "attach": "host={host} ...",
                     "extensions": ["mysql"], "queries": ["", "SELECT ..."]}}

    {"password": "...",
     "destination": {"source_type": "sql_database", "host": "db.example.com",
                     "port": 5432, "database": "shop", "username": "reader",
                     "sslmode": "require"}}

The fields are the ones that decide where the credential is sent: a
filesystem source's ``bucket_url`` (its endpoint is part of the credentials
themselves); a duckdb source's attach template, the extensions it loads and
each table's ``query`` (``""`` for the default query), because a query can
read a URL an http or object-store secret is then sent to; a sql_database
source's ``host``, ``port`` (0 when absent), ``database``, ``username`` and
``sslmode`` (``""`` when absent) when its config names them and its
credentials are the password alone (pgurl.sql_database_url). The endpoint of a
filesystem source, the host of a ``sql_database`` connection string and the
token endpoint of a Google key sit inside the encrypted credentials, which a
push cannot change without replacing them; a ``google_sheets`` source only
ever talks to Google. Those need no binding.

Before a run, :func:`check`:

- does nothing when the run will not use the credentials (none, or a
  filesystem source over a public ``http(s)`` URL);
- refuses the run when the destination differs from the one in the
  credentials or the one the poll served;
- refuses the run when there is neither. The poll's destination is cached
  like the credentials, so a workspace-api restart does not stop a pipeline
  whose file has no binding; one the poll does not list (disabled, deleted)
  does not run with such a file.

Nothing here imports dlt.
"""

from __future__ import annotations

from typing import Any

from dlt_worker import pgurl

DESTINATION_KEY = "destination"

_BOUND_TYPES = ("filesystem", "duckdb", "sql_database")


class CredentialBindingError(ValueError):
    """The credentials may not be used with this definition."""


def destination(
    source_type: str, source_config: dict[str, Any]
) -> dict[str, Any] | None:
    """The destination the definition sends its credentials to, in the form
    workspace-api binds them with; None for a source type without a binding."""
    if source_type == "filesystem":
        return {
            "source_type": "filesystem",
            "bucket_url": _text(source_config.get("bucket_url")),
        }
    if source_type == "duckdb":
        tables = source_config.get("tables")
        return {
            "source_type": "duckdb",
            "attach": _text(source_config.get("attach")),
            "extensions": _extensions(source_config),
            "queries": [
                _text(t.get("query")) if isinstance(t, dict) else ""
                for t in (tables if isinstance(tables, list) else [])
            ],
        }
    if source_type == "sql_database" and pgurl.names_its_connection(source_config):
        port = source_config.get("port")
        return {
            "source_type": "sql_database",
            "host": _text(source_config.get("host")),
            "port": port if isinstance(port, int) and not isinstance(port, bool) else 0,
            "database": _text(source_config.get("database")),
            "username": _text(source_config.get("username")),
            "sslmode": _text(source_config.get("sslmode")),
        }
    return None


def _text(value: Any) -> str:
    return "" if value is None else str(value)


def _extensions(source_config: dict[str, Any]) -> list[str]:
    """workspace-api's loadList without its checks: the configured names in
    order, each once. A config it would refuse does not run anyway."""
    many = source_config.get("extensions")
    single = source_config.get("extension")
    names = many if isinstance(many, list) and many else ([single] if single else [])
    return list(dict.fromkeys(str(n) for n in names))


def without_binding(credentials: dict[str, Any]) -> dict[str, Any]:
    """The credentials minus the binding: the binding holds addresses and
    queries, not secrets, and scrubbing them would hide the bucket, the
    extension name or the query from every error message."""
    if DESTINATION_KEY not in credentials:
        return credentials
    return {k: v for k, v in credentials.items() if k != DESTINATION_KEY}


def _uses_credentials(
    source_type: str, source_config: dict[str, Any], credentials: dict[str, Any]
) -> bool:
    if not any(
        v not in (None, "", {}, []) for v in without_binding(credentials).values()
    ):
        return False
    if source_type == "filesystem":
        bucket_url = _text(source_config.get("bucket_url")).lower()
        # A public origin is read without them (pipeline_runner._http_file_resources).
        return not bucket_url.startswith(("http://", "https://"))
    return True


def check(
    source_type: str,
    source_config: dict[str, Any],
    credentials: Any,
    *,
    served: Any = None,
) -> None:
    """Raise :class:`CredentialBindingError` when the credentials may not be
    used with this definition.

    ``served`` is the destination the poll served for this pipeline, None
    when it served none."""
    if source_type not in _BOUND_TYPES or not isinstance(credentials, dict):
        return
    if not _uses_credentials(source_type, source_config, credentials):
        return
    want = destination(source_type, source_config)
    if want is None:
        # sql_database with a whole connection_string: the destination is
        # inside it. pgurl.sql_database_url refuses a mix of the two forms.
        return
    refs = [r for r in (credentials.get(DESTINATION_KEY), served) if r is not None]
    for ref in refs:
        if ref != want:
            raise CredentialBindingError(_moved_message(source_type, ref, want))
    if refs:
        return
    raise CredentialBindingError(
        f"{source_type}: the worker cannot check that the credentials of this"
        f" pipeline go to the {_FIELDS[source_type]} they were saved for: they"
        " record none, and workspace-api served none for this pipeline (not"
        " reachable since the worker started, not listing the pipeline, or"
        " older than 0.50.0). Enter the credentials again in the Console to"
        " bind them."
    )


_FIELDS = {
    "filesystem": "bucket_url",
    "duckdb": "attach template, extensions and table queries",
    "sql_database": "host, port, database, username and sslmode",
}


def _moved_message(source_type: str, bound: Any, want: dict[str, Any]) -> str:
    again = " Enter the credentials again in the Console to use them there."
    if not isinstance(bound, dict):
        return (
            f"{source_type}: the credentials of this pipeline record their"
            " destination in a form this worker does not read." + again
        )
    if bound.get("source_type") != source_type:
        return (
            f"{source_type}: the credentials of this pipeline were saved for a"
            f" {_text(bound.get('source_type')) or 'different'} source, not a"
            f" {source_type} one." + again
        )
    if source_type == "filesystem":
        return (
            "filesystem: the credentials of this pipeline were saved for"
            f" bucket_url {_text(bound.get('bucket_url'))}; its bucket_url now"
            f" is {want['bucket_url']}." + again
        )
    if source_type == "sql_database":
        moved = [
            k
            for k in ("host", "port", "database", "username", "sslmode")
            if bound.get(k) != want[k]
        ]
        return (
            "sql_database: the password of this pipeline was saved for another"
            f" connection; its {', '.join(moved) or 'connection'} changed since."
            + again
        )
    changed = [
        label
        for key, label in (
            ("attach", "the attach template"),
            ("extensions", "the extensions"),
            ("queries", "the tables' queries"),
        )
        if bound.get(key) != want[key]
    ]
    return (
        "duckdb: the credentials of this pipeline were saved for another"
        f" source; {' and '.join(changed) or 'its destination'} changed since." + again
    )
