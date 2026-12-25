"""A filesystem or duckdb credential goes only where it was saved for.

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

The fields are the ones that decide where the credential is sent: a
filesystem source's ``bucket_url`` (its endpoint is part of the credentials
themselves); a duckdb source's attach template, the extensions it loads and
each table's ``query`` (``""`` for the default query), because a query can
read a URL an http or object-store secret is then sent to. The endpoint of a
filesystem source, the host of a ``sql_database`` connection string and the
token endpoint of a Google key sit inside the encrypted credentials, which a
push cannot change without replacing them; a ``google_sheets`` source only
ever talks to Google. Those need no binding.

Before a run, :func:`check`:

- does nothing when the run will not use the credentials (none, or a
  filesystem source over a public ``http(s)`` URL);
- refuses the run when the destination differs from the one in the
  credentials or the one the poll served;
- with neither, refuses a polled credential (a current workspace-api always
  binds what it serves) and runs a ``.credentials.age`` one with a
  ``credentials_unbound`` warning: that is a file with no binding while
  workspace-api is unreachable or older than the binding, and refusing it
  would stop pipelines that ran yesterday.

Nothing here imports dlt.
"""

from __future__ import annotations

from typing import Any

from dlt_worker.api_client import RunWarning

DESTINATION_KEY = "destination"

UNBOUND_WARNING = "credentials_unbound"

_BOUND_TYPES = ("filesystem", "duckdb")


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
    from_file: bool,
    served: Any = None,
) -> list[RunWarning]:
    """Raise :class:`CredentialBindingError` when the credentials may not be
    used with this definition; return the warnings a run with them carries.

    ``served`` is the destination the poll served for this pipeline, None
    when it served none."""
    if source_type not in _BOUND_TYPES or not isinstance(credentials, dict):
        return []
    if not _uses_credentials(source_type, source_config, credentials):
        return []
    want = destination(source_type, source_config)
    assert want is not None  # every _BOUND_TYPES entry has one
    refs = [r for r in (credentials.get(DESTINATION_KEY), served) if r is not None]
    for ref in refs:
        if ref != want:
            raise CredentialBindingError(_moved_message(source_type, ref, want))
    if refs:
        return []
    if from_file:
        return [_unbound_warning(source_type)]
    raise CredentialBindingError(
        f"{source_type}: the credentials of this pipeline arrived without the"
        f" {_FIELDS[source_type]} they were saved for, so the worker cannot"
        " tell whether they still go there. Update workspace-api, or enter"
        " the credentials again in the Console."
    )


_FIELDS = {
    "filesystem": "bucket_url",
    "duckdb": "attach template, extensions and table queries",
}


def _unbound_warning(source_type: str) -> RunWarning:
    return RunWarning(
        code=UNBOUND_WARNING,
        message=(
            f"The worker could not check that the credentials of this pipeline"
            f" go to the {_FIELDS[source_type]} they were saved for: they record"
            " none, and workspace-api did not say (unreachable, or older than"
            " 0.50.0)."
        ),
    )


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
