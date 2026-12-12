"""dbt's own access to the catalog: a short-lived token from a file.

Where ``DBT_CATALOG_TOKEN_FILE`` is set, Kubernetes writes a token of dbt's
service account there and replaces it long before it expires. Only Lakekeeper
accepts it. A run reads it once: DuckDB keeps the token it was given, so a run
that takes longer than the token lasts ends with "Unauthorized".

With the variable set there is no other way in. A missing file or a missing
grant fails the run and says so, rather than using the worker's OAuth client.
"""

from __future__ import annotations

import base64
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import suppress
from datetime import UTC, datetime
from typing import NamedTuple

_TIMEOUT_SECONDS = 30


class CatalogToken(NamedTuple):
    value: str
    # Seconds since the epoch; 0 if the token doesn't say.
    expires_at: float

    def expired(self) -> bool:
        return 0 < self.expires_at <= time.time()

    def end(self) -> str:
        return datetime.fromtimestamp(self.expires_at, UTC).strftime("%H:%M UTC")


def read(path: str) -> CatalogToken:
    """Read the token. Its expiry is only used in messages, so unverified."""
    try:
        with open(path) as f:
            value = f.read().strip()
    except OSError as exc:
        raise RuntimeError(
            f"dbt has no access to the catalog: its token can't be read ({exc.strerror})"
        ) from None
    if not value:
        raise RuntimeError("dbt has no access to the catalog: its token is empty")
    expires_at = 0.0
    with suppress(ValueError, IndexError, KeyError, TypeError):
        payload = value.split(".")[1]
        claims = json.loads(
            base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4))
        )
        expires_at = float(claims["exp"])
    token = CatalogToken(value, expires_at)
    if token.expired():
        raise RuntimeError(
            f"dbt has no access to the catalog: its token expired at {token.end()}"
            " and wasn't renewed"
        )
    return token


def check_access(token: CatalogToken, lakekeeper_url: str, warehouse: str) -> None:
    """Fail with a readable reason if the catalog turns this token away.

    Anything else, such as a catalog that is down, is left for dbt to report.
    """
    query = urllib.parse.urlencode({"warehouse": warehouse})
    request = urllib.request.Request(
        f"{lakekeeper_url}/catalog/v1/config?{query}",
        headers={"Authorization": f"Bearer {token.value}"},
    )
    try:
        with urllib.request.urlopen(request, timeout=_TIMEOUT_SECONDS):
            return
    except urllib.error.HTTPError as exc:
        status = exc.code
    except OSError:
        return
    if status == 403:
        raise RuntimeError(
            f"dbt has not been given access to the warehouse {warehouse!r} yet."
            " The workspace does this by itself within a few minutes. If it stays"
            " like this, look at the last dbt-catalog-access job."
        )
    if status == 401:
        raise RuntimeError(
            "The catalog doesn't accept dbt's token. It must be issued for the"
            " audience that Lakekeeper is configured with."
        )


def outlived(token: CatalogToken, output: str) -> str:
    """Why a failed run failed, if the catalog refused it for an expired token.

    Both have to be true: a model can also fail for its own reasons after the
    token ran out.
    """
    if not token.expired() or "Unauthorized" not in output:
        return ""
    return (
        f"The run took longer than its access to the catalog, which ended at"
        f" {token.end()}. Models that were finished by then are kept; a new run"
        " gets new access."
    )


_FORBIDDEN = re.compile(
    r"(Table|View|Namespace) action `(\w+)` forbidden on [\w ]+? '([^']*)'"
)
_NO_CREATE_NAMESPACE = re.compile(r"Warehouse action `can_create_namespace` forbidden")
_SCHEMA_NOT_CREATED = re.compile(r"Failed to create schema '([^']*)'")


def forbidden(output: str) -> str:
    """Why a failed run failed, if the catalog refused dbt a change.

    dbt writes only to the schemas its transformation lists (the Schemas
    setting): the workspace creates those and lets dbt create and change
    tables in them. It can't create a schema itself, nor write to one it
    wasn't given, and it changes only the tables it made.
    """
    if _NO_CREATE_NAMESPACE.search(output):
        schema = _SCHEMA_NOT_CREATED.search(output)
        name = f"schema {schema.group(1)}" if schema else "a schema"
        add = f"Add {schema.group(1)}" if schema else "Add it"
        return (
            f"dbt may not create {name}: it writes only to the schemas listed"
            f" in the transformation's Schemas setting. {add} there and the"
            " workspace creates it. One missing schema stops the whole run."
        )
    found = _FORBIDDEN.search(output)
    if not found:
        return ""
    kind, _, name = found.groups()
    if kind == "Namespace":
        return (
            f"dbt may not write to schema {name}: it isn't in the"
            " transformation's Schemas setting, or it existed before without"
            " being made for transformations (a pipeline's dataset, for one)."
            " Add it to Schemas, or have the model write to a schema that is."
        )
    return (
        f"dbt may not change {kind.lower()} {name}: it changes only the tables"
        " it made itself, in the transformation's schemas. Have the model write"
        " to another name, or drop that one first."
    )
