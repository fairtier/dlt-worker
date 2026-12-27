"""Keeping credential values out of the text a failure produces.

Second line of defense behind "never log the config": source exceptions
routinely echo it back — SQLAlchemy errors include the connection URL,
requests errors the full request URL, a DuckDB ATTACH error the rendered
connection string. That text becomes an error_message persisted to the
workspace database, sent to the central API, shown in the Console and
written to a log the box ships to central Loki. Nothing credential-shaped
may reach any of them.

It lives in its own module because more than one caller needs it and only
one of them can afford to import dlt: the source-test probe runs in a child
that has no reason to pull in ~115 MB of dlt to scrub a string.
"""

from __future__ import annotations

from typing import Any
from urllib.parse import quote, unquote, urlsplit

from dlt_worker.pgurl import normalize_pg_connection_string

# Credential values shorter than this are not scrubbed: replacing every
# occurrence of a 1-3 char string would mangle unrelated message text.
MIN_SCRUB_LENGTH = 4


def credential_values(obj: Any) -> list[str]:
    """Collect every string value nested anywhere in a credentials structure."""
    values: list[str] = []
    if isinstance(obj, dict):
        for item in obj.values():
            values.extend(credential_values(item))
    elif isinstance(obj, (list, tuple)):
        for item in obj:
            values.extend(credential_values(item))
    elif isinstance(obj, str) and len(obj) >= MIN_SCRUB_LENGTH:
        values.append(obj)
        values.extend(_url_parts(obj))
    return values


def _url_parts(value: str) -> list[str]:
    """What a source can print of a URL credential instead of the URL itself.

    A connection string is used in its normalized form (pgurl), and drivers
    quote the password alone, often percent-decoded: each is scrubbed on its
    own. The username is not a secret and a common one ("postgres", "admin")
    is an ordinary word too, so next to a password it is scrubbed only where
    a URL shows it, as "user:" or "user@" (which also catches a three-letter
    name). Without a password the username is the credential, and goes
    everywhere.
    """
    if "://" not in value:
        return []
    parts = [normalize_pg_connection_string(value)]
    try:
        split = urlsplit(value)
        username, password = split.username, split.password
    except ValueError:
        return parts
    if password:
        parts.extend((password, unquote(password)))
    if username:
        for user in {username, unquote(username)}:
            if password:
                parts.extend((f"{user}:", f"{user}@"))
            else:
                # No password: the username is the credential (a token in
                # https://<token>@host), so it goes wherever it appears.
                parts.append(user)
    return [p for p in parts if p != value and len(p) >= MIN_SCRUB_LENGTH]


def scrub_credentials(text: str, credentials: dict[str, Any]) -> str:
    """Replace credential values (and their URL-encoded forms) with ***.

    Longest values first so a value that contains another is scrubbed whole
    before its substring punches a hole in it.
    """
    values = sorted(
        set(credential_values(credentials)), key=lambda v: len(v), reverse=True
    )
    for value in values:
        # quote(safe=" +") is how SQLAlchemy writes a password into a URL
        # (pgurl.sql_database_url).
        for variant in (value, quote(value, safe=""), quote(value, safe=" +")):
            text = text.replace(variant, "***")
    return text
