"""Tests for scrub.py: what a failure's text may carry of a credential."""

from __future__ import annotations

from dlt_worker.scrub import scrub_credentials


def test_normalized_connection_string_is_scrubbed() -> None:
    """The run uses the pgurl-normalized URL, so an error quotes that one."""
    creds = {"connection_string": "postgres://reader:s3cretpw@db.example:5432/shop"}
    text = (
        "could not connect: postgresql+psycopg://reader:s3cretpw@db.example:5432/shop"
    )

    out = scrub_credentials(text, creds)

    assert "s3cretpw" not in out
    assert "reader" not in out


def test_password_and_username_alone_are_scrubbed() -> None:
    creds = {"connection_string": "postgresql://reader:p%40ss%2Fword@db.example/shop"}
    text = 'password authentication failed for user "reader" (p@ss/word, p%40ss%2Fword)'

    out = scrub_credentials(text, creds)

    assert "reader" not in out
    assert "p@ss/word" not in out
    assert "p%40ss%2Fword" not in out


def test_short_or_non_url_values_unchanged() -> None:
    # Short parts are left alone like any short credential, and a string
    # that is not a URL is scrubbed only as itself.
    creds = {
        "connection_string": "postgres://ab:cd@db.example/shop",
        "token": "tok-123",
    }
    out = scrub_credentials("user ab, pw cd, token tok-123", creds)
    assert out == "user ab, pw cd, token ***"


def test_malformed_url_does_not_raise() -> None:
    creds = {"connection_string": "postgres://u:pw@[bad/shop"}
    assert scrub_credentials("x postgres://u:pw@[bad/shop", creds) == "x ***"
