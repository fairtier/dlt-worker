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


def test_password_alone_is_scrubbed() -> None:
    creds = {"connection_string": "postgresql://reader:p%40ss%2Fword@db.example/shop"}
    text = "auth failed (p@ss/word, p%40ss%2Fword) for reader@db.example"

    out = scrub_credentials(text, creds)

    assert "p@ss/word" not in out
    assert "p%40ss%2Fword" not in out
    assert "reader@" not in out


def test_username_is_scrubbed_only_where_a_url_shows_it() -> None:
    """A username like "postgres" is an ordinary word in a driver's error;
    replacing every occurrence would make the message unreadable."""
    creds = {"connection_string": "postgres://postgres:s3cretpw@db.example/shop"}
    text = 'FATAL: role "postgres" does not exist; tried postgres:s3cretpw@db.example'

    out = scrub_credentials(text, creds)

    assert out.startswith('FATAL: role "postgres" does not exist')
    assert "s3cretpw" not in out
    assert "postgres:" not in out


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


def test_username_without_password_is_the_credential() -> None:
    creds = {"repo": "https://ghp_TOKEN1234567890@github.com/o/r.git"}
    out = scrub_credentials("auth failed for user ghp_TOKEN1234567890", creds)
    assert "ghp_TOKEN1234567890" not in out
