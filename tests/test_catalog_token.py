"""dbt's own catalog token: read, checked before a run, explained after it."""

from __future__ import annotations

import base64
import json
import threading
import time
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
import yaml

from dlt_worker import catalog_token, config
from dlt_worker.transformation_runner import _DbtResult, build_project


def _jwt(expires_in: float) -> str:
    claims = json.dumps({"exp": int(time.time() + expires_in)}).encode()
    return f"head.{base64.urlsafe_b64encode(claims).decode().rstrip('=')}.signature"


class Catalog(HTTPServer):
    status = 200
    seen: list[tuple[str, str | None]]


class _Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        assert isinstance(self.server, Catalog)
        self.server.seen.append((self.path, self.headers["Authorization"]))
        self.send_response(self.server.status)
        self.end_headers()

    def log_message(self, format: str, *args: Any) -> None:
        pass


@pytest.fixture
def catalog() -> Iterator[Catalog]:
    server = Catalog(("127.0.0.1", 0), _Handler)
    server.seen = []
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()
    server.server_close()


@pytest.fixture
def project(
    tmp_path: Path, catalog: Catalog, monkeypatch: pytest.MonkeyPatch
) -> tuple[str, str]:
    """A workspace that gives dbt a token, with the OAuth client set as well."""
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "dbt_project.yml").write_text("name: p\nprofile: p\n")
    (tmp_path / "token").write_text(_jwt(3600) + "\n")
    monkeypatch.setattr(config, "DBT_CATALOG_TOKEN_FILE", str(tmp_path / "token"))
    monkeypatch.setattr(
        config, "LAKEKEEPER_URL", f"http://127.0.0.1:{catalog.server_port}"
    )
    monkeypatch.setattr(config, "LAKEKEEPER_WAREHOUSE", "my wh")
    monkeypatch.setattr(config, "OIDC_CLIENT_ID", "c-id")
    monkeypatch.setattr(config, "OIDC_CLIENT_SECRET", "c-sec")
    return str(repo), str(tmp_path)


def _profile_secret(tmp: str) -> dict[str, str]:
    profiles = yaml.safe_load((Path(tmp) / "profiles" / "profiles.yml").read_text())
    (secret,) = profiles["p"]["outputs"]["box"]["secrets"]
    return secret


def test_dbt_gets_the_token_and_nothing_else(
    project: tuple[str, str], catalog: Catalog
) -> None:
    repo, tmp = project
    token = (Path(tmp) / "token").read_text().strip()
    with patch(
        "dlt_worker.transformation_runner._run_dbt", return_value=_DbtResult(0, "")
    ) as dbt:
        result = build_project(repo, tmp, "")
    assert result.reason == ""
    assert _profile_secret(tmp) == {
        "type": "iceberg",
        "name": "lakekeeper",
        "token": token,
    }
    # The token is masked in dbt's output like any other secret.
    assert token in dbt.call_args.args[-1]
    assert catalog.seen == [("/catalog/v1/config?warehouse=my+wh", f"Bearer {token}")]


def test_without_the_setting_dbt_uses_the_client(
    project: tuple[str, str], catalog: Catalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, tmp = project
    monkeypatch.setattr(config, "DBT_CATALOG_TOKEN_FILE", "")
    with patch(
        "dlt_worker.transformation_runner._run_dbt", return_value=_DbtResult(0, "")
    ):
        build_project(repo, tmp, "")
    assert _profile_secret(tmp)["client_id"] == "c-id"
    assert "token" not in _profile_secret(tmp)
    assert catalog.seen == []


@pytest.mark.parametrize(
    ("status", "message"),
    [
        (403, "has not been given access to the warehouse 'my wh' yet"),
        (401, "doesn't accept dbt's token"),
    ],
)
def test_a_refusal_stops_the_run_before_dbt(
    project: tuple[str, str], catalog: Catalog, status: int, message: str
) -> None:
    catalog.status = status
    with (
        patch("dlt_worker.transformation_runner._run_dbt") as dbt,
        pytest.raises(RuntimeError, match=message),
    ):
        build_project(*project, "")
    dbt.assert_not_called()


def test_a_broken_catalog_is_left_for_dbt_to_report(
    project: tuple[str, str], catalog: Catalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    token = catalog_token.CatalogToken("t", 0)
    catalog.status = 503
    catalog_token.check_access(token, config.LAKEKEEPER_URL, "wh")
    catalog_token.check_access(token, "http://127.0.0.1:1", "wh")


def test_a_token_that_cannot_be_used_is_named(tmp_path: Path) -> None:
    path = tmp_path / "token"
    with pytest.raises(RuntimeError, match="can't be read .No such file"):
        catalog_token.read(str(path))
    path.write_text("")
    with pytest.raises(RuntimeError, match="its token is empty"):
        catalog_token.read(str(path))
    path.write_text(_jwt(-60))
    with pytest.raises(RuntimeError, match="expired at .* and wasn't renewed"):
        catalog_token.read(str(path))
    path.write_text("not-a-jwt")
    assert catalog_token.read(str(path)) == ("not-a-jwt", 0)


@pytest.mark.parametrize(
    ("returncode", "output", "outlived"),
    [
        (1, "HTTP Unauthorized_401", True),
        (1, "Conversion Error: out of range", False),
        (0, "", False),
    ],
    ids=["refused", "failed for its own reason", "succeeded"],
)
def test_a_run_that_outlives_its_token_says_so(
    project: tuple[str, str], returncode: int, output: str, outlived: bool
) -> None:
    repo, tmp = project
    (Path(tmp) / "token").write_text(_jwt(1.5))

    def dbt(*args: Any) -> _DbtResult:
        time.sleep(2)
        return _DbtResult(returncode, output)

    with patch("dlt_worker.transformation_runner._run_dbt", side_effect=dbt):
        result = build_project(repo, tmp, "")
    assert ("took longer than its access to the catalog" in result.reason) is outlived


def test_a_refused_change_is_explained() -> None:
    output = (
        "Failed to commit Iceberg transaction: ... (Forbidden_403), with reason:"
        ' Forbidden, body: {"error":{"message":"Table action `can_drop` forbidden'
        " on table 'legacy.t_foreign' in warehouse `0fcc`\""
    )
    reason = catalog_token.forbidden(output)
    assert "table legacy.t_foreign" in reason
    assert "made itself" in reason
    reason = catalog_token.forbidden(
        "returned a non-200 status code (Forbidden_403), with reason: Forbidden,"
        ' body: {\\"error\\":{\\"message\\":\\"Namespace action `can_create_table`'
        " forbidden on namespace with name 'raw' in warehouse `7dd5`"
    )
    assert "schema raw" in reason
    assert "Schemas setting" in reason
    assert catalog_token.forbidden("Catalog Error: Schema not found") == ""


def test_a_missing_schema_is_named() -> None:
    # dbt's own line, then the catalog's answer (as dbt 2 prints them).
    output = (
        "[error] [DbDriverFailed (dbt1308)]: Failed to create schema 'marts' in"
        " database 'lake' in remote for model.p.orders: TransactionContext Error:"
        " ... (Forbidden_403), with reason: Forbidden, body:"
        ' {"error":{"message":"Warehouse action `can_create_namespace` forbidden'
        ' on warehouse `7dd5`","type":"WarehouseActionForbidden","code":403}}'
    )
    reason = catalog_token.forbidden(output)
    assert "schema marts" in reason
    assert "Add marts" in reason
    assert "Schemas setting" in reason
    unnamed = catalog_token.forbidden(
        "Warehouse action `can_create_namespace` forbidden on warehouse `7dd5`"
    )
    assert "a schema" in unnamed
