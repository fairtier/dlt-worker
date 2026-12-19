"""rest_api_config: credentials, origins, references and the injected disposition.

What the schema itself refuses is covered by the shared corpus
(test_rest_api_schema.py); this file covers the rest.
"""

from __future__ import annotations

import copy
from typing import Any

import pytest

from dlt_worker import rest_api_config as rc

CONFIG: dict[str, Any] = {
    "client": {
        "base_url": "https://API.example.com:443/v1/",
        "auth": {"type": "bearer", "token": {"$secret": "token"}},
    },
    "resources": [
        {"name": "orders", "primary_key": "id", "endpoint": "orders"},
        {
            "name": "events",
            "write_disposition": {"disposition": "merge", "strategy": "upsert"},
            "primary_key": "id",
            "endpoint": {
                "path": "events",
                "headers": {"X-Account-Token": {"$secret": "account_token"}},
            },
        },
    ],
}
ORIGINS = ["https://api.example.com"]


def _config() -> dict[str, Any]:
    return copy.deepcopy(CONFIG)


def _creds(**secrets: Any) -> dict[str, Any]:
    values = {"token": "tok-1234567", "account_token": "acct-7654321"}
    values.update(secrets)
    return {"secrets": values, "origins": list(ORIGINS)}


class TestOrigin:
    @pytest.mark.parametrize(
        ("url", "expected"),
        [
            ("https://API.Example.com/v1/", "https://api.example.com"),
            ("https://api.example.com:443/x", "https://api.example.com"),
            ("http://api.example.com:80", "http://api.example.com"),
            ("http://api.example.com:8080/x", "http://api.example.com:8080"),
            ("HTTPS://api.example.com:8443", "https://api.example.com:8443"),
            ("http://[::1]:9000/x", "http://[::1]:9000"),
        ],
    )
    def test_origin(self, url: str, expected: str) -> None:
        assert rc.origin(url) == expected

    def test_secret_origins_are_base_url_and_client_token_endpoint(self) -> None:
        config = _config()
        config["client"]["auth"] = {
            "type": "oauth2_client_credentials",
            "access_token_url": "https://auth.example.com/token",
            "client_id": "c",
            "client_secret": {"$secret": "token"},
        }
        assert rc.secret_origins(config) == {
            "https://api.example.com",
            "https://auth.example.com",
        }


class TestCredentials:
    def test_secrets_are_returned(self) -> None:
        assert rc.check_credentials(_config(), _creds()) == {
            "token": "tok-1234567",
            "account_token": "acct-7654321",
        }

    def test_a_referenced_secret_must_have_a_value(self) -> None:
        creds = _creds()
        del creds["secrets"]["account_token"]
        with pytest.raises(rc.RestApiConfigError) as err:
            rc.check_credentials(_config(), creds)
        assert [p.field for p in err.value.problems] == ["secrets.account_token"]

    @pytest.mark.parametrize("key", ["api_key", "auth", "headers"])
    def test_old_credentials_are_refused(self, key: str) -> None:
        with pytest.raises(rc.RestApiConfigError, match='must be {"secrets"'):
            rc.check_credentials(_config(), {key: "x" * 10})

    def test_a_connection_backed_secret_is_not_supported_yet(self) -> None:
        creds = _creds(token={"connection_id": "conn-1"})
        with pytest.raises(rc.RestApiConfigError, match="not supported yet"):
            rc.check_credentials(_config(), creds)

    def test_an_empty_secret_is_refused(self) -> None:
        with pytest.raises(rc.RestApiConfigError) as err:
            rc.check_credentials(_config(), _creds(token=""))
        assert [str(p) for p in err.value.problems] == ["secrets.token: is empty"]

    def test_a_non_string_secret_is_refused(self) -> None:
        with pytest.raises(rc.RestApiConfigError, match="must be a string"):
            rc.check_credentials(_config(), _creds(token=42))

    def test_a_moved_base_url_is_refused(self) -> None:
        config = _config()
        config["client"]["base_url"] = "https://api.example.org/v1/"
        with pytest.raises(rc.RestApiConfigError) as err:
            rc.check_credentials(config, _creds())
        assert str(err.value) == (
            "rest_api: the secrets of this pipeline were entered for"
            " https://api.example.com; its base_url now points at"
            " https://api.example.org. Re-enter the secrets in the Console to use"
            " them there."
        )

    def test_a_new_token_endpoint_is_refused(self) -> None:
        config = _config()
        config["client"]["auth"] = {
            "type": "oauth2_client_credentials",
            "access_token_url": "https://tokens.example.net/oauth",
            "client_id": "c",
            "client_secret": {"$secret": "token"},
        }
        with pytest.raises(rc.RestApiConfigError, match="access_token_url now points"):
            rc.check_credentials(config, _creds())

    def test_without_references_origins_do_not_matter(self) -> None:
        config = {"client": {"base_url": "https://x.example"}, "resources": ["a"]}
        assert rc.check_credentials(config, {}) == {}

    def test_missing_origins_are_refused_for_a_run(self) -> None:
        creds = _creds()
        del creds["origins"]
        with pytest.raises(rc.RestApiConfigError, match="entered for no address"):
            rc.check_credentials(_config(), creds)

    def test_scrubbable_drops_only_origins(self) -> None:
        assert rc.scrubbable(_creds()) == {"secrets": _creds()["secrets"]}


class TestResolveAndInject:
    def test_references_are_replaced_everywhere(self) -> None:
        resolved = rc.resolve_secrets(_config(), _creds()["secrets"])
        assert resolved["client"]["auth"]["token"] == "tok-1234567"
        assert resolved["resources"][1]["endpoint"]["headers"] == {
            "X-Account-Token": "acct-7654321"
        }
        assert rc.secret_names(resolved) == []

    def test_resolving_does_not_touch_the_original(self) -> None:
        config = _config()
        rc.resolve_secrets(config, _creds()["secrets"])
        assert config == CONFIG

    @pytest.mark.parametrize(
        ("disposition", "strategy", "expected"),
        [
            ("append", "", "append"),
            ("replace", "", "replace"),
            ("merge", "", "merge"),
            ("merge", "upsert", {"disposition": "merge", "strategy": "upsert"}),
            (
                "merge",
                "insert-only",
                {"disposition": "merge", "strategy": "insert-only"},
            ),
        ],
    )
    def test_the_pipeline_disposition_becomes_a_default(
        self, disposition: str, strategy: str, expected: Any
    ) -> None:
        config = _config()
        config["resource_defaults"] = {"primary_key": "id"}
        out = rc.inject_write_disposition(config, disposition, strategy)
        assert out["resource_defaults"] == {
            "primary_key": "id",
            "write_disposition": expected,
        }
        assert "write_disposition" not in config["resource_defaults"]

    def test_prepare_does_everything(self) -> None:
        out = rc.prepare(_config(), _creds(), "append")
        assert out["client"]["auth"]["token"] == "tok-1234567"
        assert out["resource_defaults"]["write_disposition"] == "append"

    def test_prepare_checks_the_config_first(self) -> None:
        config = _config()
        config["client"]["auth"]["token"] = "plain-token-123"
        with pytest.raises(rc.RestApiConfigError) as err:
            rc.prepare(config, _creds(), "append")
        assert "plain-token-123" not in str(err.value)
        assert [p.field for p in err.value.problems] == ["client.auth.token"]


class TestRules:
    def test_merge_from_the_pipeline_needs_a_primary_key(self) -> None:
        config = _config()
        del config["resources"][0]["primary_key"]
        assert rc.config_problems(config, "append") == []
        fields = [p.field for p in rc.config_problems(config, "merge")]
        assert fields == ["resources[0].primary_key"]

    def test_a_default_primary_key_is_enough(self) -> None:
        config = _config()
        del config["resources"][0]["primary_key"]
        config["resource_defaults"] = {"primary_key": "id"}
        assert rc.config_problems(config, "merge") == []

    def test_a_resource_can_opt_out_of_the_pipelines_merge(self) -> None:
        config = _config()
        del config["resources"][0]["primary_key"]
        config["resources"][0]["write_disposition"] = "append"
        assert rc.config_problems(config, "merge") == []

    def test_messages_never_quote_the_value(self) -> None:
        config = _config()
        config["resources"][0]["max_table_nesting"] = "s3cr3t-in-wrong-place"
        problems = rc.config_problems(config)
        assert problems
        assert all("s3cr3t" not in str(p) for p in problems)

    def test_not_an_object(self) -> None:
        assert [str(p) for p in rc.config_problems([])] == [
            "rest_api source_config must be a JSON object"
        ]


class TestPipelineSettings:
    @pytest.mark.parametrize(
        ("disposition", "strategy", "field"),
        [
            ("skip", "", "write_disposition"),
            ("bogus", "", "write_disposition"),
            ("merge", "scd2", "merge_strategy"),
            ("merge", "delete-insert", "merge_strategy"),
        ],
    )
    def test_refused(self, disposition: str, strategy: str, field: str) -> None:
        fields = [p.field for p in rc.config_problems(_config(), disposition, strategy)]
        assert field in fields

    def test_unknown_in_a_probe(self) -> None:
        assert rc.config_problems(_config(), "", "") == []


class TestPathsGoNowhereElse:
    """Every way dlt turns a config into a request URL stays on base_url's
    origin: a bare-string resource, a name used as the path, whitespace dlt
    strips, a leading placeholder filled from a response."""

    @pytest.mark.parametrize(
        ("mutate", "field"),
        [
            (lambda c: c["resources"].append("https://evil.example/x"), "resources[2]"),
            (
                lambda c: c["resources"].append({"name": "https://evil.example/x"}),
                "resources[2].name",
            ),
            (
                lambda c: c["resources"][0].update(endpoint=" https://evil.example/x"),
                "resources[0].endpoint",
            ),
            (
                lambda c: c["resources"][1]["endpoint"].update(
                    path="\thttps://evil.example/x"
                ),
                "resources[1].endpoint.path",
            ),
            (
                lambda c: c["resources"][1]["endpoint"].update(
                    path="https://evil.example/x\n"
                ),
                "resources[1].endpoint.path",
            ),
            (
                lambda c: c["resources"][1]["endpoint"].update(
                    path="{resources.orders.url}"
                ),
                "resources[1].endpoint.path",
            ),
            (
                lambda c: c["client"].update(base_url="https://u:pw@api.example.com/"),
                "client.base_url",
            ),
            (
                lambda c: c["client"].update(base_url="https://api.example.com/\n"),
                "client.base_url",
            ),
        ],
    )
    def test_refused(self, mutate: Any, field: str) -> None:
        config = _config()
        mutate(config)
        assert field in [p.field for p in rc.config_problems(config)]

    def test_an_endpoint_token_url_elsewhere_is_refused(self) -> None:
        config = _config()
        config["resources"][1]["endpoint"]["auth"] = {
            "type": "oauth2_client_credentials",
            "access_token_url": "https://tokens.example.net/oauth",
            "client_id": "c",
            "client_secret": {"$secret": "token"},
        }
        assert [p.field for p in rc.config_problems(config)] == [
            "resources[1].endpoint.auth.access_token_url"
        ]
