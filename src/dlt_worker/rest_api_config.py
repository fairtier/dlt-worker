"""A rest_api pipeline's source_config and credentials, checked and made ready.

``source_config`` is a dlt ``RESTAPIConfig`` in JSON. The format is owned by
workspace-api (``docs/pipeline-sources.md`` there), which checks it at save
time with the same schema and the same rules; the worker checks again before
every run and every probe, because a definition can also arrive by git.

The order of work for a run:

1. :func:`check_config` refuses the old format, validates against the
   generated schema (``rest_api_schema``) and applies the rules a schema
   cannot state (merge needs a primary key, resource names, ``resolve``
   targets, the base URL's origin);
2. :func:`check_credentials` reads ``{"secrets": {...}, "origins": [...]}``:
   every referenced secret has a string value, and every origin the config
   would send a secret to is one the secrets were entered for;
3. :func:`resolve_secrets` puts the values in place of the references, the
   last thing before dlt sees the dict;
4. :func:`inject_write_disposition` writes the pipeline's disposition into
   ``resource_defaults`` so that a resource's own ``write_disposition`` wins.

:func:`prepare` does all four. Nothing here imports dlt.
"""

from __future__ import annotations

import copy
import re
from collections.abc import Iterator
from dataclasses import dataclass
from functools import cache
from typing import Any
from urllib.parse import urlsplit

from dlt_worker import rest_api_schema

# Top-level keys of the format the guided form wrote before source_config
# became a RESTAPIConfig, in the order they are named in the refusal.
OLD_SHAPE_KEYS = (
    "base_url",
    "auth_method",
    "pagination",
    "params",
    "paginator",
    "primary_key",
    "write_disposition",
    "incremental",
)
OLD_CREDENTIAL_KEYS = ("api_key", "auth", "headers")

_OLD_SHAPE_MESSAGE = (
    "rest_api: this pipeline uses the old source_config format (top-level {keys})."
    " Move base_url to client.base_url, put auth under client.auth with"
    ' {{"$secret": "<name>"}} references, set a paginator under client.paginator,'
    " and move incremental under each resource's endpoint.incremental."
    " See docs/pipeline-sources.md."
)
_CREDENTIALS_SHAPE_MESSAGE = (
    'rest_api: credentials must be {"secrets": {"<name>": "<value>"}}'
)
_SECRET_REF_MESSAGE = 'must be a {"$secret": "<name>"} reference'

_PLACEHOLDER_RE = re.compile(r"\{resources\.([^.}]+)\.[^}]*\}")


@dataclass(frozen=True)
class Problem:
    """One thing wrong, at a dotted path such as ``resources[0].primary_key``."""

    field: str
    message: str

    def __str__(self) -> str:
        return f"{self.field}: {self.message}" if self.field else self.message


class RestApiConfigError(ValueError):
    """The config or the credentials are refused; nothing was started."""

    def __init__(self, problems: list[Problem]) -> None:
        self.problems = problems
        if len(problems) == 1 and (
            not problems[0].field or problems[0].message.startswith("rest_api:")
        ):
            text = problems[0].message
        else:
            text = "rest_api source_config is not valid: " + "; ".join(
                str(p) for p in problems
            )
        super().__init__(text)


# -- the config ------------------------------------------------------------


def check_config(
    source_config: Any, write_disposition: str = "", merge_strategy: str = ""
) -> None:
    """Raise :class:`RestApiConfigError` naming every problem found."""
    problems = config_problems(source_config, write_disposition, merge_strategy)
    if problems:
        raise RestApiConfigError(problems)


def config_problems(
    source_config: Any, write_disposition: str = "", merge_strategy: str = ""
) -> list[Problem]:
    """Every problem with ``source_config``; empty when it can run.

    ``write_disposition`` is the pipeline's (empty when unknown, as in a
    probe): it decides which resources merge and so need a primary key.
    """
    if not isinstance(source_config, dict):
        return [Problem("", "rest_api source_config must be a JSON object")]
    old = [k for k in OLD_SHAPE_KEYS if k in source_config]
    if old:
        return [Problem(old[0], _OLD_SHAPE_MESSAGE.format(keys=", ".join(old)))]
    problems = pipeline_problems(write_disposition, merge_strategy)
    problems += schema_problems(source_config)
    if problems:
        return problems
    return rule_problems(source_config, write_disposition, merge_strategy)


@cache
def _validator() -> Any:
    from jsonschema import Draft202012Validator

    schema = rest_api_schema.load()
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


def schema_problems(source_config: Any) -> list[Problem]:
    """What the generated schema refuses, one problem per field."""
    validator = _validator()
    secret_ref = validator.schema["$defs"]["SecretRef"]
    seen: set[tuple[str, str]] = set()
    out: list[Problem] = []
    for error in validator.iter_errors(source_config):
        problem = _problem(error, secret_ref)
        key = (problem.field, problem.message)
        if key not in seen:
            seen.add(key)
            out.append(problem)
    return sorted(out, key=lambda p: p.field)


def _path(parts: Any) -> str:
    out = ""
    for part in parts:
        if isinstance(part, int):
            out += f"[{part}]"
        else:
            out += f".{part}" if out else str(part)
    return out


def _join(path: str, key: str) -> str:
    return f"{path}.{key}" if path else key


def _problem(error: Any, secret_ref: dict[str, Any]) -> Problem:
    """A readable message that never quotes the value (it may be a credential
    typed into the wrong place)."""
    path = _path(error.absolute_path)
    kind, arg = error.validator, error.validator_value
    if kind == "pattern" and path.endswith("$secret"):
        return Problem(
            path,
            "a secret name is letters, digits and _, not starting with a digit,"
            " at most 64 characters",
        )
    if error.schema == secret_ref:
        if kind == "type":
            return Problem(path, _SECRET_REF_MESSAGE)
        if kind == "additionalProperties":
            return Problem(path, f"{_SECRET_REF_MESSAGE} with no other keys")
    if kind == "additionalProperties":
        extra = sorted(set(error.instance) - set(error.schema.get("properties", {})))
        field = _join(path, extra[0]) if extra else path
        return Problem(field, _not_allowed(path, extra[0] if extra else ""))
    if kind == "required":
        missing = [k for k in arg if k not in error.instance]
        return Problem(_join(path, missing[0]) if missing else path, "is required")
    if kind == "type":
        types = [arg] if isinstance(arg, str) else list(arg)
        if path.endswith("auth") and error.instance.__class__ is str:
            return Problem(
                path,
                'must be an object with a type and its credential as a {"$secret":'
                ' "<name>"} reference; a bare auth type carries no credential',
            )
        return Problem(path, "must be " + " or ".join(_TYPE_NAMES[t] for t in types))
    if kind == "enum":
        if error.instance == "json_response" and path.endswith(
            ("paginator", "paginator.type")
        ):
            return Problem(path, "json_response is deprecated in dlt; use json_link")
        if path.endswith("strategy"):
            return Problem(
                path, "must be upsert or insert-only (what Iceberg tables support)"
            )
        return Problem(path, "must be one of: " + ", ".join(str(v) for v in arg))
    if kind == "const":
        return Problem(path, f"must be {arg}")
    if kind == "minItems":
        return Problem(path, f"needs at least {arg} item(s)")
    return Problem(path, error.message)


_TYPE_NAMES = {
    "string": "a string",
    "object": "an object",
    "array": "a list",
    "integer": "an integer",
    "number": "a number",
    "boolean": "true or false",
    "null": "null",
}


def _not_allowed(path: str, key: str) -> str:
    if key == "processing_steps":
        return "is not supported: processing steps are Python functions"
    if key == "session":
        return "is not supported: a session is a Python object"
    if key in ("table_format", "file_format"):
        return "is not supported: every table is written as Iceberg"
    if key == "write_disposition" and path == "resource_defaults":
        return (
            "is not allowed: set the pipeline's write_disposition, or a"
            " resource's own write_disposition"
        )
    return "is not a known field here"


PIPELINE_DISPOSITIONS = ("append", "replace", "merge")
PIPELINE_MERGE_STRATEGIES = ("upsert", "insert-only")


def pipeline_problems(write_disposition: str, merge_strategy: str) -> list[Problem]:
    """The pipeline file's own write_disposition and merge_strategy. Empty
    means unknown (a probe) and is not checked."""
    problems = []
    if write_disposition and write_disposition not in PIPELINE_DISPOSITIONS:
        problems.append(
            Problem(
                "write_disposition",
                "must be one of: " + ", ".join(PIPELINE_DISPOSITIONS),
            )
        )
    if merge_strategy and merge_strategy not in PIPELINE_MERGE_STRATEGIES:
        problems.append(
            Problem(
                "merge_strategy",
                "must be upsert or insert-only (what Iceberg tables support)",
            )
        )
    return problems


def rule_problems(
    source_config: dict[str, Any], write_disposition: str = "", merge_strategy: str = ""
) -> list[Problem]:
    """The rules a schema cannot state. Expects a schema-valid config."""
    del merge_strategy  # decides how a merge runs, not whether it may
    problems: list[Problem] = []
    client = source_config["client"]
    base_url = client.get("base_url")
    base_origin = None
    base_problems = _url_problems(base_url, "client.base_url")
    problems += base_problems
    if not base_problems:
        base_origin = origin(base_url)

    token_origins = set()
    client_auth = client.get("auth")
    if isinstance(client_auth, dict) and "access_token_url" in client_auth:
        url = client_auth["access_token_url"]
        url_problems = _url_problems(url, "client.auth.access_token_url")
        problems += url_problems
        if not url_problems:
            token_origins.add(origin(url))
    allowed = ({base_origin} if base_origin else set()) | token_origins

    defaults = source_config.get("resource_defaults") or {}
    default_pk = defaults.get("primary_key")
    resources = source_config["resources"]
    names = [_resource_name(r) for r in resources]

    seen: set[str] = set()
    for i, name in enumerate(names):
        if name in seen:
            field = (
                f"resources[{i}].name"
                if isinstance(resources[i], dict)
                else (f"resources[{i}]")
            )
            problems.append(Problem(field, f"resource name {name!r} is used twice"))
        seen.add(name)

    for i, resource in enumerate(resources):
        if _disposition(resource, write_disposition) == "merge":
            has_pk = isinstance(resource, dict) and resource.get("primary_key")
            if not has_pk and not default_pk:
                problems.append(
                    Problem(
                        f"resources[{i}].primary_key",
                        "is required: this resource merges, and merge matches rows"
                        " by their primary key",
                    )
                )
        if not isinstance(resource, dict):
            # dlt reads a bare string as name and path both.
            problems += _path_problems(resource, f"resources[{i}]", base_origin)
            continue
        # With no path, dlt requests the resource's name.
        problems += _path_problems(
            resource.get("name"), f"resources[{i}].name", base_origin
        )
        endpoint = resource.get("endpoint")
        prefix = f"resources[{i}].endpoint"
        if isinstance(endpoint, str):
            endpoint, path_field = {"path": endpoint}, prefix
        else:
            path_field = f"{prefix}.path"
        if isinstance(endpoint, dict):
            problems += _endpoint_problems(
                endpoint, prefix, path_field, set(names), base_origin, allowed
            )

    default_endpoint = defaults.get("endpoint")
    if isinstance(default_endpoint, dict):
        problems += _endpoint_problems(
            default_endpoint,
            "resource_defaults.endpoint",
            "resource_defaults.endpoint.path",
            set(names),
            base_origin,
            allowed,
        )
    return problems


_USERINFO_MESSAGE = (
    "must not carry a user or password: put credentials in auth, as"
    ' {"$secret": "<name>"} references'
)


def _url_problems(url: Any, field: str) -> list[Problem]:
    if not isinstance(url, str) or not _is_http_url(url) or url != url.strip():
        return [Problem(field, "must be an absolute http:// or https:// URL")]
    if "@" in urlsplit(url).netloc:
        return [Problem(field, _USERINFO_MESSAGE)]
    return []


def _path_problems(path: Any, field: str, base_origin: str | None) -> list[Problem]:
    """A path dlt will request: an absolute one (dlt asks urlparse for a
    scheme) must be on the base URL's origin, or the auth goes elsewhere."""
    if not isinstance(path, str):
        return []
    if path != path.strip() or any(ord(c) < 32 or ord(c) == 127 for c in path):
        return [
            Problem(field, "must not contain control characters or end in whitespace")
        ]
    if not urlsplit(path).scheme or not base_origin:
        return []
    if not _is_http_url(path) or origin(path) != base_origin:
        return [
            Problem(
                field,
                f"an absolute path must be on client.base_url's origin ({base_origin})",
            )
        ]
    if "@" in urlsplit(path).netloc:
        return [Problem(field, _USERINFO_MESSAGE)]
    return []


def _endpoint_problems(
    endpoint: dict[str, Any],
    prefix: str,
    path_field: str,
    names: set[str],
    base_origin: str | None,
    allowed_origins: set[str],
) -> list[Problem]:
    problems = []
    for param, value in (endpoint.get("params") or {}).items():
        if isinstance(value, dict) and value.get("type") == "resolve":
            target = value.get("resource")
            if target not in names:
                problems.append(
                    Problem(
                        f"{prefix}.params.{param}.resource",
                        f"names no resource of this pipeline ({target!r})",
                    )
                )
    path = endpoint.get("path")
    if isinstance(path, str):
        for target in _PLACEHOLDER_RE.findall(path):
            if target not in names:
                problems.append(
                    Problem(
                        path_field,
                        f"{{resources.{target}...}} names no resource of this pipeline",
                    )
                )
        problems += _path_problems(path, path_field, base_origin)
    auth = endpoint.get("auth")
    if isinstance(auth, dict) and "access_token_url" in auth:
        field = f"{prefix}.auth.access_token_url"
        url_problems = _url_problems(auth["access_token_url"], field)
        problems += url_problems
        if not url_problems and origin(auth["access_token_url"]) not in allowed_origins:
            # The secrets' origins are base_url's and client.auth's token
            # endpoint's; a token endpoint of its own would get secrets that
            # were never entered for it.
            problems.append(
                Problem(
                    field,
                    "must be on client.base_url's origin or on client.auth's"
                    " access_token_url origin",
                )
            )
    return problems


def _resource_name(resource: Any) -> str:
    if isinstance(resource, str):
        return resource
    return str(resource.get("name", ""))


def _disposition(resource: Any, pipeline_disposition: str) -> str:
    own = resource.get("write_disposition") if isinstance(resource, dict) else None
    if isinstance(own, dict):
        return str(own.get("disposition", ""))
    if isinstance(own, str):
        return own
    return pipeline_disposition or "append"


def _is_http_url(url: str) -> bool:
    try:
        parts = urlsplit(url)
        parts.port  # noqa: B018 — raises on a port that is not a number
    except ValueError:
        return False
    return parts.scheme.lower() in ("http", "https") and bool(parts.hostname)


def origin(url: str) -> str:
    """``scheme://host[:port]``, lowercase, the default port left out."""
    parts = urlsplit(url)
    scheme = parts.scheme.lower()
    host = (parts.hostname or "").lower()
    if ":" in host:
        host = f"[{host}]"
    port = parts.port
    if port is None or (scheme, port) in (("http", 80), ("https", 443)):
        return f"{scheme}://{host}"
    return f"{scheme}://{host}:{port}"


# -- secrets ---------------------------------------------------------------


def _is_ref(value: Any) -> bool:
    return isinstance(value, dict) and len(value) == 1 and "$secret" in value


def _walk_refs(value: Any) -> Iterator[str]:
    if _is_ref(value):
        yield str(value["$secret"])
    elif isinstance(value, dict):
        for item in value.values():
            yield from _walk_refs(item)
    elif isinstance(value, list):
        for item in value:
            yield from _walk_refs(item)


def secret_names(source_config: Any) -> list[str]:
    """The names the config references, in order of first use."""
    return list(dict.fromkeys(_walk_refs(source_config)))


def secret_origins(source_config: dict[str, Any]) -> set[str]:
    """The origins this config sends its secrets to: base_url's, and
    client.auth's token endpoint's. An endpoint's own auth may only use these
    (rule_problems), so the set is the one workspace-api stores."""
    out = {origin(source_config["client"]["base_url"])}
    auth = source_config["client"].get("auth")
    if isinstance(auth, dict) and isinstance(auth.get("access_token_url"), str):
        out.add(origin(auth["access_token_url"]))
    return out


def check_credentials(
    source_config: dict[str, Any],
    credentials: Any,
) -> dict[str, str]:
    """The secrets a checked config needs, or :class:`RestApiConfigError`.

    A run and a probe alike: if the config references a secret, every origin
    it would send one to must be among ``origins``.
    """
    credentials = credentials or {}
    if not isinstance(credentials, dict) or set(credentials) - {"secrets", "origins"}:
        raise RestApiConfigError([Problem("", _CREDENTIALS_SHAPE_MESSAGE)])
    raw = credentials.get("secrets") or {}
    if not isinstance(raw, dict):
        raise RestApiConfigError([Problem("", _CREDENTIALS_SHAPE_MESSAGE)])

    problems: list[Problem] = []
    secrets: dict[str, str] = {}
    for name, value in raw.items():
        if isinstance(value, str) and not value:
            problems.append(Problem(f"secrets.{name}", "is empty"))
        elif isinstance(value, str):
            secrets[name] = value
        elif isinstance(value, dict) and "connection_id" in value:
            problems.append(
                Problem(
                    f"secrets.{name}", "connection-backed secrets are not supported yet"
                )
            )
        else:
            problems.append(Problem(f"secrets.{name}", "must be a string"))

    names = secret_names(source_config)
    for name in names:
        if name not in raw:
            problems.append(
                Problem(
                    f"secrets.{name}",
                    f"is referenced by the config but has no value; enter the"
                    f" secret {name!r} in the Console",
                )
            )
    if problems:
        raise RestApiConfigError(problems)

    if names:
        entered = credentials.get("origins") or []
        entered = {str(o) for o in entered} if isinstance(entered, list) else set()
        moved = sorted(secret_origins(source_config) - entered)
        if moved:
            raise RestApiConfigError(
                [
                    Problem(
                        "",
                        "rest_api: the secrets of this pipeline were entered for"
                        f" {', '.join(sorted(entered)) or 'no address'}; its"
                        f" {_moved_field(source_config, moved[0])} now points at"
                        f" {moved[0]}. Re-enter the secrets in the Console to use"
                        " them there.",
                    )
                ]
            )
    return secrets


def _moved_field(source_config: dict[str, Any], moved: str) -> str:
    if origin(source_config["client"]["base_url"]) == moved:
        return "base_url"
    return "access_token_url"


def resolve_secrets(value: Any, secrets: dict[str, str]) -> Any:
    """A copy of ``value`` with each ``{"$secret": name}`` replaced by its value."""
    if _is_ref(value):
        return secrets[str(value["$secret"])]
    if isinstance(value, dict):
        return {k: resolve_secrets(v, secrets) for k, v in value.items()}
    if isinstance(value, list):
        return [resolve_secrets(v, secrets) for v in value]
    return value


def scrubbable(credentials: dict[str, Any]) -> dict[str, Any]:
    """The credentials to scrub error text with: without ``origins``, which
    are addresses, not secrets — scrubbing them would hide the base URL from
    every error message."""
    return {k: v for k, v in credentials.items() if k != "origins"}


# -- write disposition -----------------------------------------------------


def pipeline_disposition(write_disposition: str, merge_strategy: str = "") -> Any:
    """The pipeline's disposition as dlt takes it."""
    if write_disposition == "merge" and merge_strategy:
        return {"disposition": "merge", "strategy": merge_strategy}
    return write_disposition


def inject_write_disposition(
    source_config: dict[str, Any], write_disposition: str, merge_strategy: str = ""
) -> dict[str, Any]:
    """A copy with the pipeline's disposition as ``resource_defaults``'s, so a
    resource's own ``write_disposition`` overrides it (dlt merges defaults into
    each resource one key deep)."""
    out = copy.deepcopy(source_config)
    if write_disposition:
        defaults = dict(out.get("resource_defaults") or {})
        defaults["write_disposition"] = pipeline_disposition(
            write_disposition, merge_strategy
        )
        out["resource_defaults"] = defaults
    return out


# -- all of it -------------------------------------------------------------


def prepare(
    source_config: Any,
    credentials: Any,
    write_disposition: str = "",
    merge_strategy: str = "",
) -> dict[str, Any]:
    """Check everything, then return the dict to hand to ``rest_api_source``."""
    check_config(source_config, write_disposition, merge_strategy)
    secrets = check_credentials(source_config, credentials)
    resolved = resolve_secrets(source_config, secrets)
    return inject_write_disposition(resolved, write_disposition, merge_strategy)
