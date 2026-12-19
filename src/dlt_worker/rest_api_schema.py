"""The JSON Schema of a rest_api pipeline's ``source_config``, generated from dlt.

A rest_api ``source_config`` IS a dlt ``RESTAPIConfig``
(``dlt/sources/rest_api/typing.py``), written as JSON. Its schema is not written
by hand: this module walks dlt's TypedDicts and ``Literal`` enums from
``RESTAPIConfig`` down, then lays FairTier's rules over the result:

* only what JSON can say: callables, class instances (``DltResource``,
  ``requests.Session``, paginator and auth objects) and bare-string auth are
  left out; ``null`` is accepted only in paginator configs, where it differs
  from an absent key (``total_path: null`` is "no total");
* URLs, paths and resource names may not carry whitespace or control
  characters at their ends (dlt strips them, an origin check would not), and
  a path may not start with a placeholder;
* fields dlt would otherwise resolve from the worker's own configuration, or
  crash without, are required (auth credentials, a resource's ``name``, an
  offset paginator's ``limit``);
* ``{"$secret": "<name>"}`` references are accepted wherever dlt takes a
  string, except where the value is an address, a name or a path the worker
  must read before any secret is resolved (``client.base_url``,
  ``access_token_url``, a resource's ``name``, ``endpoint.path``,
  ``data_selector``, paginator fields, ``primary_key``, ``write_disposition``,
  ``resolve`` bindings);
* a credential has to be a reference: the secret fields of every auth type,
  and every header or param whose name is ``authorization`` or contains
  ``key``, ``token``, ``secret`` or ``password``;
* refused: ``processing_steps``, ``session``, ``table_format``,
  ``file_format``, ``resource_defaults.write_disposition`` (the worker injects
  the pipeline's), callable response actions, the deprecated ``json_response``
  paginator, and merge strategies other than ``upsert`` and ``insert-only``;
* paginator, auth, write disposition and param bindings are chosen by their
  ``type`` (``disposition``) with ``if``/``then``, so an error names the field
  that is wrong rather than "no subschema matched".

The output is JSON Schema draft 2020-12 with RE2-compatible patterns only: it
is vendored and validated in Go (workspace-api) as well as here.

``uv run python -m dlt_worker.rest_api_schema`` rewrites the committed file;
``tests/test_rest_api_schema.py`` fails when it differs from what the installed
dlt generates, so a dlt bump that changes the config surface is noticed.
"""

from __future__ import annotations

import collections.abc
import datetime
import json
import sys
from pathlib import Path
from typing import Any, Literal, Union, get_args, get_origin, get_type_hints

from typing_extensions import is_typeddict

SCHEMA_PATH = Path(__file__).parent / "schemas" / "rest_api_source_config.schema.json"

SECRET_NAME_PATTERN = "^[A-Za-z_][A-Za-z0-9_]{0,63}$"

# A header or param with such a name carries a credential, so its value has to
# be a $secret reference. Case-insensitive by character class: RE2 and ECMA
# both read this the same, (?i) they do not.
#
# Matched (unanchored search):
# - authorization, proxy-authorization, cookie: the whole name;
# - key, token, secret, password: anywhere in the name;
# - auth as a name part of its own: X-Auth, x_auth_token, x.auth, authKey,
#   AuthToken, myAuth — not author, authority, oauth_callback, OAuth, XAuth.
#   Name parts are split on "-", "_", "." and where a lowercase ASCII letter
#   is followed by an uppercase one, so the part is spelled with no
#   lower-to-upper step inside it (auth, Auth, AUth, AUTh, AUTH; not aUth).
#   With no lookaround (RE2), the boundary characters are matched
#   themselves, which a search allows:
#     start: ^ or [-_.] before it, or a lowercase letter before an uppercase A
#     end:   $ or [-_.] after it, or an uppercase letter after a lowercase h
#   giving the four start/end combinations below. $ means the end of the name
#   in every engine because names with control characters are refused
#   (CONTROL_CHAR_PATTERN; Python's $ would also match before a final newline).
_AUTH_ANY_END = "(AUTH|AUTh|AUth|Auth|auth)"
_AUTH_LOWER_H = "(AUTh|AUth|Auth|auth)"
_AUTH_PART = "|".join(
    [
        f"(^|[-_.]){_AUTH_ANY_END}($|[-_.])",
        f"(^|[-_.]){_AUTH_LOWER_H}[A-Z]",
        "[a-z]A(UTH|UTh|Uth|uth)($|[-_.])",
        "[a-z]A(UTh|Uth|uth)[A-Z]",
    ]
)
# What a header or param name must not contain: a control character.
CONTROL_CHAR_PATTERN = "[\\x00-\\x1f\\x7f]"
SENSITIVE_NAME_PATTERN = (
    "^[Aa][Uu][Tt][Hh][Oo][Rr][Ii][Zz][Aa][Tt][Ii][Oo][Nn]$"
    "|^[Pp][Rr][Oo][Xx][Yy]-[Aa][Uu][Tt][Hh][Oo][Rr][Ii][Zz][Aa][Tt][Ii][Oo][Nn]$"
    "|^[Cc][Oo][Oo][Kk][Ii][Ee]$"
    "|[Kk][Ee][Yy]|[Tt][Oo][Kk][Ee][Nn]|[Ss][Ee][Cc][Rr][Ee][Tt]"
    "|[Pp][Aa][Ss][Ss][Ww][Oo][Rr][Dd]"
    f"|{_AUTH_PART}"
)

# Fields refused wherever they appear.
_REFUSED_FIELDS = frozenset(
    {"processing_steps", "session", "table_format", "file_format"}
)

# The paginator config TypedDict for each paginator `type`. dlt maps types to
# classes, not to config dicts, so this table is ours; generation fails when
# dlt adds a type it does not cover.
_PAGINATOR_CONFIGS = {
    "auto": "PaginatorTypeConfig",
    "single_page": "PaginatorTypeConfig",
    "json_link": "JSONLinkPaginatorConfig",
    "header_link": "HeaderLinkPaginatorConfig",
    "header_cursor": "HeaderCursorPaginatorConfig",
    "cursor": "JSONResponseCursorPaginatorConfig",
    "offset": "OffsetPaginatorConfig",
    "page_number": "PageNumberPaginatorConfig",
}
_REFUSED_PAGINATORS = ("json_response",)

_AUTH_CONFIGS = {
    "bearer": "BearerTokenAuthConfig",
    "api_key": "ApiKeyAuthConfig",
    "http_basic": "HttpBasicAuthConfig",
    "oauth2_client_credentials": "OAuth2ClientCredentialsConfig",
}

# Auth fields that hold the credential itself: a plain string is refused.
_FORCED_SECRET_FIELDS = {
    "BearerTokenAuthConfig": ("token",),
    "ApiKeyAuthConfig": ("api_key",),
    "HttpBasicAuthConfig": ("password",),
    "OAuth2ClientCredentialsConfig": ("client_secret", "access_token"),
}

MERGE_STRATEGIES = ("upsert", "insert-only")

# TypedDicts whose strings must all be plain values.
_PLAIN_DEFS = frozenset(
    {
        *_PAGINATOR_CONFIGS.values(),
        "ResolveParamConfig",
        "TWriteDispositionDict",
        "TMergeDispositionDict",
        "TReplaceDispositionDict",
        "TUpsertStrategyDict",
    }
)

# (TypedDict, field) whose strings must be plain values.
_PLAIN_FIELDS = frozenset(
    {
        ("ClientConfig", "base_url"),
        ("OAuth2ClientCredentialsConfig", "access_token_url"),
        ("EndpointResource", "name"),
        ("Endpoint", "path"),
        ("Endpoint", "data_selector"),
    }
)

# A URL: nothing JSON would read as whitespace or a control character,
# anywhere. dlt and requests strip leading whitespace, so " https://other.host"
# would slip past an origin check that reads the raw string.
URL_PATTERN = "^[^\\x00-\\x20\\x7f]+$"
# A path or a resource name (dlt's path when there is no endpoint): no control
# characters, no whitespace at either end, and not starting with a
# placeholder, whose value comes from an API response and could be a whole
# URL on another host.
PATH_PATTERN = "^[^\\x00-\\x20\\x7f{]([^\\x00-\\x1f\\x7f]*[^\\x00-\\x20\\x7f])?$"

# Strings where null is accepted, as dlt's Optional: only in paginator
# configs, where null and an absent key differ (a total_path of null is "there
# is no total", an absent one is dlt's default "total"). Elsewhere null breaks
# dlt (a null path, method or json) or means nothing an absent key does not.
_NULL_DEFS = frozenset(_PAGINATOR_CONFIGS.values())

# Required beyond what dlt's TypedDicts say: a missing field here is not "use
# a default" but "dlt resolves it from the worker's own config", or a crash.
_REQUIRED = {
    "BearerTokenAuthConfig": ("token",),
    "ApiKeyAuthConfig": ("api_key", "type"),
    "OAuth2ClientCredentialsConfig": (
        "access_token_url",
        "client_id",
        "client_secret",
        "type",
    ),
    "EndpointResource": ("name",),
    "OffsetPaginatorConfig": ("limit", "type"),
}
# Paginator types that cannot be written as a bare string (they need a field).
_NO_SHORTHAND_PAGINATORS = ("offset",)

# Fields whose strings must be plain values wherever they appear.
_PLAIN_FIELD_NAMES = frozenset({"primary_key", "merge_key"})


def _without_null(schema: dict[str, Any]) -> dict[str, Any] | None:
    """``schema`` minus its null branch (dlt's Optional)."""
    kind = schema.get("type")
    if kind == "null":
        return None
    if isinstance(kind, list) and "null" in kind:
        rest = [k for k in kind if k != "null"]
        branches = [
            b for b in schema.get("allOf", []) if b.get("if") != {"type": "null"}
        ]
        if len(rest) == 1:
            for branch in branches:
                if branch["if"] == {"type": rest[0]}:
                    return branch["then"]
            return {k: v for k, v in schema.items() if k != "allOf"} | {"type": rest[0]}
        out = dict(schema, type=rest)
        if branches:
            out["allOf"] = branches
        return out
    return schema


def _ref(name: str) -> dict[str, Any]:
    return {"$ref": f"#/$defs/{name}"}


class _Generator:
    def __init__(self) -> None:
        self.defs: dict[str, Any] = {}

    # -- types ------------------------------------------------------------

    def convert(self, t: Any, plain: bool) -> dict[str, Any] | None:
        """JSON Schema for a Python type, or None when JSON cannot express it."""
        origin, args = get_origin(t), get_args(t)
        if t is Any:
            return _ref("AnyValue")
        if t is str:
            return {"type": "string"} if plain else _ref("StringOrSecret")
        if t is bool:
            return {"type": "boolean"}
        if t is int:
            return {"type": "integer"}
        if t is float:
            return {"type": "number"}
        if t is type(None):
            # Optional[X] takes null, as dlt does: for some fields null and an
            # absent key differ (a paginator's total_path: absent is dlt's
            # default "total", null is "there is no total").
            return {"type": "null"}
        if t in (datetime.date, datetime.datetime) or (
            isinstance(t, type) and t.__module__.startswith("pendulum")
        ):
            return {"type": "string"} if plain else _ref("StringOrSecret")
        if origin is Literal:
            return {"enum": list(args)}
        if origin is Union and Any in args:
            # dlt says "anything" (columns: a pydantic model is Any here).
            return _ref("AnyValue")
        if origin is Union:
            return self._union([self.convert(a, plain) for a in args])
        if origin in (list, collections.abc.Sequence):
            item = self.convert(args[0], plain) if args else {}
            return {"type": "array", "items": item if item is not None else {}}
        if origin in (dict, collections.abc.Mapping):
            value = self.convert(args[1], plain) if len(args) == 2 else None
            return {
                "type": "object",
                "additionalProperties": value if value is not None else {},
            }
        if is_typeddict(t):
            return _ref(self.typeddict(t))
        if origin in (collections.abc.Callable, type) or isinstance(t, type):
            # Callables, classes (resources, sessions, paginator and auth
            # instances, compiled JSON paths), typing.Type[...]: not JSON.
            return None
        raise TypeError(f"rest_api schema: no JSON form for {t!r}")

    def _union(self, members: list[dict[str, Any] | None]) -> dict[str, Any] | None:
        """One schema per JSON type, chosen by ``if``/``then`` on the type, so
        a validator reports the error of the branch that applies."""
        by_type: dict[str, dict[str, Any]] = {}
        enums: list[Any] = []
        for member in members:
            if member is None:
                continue
            if set(member) == {"enum"}:
                enums.extend(v for v in member["enum"] if v not in enums)
                continue
            kind = self._json_type(member)
            if kind == "number" and kind in by_type:
                # int | float is a number.
                member = {"type": "number"}
            elif kind in by_type and by_type[kind] != member:
                raise TypeError(
                    f"rest_api schema: two {kind} forms in one union; add an overlay"
                )
            by_type[kind] = member
        if enums and "string" not in by_type:
            by_type["string"] = {"type": "string", "enum": enums}
            # A plain string already admits every string literal.
        if not by_type:
            return None
        if len(by_type) == 1:
            return next(iter(by_type.values()))
        schema: dict[str, Any] = {"type": sorted(by_type)}
        branches = []
        for kind in sorted(by_type):
            member = by_type[kind]
            if member == {"type": kind}:
                continue
            branches.append({"if": {"type": kind}, "then": member})
        if branches:
            schema["allOf"] = branches
        return schema

    def _json_type(self, schema: dict[str, Any]) -> str:
        if "$ref" in schema:
            name = schema["$ref"].rsplit("/", 1)[1]
            if name == "StringOrSecret":
                return "string"
            return "object"
        kind = schema.get("type")
        if isinstance(kind, str):
            return "number" if kind == "integer" else kind
        raise TypeError(f"rest_api schema: cannot place {schema!r} in a union")

    # -- TypedDicts -------------------------------------------------------

    def typeddict(self, t: Any, name: str | None = None) -> str:
        name = name or t.__name__
        if name in self.defs:
            return name
        self.defs[name] = None  # recursion guard
        hints = get_type_hints(t)
        properties: dict[str, Any] = {}
        for field, hint in hints.items():
            if field in _REFUSED_FIELDS:
                continue
            override = self._override(name, field)
            if override is not None:
                properties[field] = override
                continue
            plain = (
                name in _PLAIN_DEFS
                or (name, field) in _PLAIN_FIELDS
                or field in _PLAIN_FIELD_NAMES
            )
            schema = self.convert(hint, plain)
            if schema is not None and name not in _NULL_DEFS:
                schema = _without_null(schema)
            if schema is None:
                continue
            properties[field] = schema
        required = sorted(
            (set(t.__required_keys__) | set(_REQUIRED.get(name, ())))
            & properties.keys()
        )
        definition: dict[str, Any] = {
            "type": "object",
            "properties": properties,
            "additionalProperties": False,
        }
        if required:
            definition["required"] = required
        self.defs[name] = definition
        return name

    def _override(self, owner: str, field: str) -> dict[str, Any] | None:
        if (owner, field) in (
            ("ClientConfig", "base_url"),
            ("OAuth2ClientCredentialsConfig", "access_token_url"),
        ):
            return {"type": "string", "pattern": URL_PATTERN}
        if (owner, field) in (("Endpoint", "path"), ("EndpointResource", "name")):
            return {"type": "string", "pattern": PATH_PATTERN}
        if field == "write_disposition":
            return _ref("WriteDisposition")
        if field == "paginator" and owner in ("ClientConfig", "Endpoint"):
            return _ref("Paginator")
        if field == "auth" and owner in ("ClientConfig", "Endpoint"):
            return _ref("Auth")
        if field == "headers" and owner == "ClientConfig":
            return _ref("Headers")
        if field == "headers" and owner == "Endpoint":
            return _ref("Headers")
        if field == "params" and owner == "Endpoint":
            return _ref("Params")
        if field == "endpoint" and owner in (
            "EndpointResourceBase",
            "EndpointResource",
        ):
            return {
                "type": ["object", "string"],
                "allOf": [
                    {"if": {"type": "object"}, "then": _ref("Endpoint")},
                    {"if": {"type": "string"}, "then": {"pattern": PATH_PATTERN}},
                ],
            }
        if field in _FORCED_SECRET_FIELDS.get(owner, ()):
            return _ref("SecretRef")
        if owner == "ResponseActionDict" and field == "action":
            # In JSON an action can only be dlt's string action; callables
            # are Python-only.
            return {"type": "string"}
        return None

    # -- the hand-made parts ----------------------------------------------

    def build(self) -> dict[str, Any]:
        from dlt.common.schema import typing as schema_typing
        from dlt.sources.rest_api import typing as rest_typing

        self._check_dlt_enums(rest_typing, schema_typing)

        self.defs["SecretRef"] = {
            "description": 'A reference to a secret of the pipeline: {"$secret": "<name>"}.',
            "type": "object",
            "properties": {
                "$secret": {"type": "string", "pattern": SECRET_NAME_PATTERN}
            },
            "required": ["$secret"],
            "additionalProperties": False,
        }
        self.defs["StringOrSecret"] = {
            "type": ["object", "string"],
            "allOf": [{"if": {"type": "object"}, "then": _ref("SecretRef")}],
        }
        # Any JSON value; an object with a "$secret" key must be a reference.
        self.defs["AnyValue"] = {
            "if": {"type": "object", "required": ["$secret"]},
            "then": _ref("SecretRef"),
            "else": {
                "additionalProperties": _ref("AnyValue"),
                "items": _ref("AnyValue"),
            },
        }
        self.defs["Headers"] = {
            "type": "object",
            "propertyNames": {"not": {"pattern": CONTROL_CHAR_PATTERN}},
            "patternProperties": {SENSITIVE_NAME_PATTERN: _ref("SecretRef")},
            "additionalProperties": _ref("StringOrSecret"),
        }
        self._paginator(rest_typing)
        self._auth(rest_typing)
        self._params(rest_typing)
        self._write_disposition(schema_typing)

        self.typeddict(rest_typing.Endpoint)
        client = self.typeddict(rest_typing.ClientConfig)
        resource = self.typeddict(rest_typing.EndpointResource)
        base = self.typeddict(rest_typing.EndpointResourceBase)
        defaults = dict(self.defs[base])
        defaults["properties"] = {
            k: v for k, v in defaults["properties"].items() if k != "write_disposition"
        }
        # dlt merges a default endpoint as a dict only.
        defaults["properties"]["endpoint"] = _ref("Endpoint")
        self.defs["ResourceDefaults"] = defaults

        top = get_type_hints(rest_typing.RESTAPIConfig)
        if set(top) != {"client", "resources", "resource_defaults"}:
            raise TypeError(
                f"rest_api schema: RESTAPIConfig keys changed: {sorted(top)}"
            )

        from importlib.metadata import version

        return {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "$id": "https://github.com/fairtier/dlt-worker/rest_api_source_config.schema.json",
            "$comment": (
                f"Generated from dlt {version('dlt')} by "
                "`uv run python -m dlt_worker.rest_api_schema`. Do not edit."
            ),
            "title": "rest_api source_config (a dlt RESTAPIConfig)",
            "type": "object",
            "properties": {
                "client": _ref(client),
                "resources": {
                    "type": "array",
                    "minItems": 1,
                    "items": {
                        "type": ["object", "string"],
                        "allOf": [
                            {"if": {"type": "object"}, "then": _ref(resource)},
                            {
                                "if": {"type": "string"},
                                "then": {"pattern": PATH_PATTERN},
                            },
                        ],
                    },
                },
                "resource_defaults": _ref("ResourceDefaults"),
            },
            "required": ["client", "resources"],
            "additionalProperties": False,
            "$defs": {k: self.defs[k] for k in sorted(self.defs)},
        }

    def _check_dlt_enums(self, rest_typing: Any, schema_typing: Any) -> None:
        paginators = set(get_args(rest_typing.PaginatorType))
        known = set(_PAGINATOR_CONFIGS) | set(_REFUSED_PAGINATORS)
        if paginators != known:
            raise TypeError(
                f"rest_api schema: dlt paginator types changed: {sorted(paginators ^ known)}"
            )
        auths = set(get_args(rest_typing.AuthType))
        if auths != set(_AUTH_CONFIGS):
            raise TypeError(
                f"rest_api schema: dlt auth types changed: {sorted(auths ^ set(_AUTH_CONFIGS))}"
            )
        strategies = set(get_args(schema_typing.TLoaderMergeStrategy))
        if not set(MERGE_STRATEGIES) <= strategies:
            raise TypeError("rest_api schema: dlt merge strategies changed")

    def _by_type(
        self,
        key: str,
        configs: dict[str, str],
        types: list[str],
        *,
        type_required: bool = True,
    ) -> dict[str, Any]:
        branches = []
        for kind, def_name in configs.items():
            condition: dict[str, Any] = {"properties": {key: {"const": kind}}}
            if type_required:
                condition["required"] = [key]
            branches.append({"if": condition, "then": _ref(def_name)})
        schema: dict[str, Any] = {
            "type": "object",
            "properties": {key: {"enum": types}},
            "allOf": branches,
        }
        if type_required:
            schema["required"] = [key]
        return schema

    def _paginator(self, rest_typing: Any) -> None:
        for def_name in set(_PAGINATOR_CONFIGS.values()):
            self.typeddict(getattr(rest_typing, def_name))
        types = [
            t for t in get_args(rest_typing.PaginatorType) if t in _PAGINATOR_CONFIGS
        ]
        # The type alone ("single_page") or an object with a type.
        obj = self._by_type("type", _PAGINATOR_CONFIGS, types)
        shorthand = [t for t in types if t not in _NO_SHORTHAND_PAGINATORS]
        self.defs["Paginator"] = {
            "type": ["object", "string"],
            "allOf": [
                {"if": {"type": "string"}, "then": {"enum": shorthand}},
                {"if": {"type": "object"}, "then": obj},
            ],
        }

    def _auth(self, rest_typing: Any) -> None:
        for def_name in _AUTH_CONFIGS.values():
            self.typeddict(getattr(rest_typing, def_name))
        types = list(get_args(rest_typing.AuthType))
        schema = self._by_type("type", _AUTH_CONFIGS, types, type_required=True)
        # dlt's one shorthand: {"token": ...} without a type is bearer.
        bearer_if = schema["allOf"][0]["if"]
        bearer_if.pop("required")
        schema.pop("required")
        # A bare-string auth ("bearer") carries no credential: refused by
        # "type": "object".
        self.defs["Auth"] = schema

    def _params(self, rest_typing: Any) -> None:
        self.typeddict(rest_typing.ResolveParamConfig)
        self.typeddict(rest_typing.IncrementalParamConfig)
        binding = self._by_type(
            "type",
            {
                "resolve": "ResolveParamConfig",
                "incremental": "IncrementalParamConfig",
            },
            list(get_args(rest_typing.ParamBindType)),
        )
        is_binding = {
            "type": "object",
            "properties": {"type": {"enum": list(get_args(rest_typing.ParamBindType))}},
            "required": ["type"],
        }
        self.defs["ParamBinding"] = binding
        self.defs["Params"] = {
            "type": "object",
            "propertyNames": {"not": {"pattern": CONTROL_CHAR_PATTERN}},
            "patternProperties": {
                SENSITIVE_NAME_PATTERN: {
                    "if": is_binding,
                    "then": _ref("ParamBinding"),
                    "else": _ref("SecretRef"),
                }
            },
            "additionalProperties": {
                "if": is_binding,
                "then": _ref("ParamBinding"),
                "else": _ref("AnyValue"),
            },
        }

    def _write_disposition(self, schema_typing: Any) -> None:
        dispositions = list(get_args(schema_typing.TWriteDisposition))
        for td in (
            schema_typing.TWriteDispositionDict,
            schema_typing.TReplaceDispositionDict,
            schema_typing.TMergeDispositionDict,
            schema_typing.TUpsertStrategyDict,
        ):
            self.typeddict(td)
        # dlt types `strategy` as every strategy; Iceberg on the filesystem
        # destination takes upsert and insert-only.
        for name in ("TMergeDispositionDict", "TUpsertStrategyDict"):
            self.defs[name]["properties"]["strategy"] = {"enum": list(MERGE_STRATEGIES)}
        self.defs["TUpsertStrategyDict"]["properties"]["strategy"] = {"const": "upsert"}
        self.defs["TMergeDispositionDict"]["properties"]["disposition"] = {
            "const": "merge"
        }
        self.defs["TReplaceDispositionDict"]["properties"]["disposition"] = {
            "const": "replace"
        }
        merge = {
            "properties": {"disposition": {"const": "merge"}},
            "required": ["disposition"],
        }
        replace = {
            "properties": {"disposition": {"const": "replace"}},
            "required": ["disposition"],
        }
        upsert = {
            "properties": {
                "disposition": {"const": "merge"},
                "strategy": {"const": "upsert"},
            },
            "required": ["disposition", "strategy"],
        }
        self.defs["WriteDisposition"] = {
            "type": ["object", "string"],
            "allOf": [
                {"if": {"type": "string"}, "then": {"enum": dispositions}},
                {
                    "if": {"type": "object"},
                    "then": {
                        "type": "object",
                        "properties": {
                            "disposition": {"enum": dispositions},
                        },
                        "required": ["disposition"],
                        # upsert, other merge, replace, the rest: one chain.
                        "if": upsert,
                        "then": _ref("TUpsertStrategyDict"),
                        "else": {
                            "if": merge,
                            "then": _ref("TMergeDispositionDict"),
                            "else": {
                                "if": replace,
                                "then": _ref("TReplaceDispositionDict"),
                                "else": _ref("TWriteDispositionDict"),
                            },
                        },
                    },
                },
            ],
        }


def generate() -> dict[str, Any]:
    """The schema the installed dlt yields, with FairTier's overlay."""
    return _Generator().build()


def render(schema: dict[str, Any]) -> str:
    """The committed file's exact text."""
    return json.dumps(schema, indent=2, ensure_ascii=False) + "\n"


def load() -> dict[str, Any]:
    """The committed schema."""
    return json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))


def main() -> int:
    SCHEMA_PATH.parent.mkdir(parents=True, exist_ok=True)
    SCHEMA_PATH.write_text(render(generate()), encoding="utf-8")
    print(f"wrote {SCHEMA_PATH}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
