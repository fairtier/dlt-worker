"""Noticing when dlt read only the first page of a rest_api resource.

A resource with no paginator (none on the endpoint, in ``resource_defaults``
or on ``client``, or ``"auto"``) makes dlt guess one from the first response.
When it cannot, it falls back to a single page and only logs a warning
(``RESTClient.detect_paginator``, dlt 1.33): the run succeeds with a fraction
of the data. The guided form never writes ``auto``; a config written by hand
can still leave the paginator out.

:func:`observe` records that fallback per resource into a
:class:`FallbackWatch` during a run, and :meth:`FallbackWatch.warnings`
returns them as run warnings (code ``paginator_fallback``): the runner puts
them in the run report, which carries them to the Console, logs them and adds
a span event.
"""

from __future__ import annotations

import re
from collections.abc import Generator
from contextlib import contextmanager
from typing import Any
from urllib.parse import urlsplit

from dlt_worker.api_client import RunWarning

# The run warning's code: stable, the Console words it itself.
CODE = "paginator_fallback"

_PLACEHOLDER = re.compile(r"\{[^}]*\}")


def fallback_warning(resource: str) -> str:
    """What the user reads for one resource that fell back to a single page."""
    return (
        f"resource {resource!r}: no paginator is set and dlt could not detect one,"
        " so only the first page was read. Set a paginator on the resource's"
        ' endpoint or on client (use "single_page" if the API returns everything'
        " at once)."
    )


class FallbackWatch:
    """Which resources fell back to a single page, matched by request path.

    Two resources with the same path template (different params) are both
    named when either falls back: the request path cannot tell them apart.
    """

    def __init__(self, source_config: dict[str, Any]) -> None:
        base = str(source_config["client"]["base_url"])
        self._matchers: list[tuple[str, re.Pattern[str]]] = []
        for resource in source_config["resources"]:
            name, path = _name_and_path(resource)
            full = path if _is_absolute(path) else _join(base, path)
            template = urlsplit(full).path
            pattern = "".join(
                "[^/]+" if part.startswith("{") else re.escape(part)
                for part in _split_placeholders(template)
            )
            self._matchers.append((name, re.compile(pattern.rstrip("/") + "/?")))
        self._resources: list[str] = []

    def record(self, url: str) -> None:
        path = urlsplit(url).path
        names = [n for n, rx in self._matchers if rx.fullmatch(path)]
        for name in names or [f"(request to {path})"]:
            if name not in self._resources:
                self._resources.append(name)

    @property
    def resources(self) -> list[str]:
        return list(self._resources)

    def warnings(self) -> list[RunWarning]:
        """One run warning per resource that fell back, code
        ``paginator_fallback``, the resource name in ``params``."""
        return [
            RunWarning(
                code=CODE,
                message=fallback_warning(name),
                params={"resource": name},
            )
            for name in self._resources
        ]


def _name_and_path(resource: Any) -> tuple[str, str]:
    if isinstance(resource, str):
        return resource, resource
    name = str(resource.get("name", ""))
    endpoint = resource.get("endpoint")
    if isinstance(endpoint, str):
        return name, endpoint
    if isinstance(endpoint, dict) and isinstance(endpoint.get("path"), str):
        return name, endpoint["path"]
    return name, name


def _is_absolute(path: str) -> bool:
    return path.lower().startswith(("http://", "https://"))


def _join(base: str, path: str) -> str:
    # dlt's join_url: one slash between the two, whatever each side has.
    return base.rstrip("/") + "/" + path.lstrip("/")


def _split_placeholders(template: str) -> list[str]:
    parts: list[str] = []
    last = 0
    for match in _PLACEHOLDER.finditer(template):
        parts.append(template[last : match.start()])
        parts.append(match.group(0))
        last = match.end()
    parts.append(template[last:])
    return [p for p in parts if p]


@contextmanager
def observe(watch: FallbackWatch) -> Generator[FallbackWatch]:
    """Record dlt's single-page fallbacks into ``watch`` while the block runs.

    Wraps ``RESTClient.detect_paginator``: dlt falls back exactly when it
    returns a ``SinglePagePaginator`` for a response whose data is a list
    (the case it warns about). A run is one child process, so patching the
    class for the duration of the run touches nothing else. One watch can be
    observed through several blocks (a run that resumed runs dlt twice).
    """
    from dlt.sources.helpers.rest_client.client import RESTClient
    from dlt.sources.helpers.rest_client.paginators import SinglePagePaginator

    original = RESTClient.detect_paginator

    def detect(self: Any, response: Any, data: Any) -> Any:
        paginator = original(self, response, data)
        if isinstance(paginator, SinglePagePaginator) and isinstance(data, list):
            watch.record(str(response.url))
        return paginator

    RESTClient.detect_paginator = detect
    try:
        yield watch
    finally:
        RESTClient.detect_paginator = original
