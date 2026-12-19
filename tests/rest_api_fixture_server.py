"""A small JSON API on 127.0.0.1 for rest_api tests (stdlib http.server).

- ``GET /orders``: cursor pagination (``starting_after``, ``data[-1].id``,
  ``has_more``), filtered by ``updated_since`` (>=), each order with a nested
  list ``lines``;
- ``GET /orders/<id>/items``: an order's items, each with a nested list
  ``tags``;
- ``GET /plain``: a bare JSON list, the shape dlt cannot find a paginator for.

Every endpoint wants ``X-API-Key: <API_KEY>``; a wrong key gets a 401 whose
body quotes the key it was sent, as careless APIs do, so scrubbing is tested.
"""

from __future__ import annotations

import json
import threading
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlsplit

API_KEY = "fixture-api-key-0451"
PAGE_SIZE = 2


@dataclass
class FixtureAPI:
    orders: dict[int, dict[str, Any]] = field(default_factory=dict)
    requests: list[str] = field(default_factory=list)
    base_url: str = ""

    def put_order(self, order_id: int, version: str, updated_at: int) -> None:
        self.orders[order_id] = {
            "id": order_id,
            "version": version,
            "updated_at": updated_at,
            "lines": [{"sku": f"{order_id}-{n}", "version": version} for n in (0, 1)],
        }


def _handler(api: FixtureAPI) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            pass

        def _send(self, status: int, body: Any) -> None:
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self) -> None:
            api.requests.append(self.path)
            key = self.headers.get("X-API-Key", "")
            if key != API_KEY:
                self._send(401, {"error": f"invalid API key {key}"})
                return
            url = urlsplit(self.path)
            query = {k: v[0] for k, v in parse_qs(url.query).items()}
            parts = [p for p in url.path.split("/") if p]
            if parts == ["orders"]:
                since = int(query.get("updated_since", "0"))
                after = int(query.get("starting_after", "0"))
                rows = [
                    o
                    for i, o in sorted(api.orders.items())
                    if o["updated_at"] >= since and i > after
                ]
                page = rows[:PAGE_SIZE]
                self._send(200, {"data": page, "has_more": len(rows) > PAGE_SIZE})
            elif len(parts) == 3 and parts[0] == "orders" and parts[2] == "items":
                order = api.orders[int(parts[1])]
                self._send(
                    200,
                    [
                        {
                            "item_id": f"{order['id']}-{n}",
                            "version": order["version"],
                            "tags": [{"tag": f"t{n}"}, {"tag": "all"}],
                        }
                        for n in (0, 1)
                    ],
                )
            elif parts == ["plain"]:
                self._send(200, [{"id": 1}, {"id": 2}])
            else:
                self._send(404, {"error": "not found"})

    return Handler


@contextmanager
def serve() -> Generator[FixtureAPI]:
    api = FixtureAPI()
    server = ThreadingHTTPServer(("127.0.0.1", 0), _handler(api))
    api.base_url = f"http://127.0.0.1:{server.server_address[1]}/"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield api
    finally:
        server.shutdown()
        server.server_close()


def config(api: FixtureAPI) -> dict[str, Any]:
    """The rest_api source_config the tests run against ``api``."""
    return {
        "client": {
            "base_url": api.base_url,
            "auth": {
                "type": "api_key",
                "name": "X-API-Key",
                "location": "header",
                "api_key": {"$secret": "api_key"},
            },
            "paginator": {
                "type": "cursor",
                "cursor_path": "data[-1].id",
                "cursor_param": "starting_after",
                "has_more_path": "has_more",
            },
        },
        "resources": [
            {
                "name": "orders",
                "primary_key": "id",
                "endpoint": {
                    "path": "orders",
                    "data_selector": "data",
                    "incremental": {
                        "cursor_path": "updated_at",
                        "start_param": "updated_since",
                        "initial_value": 0,
                    },
                },
            },
            {
                "name": "order_items",
                "write_disposition": "append",
                "endpoint": {
                    "path": "orders/{resources.orders.id}/items",
                    "paginator": {"type": "single_page"},
                },
            },
        ],
    }


def credentials(api: FixtureAPI, key: str = API_KEY) -> dict[str, Any]:
    origin = api.base_url.rstrip("/")
    return {"secrets": {"api_key": key}, "origins": [origin]}
