"""CLI, localhost HTTP API, and MCP stdio tool return the same inventory results; HTTP is GET-only on loopback."""

from __future__ import annotations

import contextlib
import http.client
import io
import json
import socket
import tempfile
import threading
import unittest
import urllib.parse
from pathlib import Path
from typing import Any

from collector.bucket import CollectorBucket
from collector.cli import run
from collector.constants import INVENTORY_HTTP_HOST, INVENTORY_HTTP_PREFIX
from collector.inventory import InventoryError, make_item
from collector.inventory import InventoryStore as Store
from collector.inventory_api import InventoryHTTPServer, InventoryService, validate_bind_host
from collector.inventory_mcp import McpServer, tool_definitions

HANDLING = {"cui": False, "markings": [], "source_scope": "internal"}


def _item(item_id: str, name: str, **kw: Any) -> dict[str, Any]:
    params: dict[str, Any] = {
        "platform": "gdrive",
        "item_id": item_id,
        "instance": "https://drive.example.test",
        "name": name,
        "path": "Reports",
        "collection": "my-drive",
        "mime": "application/pdf",
        "size": 4,
        "profile": "alpha",
        "join_system": "gdrive",
        "join_id": item_id,
        **HANDLING,
    }
    params.update(kw)
    return make_item(**params)


class SurfaceBase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.bucket = CollectorBucket(Path(self._tmp.name) / "bucket")
        self.bucket.initialize()
        with Store(self.bucket).session("gdrive", "gdrive:my-drive", profile="alpha") as session:
            for item in (
                _item("f1", "Budget 2026.pdf", size=10),
                _item("f2", "Old budget.pdf", trashed=True),
                _item("f3", "notes.txt", mime="text/plain", collection="shared-with-me"),
                _item("f4", "secret.pdf", cui=True, markings=["CUI//SP-PRVCY"], source_scope="restricted"),
                _item("f5", "other.pdf", profile="beta"),
            ):
                session.upsert(item)
            session.sweep()
        with Store(self.bucket).session("jira", "jira:ALPHA", profile="alpha") as session:
            session.upsert(
                make_item(
                    platform="jira",
                    item_id="1001",
                    instance="https://jira.example.test",
                    name="spec.pdf",
                    collection="attachment",
                    container="ALPHA",
                    profile="alpha",
                    **HANDLING,
                )
            )
        self.service = InventoryService(self.bucket)

    def cli(self, *argv: str) -> Any:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(run(list(argv)), 0)
        return json.loads(out.getvalue())

    def cli_list(self, *flags: str) -> Any:
        return self.cli("inventory", "list", "--bucket", str(self.bucket.root), "--json", *flags)


class HttpBase(SurfaceBase):
    def start(self, service: InventoryService | None = None) -> InventoryHTTPServer:
        server = InventoryHTTPServer(service or self.service, port=0)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def stop() -> None:
            server.shutdown()
            server.server_close()
            thread.join(5)

        self.addCleanup(stop)
        return server

    def request(
        self, server: InventoryHTTPServer, method: str, path: str, *, host: str | None = None
    ) -> tuple[int, dict[str, str], Any]:
        port = server.server_address[1]
        conn = http.client.HTTPConnection(INVENTORY_HTTP_HOST, port, timeout=5)
        try:
            conn.putrequest(method, path, skip_host=True)
            conn.putheader("Host", host or f"{INVENTORY_HTTP_HOST}:{port}")
            conn.endheaders()
            resp = conn.getresponse()
            raw = resp.read()
            return resp.status, {k.lower(): v for k, v in resp.getheaders()}, (json.loads(raw) if raw else None)
        finally:
            conn.close()

    def get(self, server: InventoryHTTPServer, path: str) -> tuple[int, Any]:
        status, _, body = self.request(server, "GET", path)
        return status, body


class ParityTests(HttpBase):
    CASES: list[tuple[str, list[str], str]] = [
        ("list", [], ""),
        (
            "filter platform+mime",
            ["--platform", "gdrive", "--mime", "application/pdf"],
            "?platform=gdrive&mime=application%2Fpdf",
        ),
        ("trashed", ["--trashed"], "?trashed=true"),
        ("collection", ["--collection", "shared-with-me"], "?collection=shared-with-me"),
        ("paging", ["--limit", "2", "--offset", "1"], "?limit=2&offset=1"),
        ("state", ["--state", "observed"], "?state=observed"),
    ]

    def mcp_call(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        reply = McpServer(self.service).handle(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": arguments}}
        )
        assert reply is not None
        return reply["result"]

    def test_list_filters_and_paging_match_across_cli_http_and_mcp(self) -> None:
        server = self.start()
        for label, flags, query in self.CASES:
            with self.subTest(label):
                expected = self.cli_list(*flags)
                status, http_body = self.get(server, f"{INVENTORY_HTTP_PREFIX}{query}")
                self.assertEqual(status, 200)
                self.assertEqual(http_body, expected)
                args = dict(urllib.parse.parse_qsl(query.lstrip("?")))
                mcp = self.mcp_call(
                    "inventory_list", {k: (v == "true" if v in ("true", "false") else v) for k, v in args.items()}
                )
                self.assertFalse(mcp["isError"])
                self.assertEqual(mcp["structuredContent"], expected)
                self.assertEqual(json.loads(mcp["content"][0]["text"]), expected)

    def test_search_matches_across_surfaces(self) -> None:
        server = self.start()
        expected = self.cli("inventory", "search", "budget", "--bucket", str(self.bucket.root), "--json")
        self.assertEqual({i["item_id"] for i in expected["items"]}, {"f1", "f2"})
        status, body = self.get(server, f"{INVENTORY_HTTP_PREFIX}/search?q=budget")
        self.assertEqual((status, body), (200, expected))
        self.assertEqual(self.mcp_call("inventory_search", {"q": "budget"})["structuredContent"], expected)

    def test_get_matches_across_surfaces_and_unknown_is_missing_everywhere(self) -> None:
        server = self.start()
        expected = self.cli("inventory", "get", "gdrive", "f1", "--bucket", str(self.bucket.root))
        status, body = self.get(server, f"{INVENTORY_HTTP_PREFIX}/gdrive/f1")
        self.assertEqual((status, body), (200, expected))
        self.assertEqual(
            self.mcp_call("inventory_get", {"platform": "gdrive", "item_id": "f1"})["structuredContent"], expected
        )
        self.assertEqual(self.get(server, f"{INVENTORY_HTTP_PREFIX}/gdrive/nope")[0], 404)
        self.assertTrue(self.mcp_call("inventory_get", {"platform": "gdrive", "item_id": "nope"})["isError"])
        # Item IDs with slashes (Gmail message/attachment, dropbox paths) round-trip.
        with Store(self.bucket).session("dropbox", "dropbox:x:0") as session:
            session.upsert(make_item(platform="dropbox", item_id="sub dir/a b.pdf", name="a b.pdf", **HANDLING))
        quoted = urllib.parse.quote("sub dir/a b.pdf")
        status, body = self.get(server, f"{INVENTORY_HTTP_PREFIX}/dropbox/{quoted}")
        self.assertEqual((status, body["item_id"]), (200, "sub dir/a b.pdf"))

    def test_invalid_input_is_rejected_the_same_way(self) -> None:
        server = self.start()
        for query in (
            "?limit=0",
            "?limit=99999",
            "?offset=-1",
            "?platform=ftp",
            "?state=deleted",
            "?bogus=1",
            "?trashed=maybe",
            "?limit=1&limit=2",
        ):
            with self.subTest(query):
                self.assertEqual(self.get(server, f"{INVENTORY_HTTP_PREFIX}{query}")[0], 400)
        self.assertEqual(self.get(server, f"{INVENTORY_HTTP_PREFIX}/search")[0], 400)  # empty query
        self.assertTrue(self.mcp_call("inventory_list", {"limit": 0})["isError"])
        self.assertTrue(self.mcp_call("inventory_list", {"bogus": 1})["isError"])


class CuiAndProfileTests(HttpBase):
    def test_cui_hidden_by_default_and_cannot_be_requested_by_a_client(self) -> None:
        server = self.start()
        status, body = self.get(server, INVENTORY_HTTP_PREFIX)
        self.assertNotIn("f4", {i["item_id"] for i in body["items"]})
        self.assertEqual(self.get(server, f"{INVENTORY_HTTP_PREFIX}/gdrive/f4")[0], 404)
        for query in ("?include_cui=true", "?include-cui=1"):
            self.assertEqual(self.get(server, f"{INVENTORY_HTTP_PREFIX}{query}")[0], 400)
        found = self.get(server, f"{INVENTORY_HTTP_PREFIX}/search?q=secret")[1]
        self.assertEqual((found["total"], found["items"]), (0, []))
        mcp = McpServer(self.service).handle(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "inventory_list", "arguments": {"include_cui": True}},
            }
        )
        assert mcp is not None
        self.assertTrue(mcp["result"]["isError"])

    def test_operator_chosen_audience_serves_cui(self) -> None:
        server = self.start(InventoryService(self.bucket, include_cui=True))
        self.assertEqual(self.get(server, f"{INVENTORY_HTTP_PREFIX}/gdrive/f4")[0], 200)

    def test_profile_binding_scopes_every_surface(self) -> None:
        scoped = InventoryService(self.bucket, profile="beta")
        server = self.start(scoped)
        self.assertEqual([i["item_id"] for i in self.get(server, INVENTORY_HTTP_PREFIX)[1]["items"]], ["f5"])
        self.assertEqual(self.get(server, f"{INVENTORY_HTTP_PREFIX}/gdrive/f1")[0], 404)
        self.assertIsNone(scoped.get("gdrive", "f1"))


class HttpSafetyTests(HttpBase):
    def test_binds_only_loopback(self) -> None:
        server = self.start()
        self.assertEqual(server.server_address[0], "127.0.0.1")
        self.assertEqual(INVENTORY_HTTP_HOST, "127.0.0.1")
        for host in ("0.0.0.0", "::", "192.0.2.10", "10.0.0.5", "example.test", "localhost", ""):
            with self.subTest(host=host), self.assertRaises(InventoryError):
                InventoryHTTPServer(self.service, host=host, port=0)
        self.assertEqual(validate_bind_host("::1"), "::1")
        self.assertEqual(validate_bind_host("127.0.0.2"), "127.0.0.2")

    def test_any_loopback_bind_address_serves_its_own_advertised_host(self) -> None:
        for host in ("127.0.0.2", "::1"):
            with self.subTest(host=host):
                try:
                    server = InventoryHTTPServer(self.service, host=host, port=0)
                except OSError:
                    self.skipTest(f"{host} is not available on this machine")
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                self.addCleanup(thread.join, 5)
                self.addCleanup(server.server_close)
                self.addCleanup(server.shutdown)
                port = server.server_address[1]
                self.assertTrue(
                    server.url.startswith(f"http://[{host}]:{port}/" if ":" in host else f"http://{host}:{port}/")
                )
                conn = http.client.HTTPConnection(host, port, timeout=5)
                try:
                    conn.request("GET", INVENTORY_HTTP_PREFIX)  # http.client sends the bracketed authority itself
                    self.assertEqual(conn.getresponse().status, 200)
                finally:
                    conn.close()
                self.assertEqual(self.request_to(server, host, "evil.example.test"), 403)

    def request_to(self, server: InventoryHTTPServer, host: str, header: str) -> int:
        conn = http.client.HTTPConnection(host, server.server_address[1], timeout=5)
        try:
            conn.putrequest("GET", INVENTORY_HTTP_PREFIX, skip_host=True)
            conn.putheader("Host", header)
            conn.endheaders()
            return conn.getresponse().status
        finally:
            conn.close()

    def test_malformed_integers_are_400_not_a_crash(self) -> None:
        server = self.start()
        for bad in ("--1", "-", "+", "1-2", "%EF%BC%91", "1.5", "abc"):
            with self.subTest(bad=bad):
                self.assertEqual(self.get(server, f"{INVENTORY_HTTP_PREFIX}?limit={bad}")[0], 400)
                self.assertEqual(self.get(server, f"{INVENTORY_HTTP_PREFIX}?offset={bad}")[0], 400)

    def test_only_get_is_served(self) -> None:
        server = self.start()
        for method in ("POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS", "TRACE"):
            with self.subTest(method=method):
                status, headers, body = self.request(server, method, INVENTORY_HTTP_PREFIX)
                self.assertEqual(status, 405)
                self.assertEqual(headers["allow"], "GET")
                if method != "HEAD":
                    self.assertIn("read-only", body["error"])

    def test_foreign_host_header_is_refused_against_dns_rebinding(self) -> None:
        server = self.start()
        status, _, _ = self.request(server, "GET", INVENTORY_HTTP_PREFIX, host="evil.example.test")
        self.assertEqual(status, 403)

    def test_unknown_paths_404_and_responses_are_not_cacheable(self) -> None:
        server = self.start()
        self.assertEqual(self.get(server, "/")[0], 404)
        self.assertEqual(self.get(server, "/v1/other")[0], 404)
        self.assertEqual(self.get(server, "/v1/inventorysecret")[0], 404)
        _, headers, _ = self.request(server, "GET", INVENTORY_HTTP_PREFIX)
        self.assertEqual(headers["cache-control"], "no-store")
        self.assertEqual(headers["content-type"], "application/json; charset=utf-8")

    def test_missing_inventory_returns_503_without_leaking_paths(self) -> None:
        empty = CollectorBucket(Path(self._tmp.name) / "empty")
        empty.initialize()
        server = self.start(InventoryService(empty))
        status, body = self.get(server, INVENTORY_HTTP_PREFIX)
        self.assertEqual(status, 503)
        self.assertNotIn(self._tmp.name, json.dumps(body))
        mcp = McpServer(InventoryService(empty)).handle(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "inventory_list", "arguments": {}}}
        )
        assert mcp is not None
        self.assertTrue(mcp["result"]["isError"])
        self.assertNotIn(self._tmp.name, json.dumps(mcp))

    def test_server_does_not_listen_on_other_interfaces(self) -> None:
        server = self.start()
        port = server.server_address[1]
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.settimeout(1)
            self.assertEqual(probe.connect_ex(("127.0.0.1", port)), 0)
        self.assertEqual(server.socket.getsockname()[0], "127.0.0.1")


class McpProtocolTests(SurfaceBase):
    def rpc(self, *messages: Any) -> list[dict[str, Any]]:
        out = io.StringIO()
        McpServer(self.service).serve([json.dumps(m) if not isinstance(m, str) else m for m in messages], out)
        return [json.loads(line) for line in out.getvalue().splitlines()]

    def test_initialize_list_tools_and_notifications(self) -> None:
        init, listed = self.rpc(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18"}},
            {"jsonrpc": "2.0", "method": "notifications/initialized"},
            {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        )
        self.assertEqual(init["result"]["protocolVersion"], "2025-06-18")
        self.assertEqual(init["result"]["serverInfo"]["name"], "the-collector-inventory")
        names = [t["name"] for t in listed["result"]["tools"]]
        self.assertEqual(names, ["inventory_list", "inventory_search", "inventory_get"])
        for tool in listed["result"]["tools"]:
            self.assertTrue(tool["annotations"]["readOnlyHint"])
            self.assertFalse(tool["annotations"]["destructiveHint"])
            self.assertNotIn("include_cui", tool["inputSchema"]["properties"])
            self.assertFalse(tool["inputSchema"]["additionalProperties"])
        self.assertEqual(tool_definitions(), listed["result"]["tools"])

    def test_unknown_versions_methods_tools_and_garbage(self) -> None:
        replies = self.rpc(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "1999-01-01"}},
            {"jsonrpc": "2.0", "id": 2, "method": "resources/list"},
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {"name": "inventory_delete", "arguments": {}},
            },
            {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "inventory_list", "arguments": []}},
            "not json",
            {"id": 5},
            {"jsonrpc": "2.0", "id": 6, "method": "ping"},
            "",
        )
        self.assertEqual(replies[0]["result"]["protocolVersion"], "2025-06-18")
        self.assertEqual(replies[1]["error"]["code"], -32601)
        self.assertEqual(replies[2]["error"]["code"], -32602)
        self.assertEqual(replies[3]["error"]["code"], -32602)
        self.assertEqual(replies[4]["error"]["code"], -32700)
        self.assertEqual(replies[5]["error"]["code"], -32600)
        self.assertEqual(replies[6]["result"], {})

    def test_malformed_integer_is_a_tool_error_and_the_server_keeps_answering(self) -> None:
        bad, good = self.rpc(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "inventory_list", "arguments": {"limit": "--1"}},
            },
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "inventory_list", "arguments": {"limit": 1}},
            },
        )
        self.assertTrue(bad["result"]["isError"])
        self.assertFalse(good["result"]["isError"])
        self.assertEqual(len(good["result"]["structuredContent"]["items"]), 1)

    def test_cli_mcp_command_speaks_the_protocol_on_stdio(self) -> None:
        import unittest.mock

        request = json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "inventory_get", "arguments": {"platform": "gdrive", "item_id": "f1"}},
            }
        )
        out = io.StringIO()
        with unittest.mock.patch("sys.stdin", io.StringIO(request + "\n")), contextlib.redirect_stdout(out):
            rc = run(["inventory", "mcp", "--bucket", str(self.bucket.root)])
        self.assertEqual(rc, 0)
        reply = json.loads(out.getvalue())
        self.assertEqual(reply["result"]["structuredContent"]["name"], "Budget 2026.pdf")
        self.assertEqual(len(out.getvalue().splitlines()), 1)  # nothing but protocol output on stdout


class CliServeTests(SurfaceBase):
    def test_serve_refuses_non_loopback_host_before_binding(self) -> None:
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            rc = run(["inventory", "serve", "--bucket", str(self.bucket.root), "--host", "0.0.0.0", "--port", "0"])
        self.assertEqual(rc, 1)
        self.assertIn("loopback", err.getvalue())

    def test_serve_runs_and_stops(self) -> None:
        import unittest.mock

        started: list[InventoryHTTPServer] = []
        original = InventoryHTTPServer.serve_forever

        def fake_serve(self: InventoryHTTPServer, *a: Any, **k: Any) -> None:
            started.append(self)
            raise KeyboardInterrupt

        err = io.StringIO()
        with (
            unittest.mock.patch.object(InventoryHTTPServer, "serve_forever", fake_serve),
            contextlib.redirect_stderr(err),
        ):
            rc = run(["inventory", "serve", "--bucket", str(self.bucket.root), "--port", "0"])
        self.assertEqual(rc, 0)
        self.assertEqual(started[0].server_address[0], "127.0.0.1")
        self.assertIn("GET only, loopback only", err.getvalue())
        self.assertIsNotNone(original)


if __name__ == "__main__":
    unittest.main()
