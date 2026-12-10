"""Peer compute on Azure, with the HTTP transport and blob read stubbed."""

from __future__ import annotations

import io
import json
import os
import sys
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from renglo.schd.peers.peer_azure import PeerCompute  # noqa: E402


class _Response:
    def __init__(self, status, payload):
        self.status = status
        self._payload = json.dumps(payload).encode()

    def read(self):
        return self._payload

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False


class PeerAzureTests(unittest.TestCase):
    def setUp(self) -> None:
        self._env = patch.dict(
            os.environ,
            {"PEER_INVOKE_KEYS": json.dumps({"arbitiumpoc1-peer-lab-d8894ef2": "secret"})},
            clear=False,
        )
        self._env.start()

    def tearDown(self) -> None:
        self._env.stop()

    def test_load_route_reads_the_handle_blob(self) -> None:
        document = {
            "routes": {"arbitiumlab": {"target": "app", "host": "app.azurewebsites.net"}},
            "stages": {"production": {"arbitiumlab": {"target": "app", "host": "app.azurewebsites.net"}}},
        }
        with patch("renglo.files.files_model.FilesModel.get_json", return_value=document) as get_json:
            row = PeerCompute().load_route("arbitiumlab")
        self.assertEqual(row["target"], "app")
        self.assertEqual(get_json.call_args.args[0], "bootstrap/peer-routes/arbitiumlab.json")

    def test_run_waits_and_returns_the_handler_body(self) -> None:
        route = {"target": "arbitiumpoc1-peer-lab-d8894ef2", "host": "lab.example.net"}
        captured = {}

        def urlopen(request, timeout=0):
            captured["url"] = request.full_url
            captured["mode"] = request.get_header("X-peer-mode")
            captured["key"] = request.get_header("X-functions-key")
            captured["body"] = json.loads(request.data.decode())
            return _Response(200, {"statusCode": 200, "success": True, "body": {"ok": True}})

        with patch("renglo.schd.peers.peer_azure.urllib.request.urlopen", urlopen):
            result = PeerCompute().run(route, {"handler": "classify_threat", "payload": {"n": 1}})
        self.assertEqual(result, {"success": True, "output": {"ok": True}})
        self.assertEqual(captured["url"], "https://lab.example.net/dispatch")
        self.assertIsNone(captured["mode"])
        self.assertEqual(captured["key"], "secret")
        self.assertEqual(captured["body"]["handler"], "classify_threat")

    def test_start_asks_the_peer_to_accept_and_return(self) -> None:
        route = {"target": "arbitiumpoc1-peer-lab-d8894ef2", "host": "https://lab.example.net"}
        captured = {}

        def urlopen(request, timeout=0):
            captured["mode"] = request.get_header("X-peer-mode")
            return _Response(202, {"accepted": True})

        with patch("renglo.schd.peers.peer_azure.urllib.request.urlopen", urlopen):
            result = PeerCompute().start(route, {"handler": "classify_threat", "payload": {}})
        self.assertEqual(result["success"], True)
        self.assertEqual(result["status"], 202)
        self.assertEqual(captured["mode"], "start")

    def test_run_surfaces_an_http_error_body(self) -> None:
        route = {"target": "arbitiumpoc1-peer-lab-d8894ef2", "host": "lab.example.net"}

        def urlopen(request, timeout=0):
            raise urllib.error.HTTPError(
                request.full_url,
                500,
                "error",
                hdrs=None,
                fp=io.BytesIO(b'{"success": false, "error": "boom"}'),
            )

        with patch("renglo.schd.peers.peer_azure.urllib.request.urlopen", urlopen):
            result = PeerCompute().run(route, {"handler": "classify_threat", "payload": {}})
        self.assertFalse(result["success"])
        self.assertEqual(result["error"], "boom")


if __name__ == "__main__":
    unittest.main()
