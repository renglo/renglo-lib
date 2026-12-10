"""Peer compute on Azure.

The hub posts the same event document ``handlers_router.handle`` accepts.
A synchronous call waits. A start call asks the Function App to enqueue
the event and return immediately. Route rows are blobs written by publish.
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request


class PeerCompute:
    def __init__(self, config=None):
        self.config = config or {}

    def deployment_stage(self) -> str:
        return ""

    def on_remote(self) -> bool:
        return bool(
            (os.getenv("FUNCTIONS_WORKER_RUNTIME") or "").strip()
            or (os.getenv("WEBSITE_SITE_NAME") or "").strip()
        )

    def defer(self, event):
        return {"success": False, "error": "not running on remote compute"}

    def load_route(self, handle):
        handle = str(handle or "").strip().lower()
        if not handle:
            return None
        from renglo.files.files_model import FilesModel
        from renglo.schd.peer_config import _routes_for_stage, deployment_stage

        document = FilesModel(config=self.config).get_json(
            f"bootstrap/peer-routes/{handle}.json",
            bucket="data",
        )
        if not isinstance(document, dict):
            return None
        row = _routes_for_stage(document, deployment_stage()).get(handle)
        return row if isinstance(row, dict) else None

    def run(self, route, event, extension=""):
        if not isinstance(route, dict) or not route:
            return {"success": False, "error": f"No peer compute for extension: {extension}"}
        try:
            status, payload = self._post(route, event, "")
        except Exception as exc:
            return {"success": False, "error": f"Failed to call peer compute: {exc}"}
        if not isinstance(payload, dict):
            return {"success": False, "error": f"Peer call failed ({status})"}
        if payload.get("statusCode") == 200 and payload.get("success"):
            return {"success": True, "output": payload.get("body", {})}
        return {
            "success": False,
            "output": payload.get("error") or payload.get("body", {}),
            "error": payload.get("error", "Handler execution failed"),
        }

    def start(self, route, event, extension=""):
        if not isinstance(route, dict) or not route:
            return {"success": False, "error": f"No peer compute for extension: {extension}"}
        try:
            status, payload = self._post(route, event, "start")
        except Exception as exc:
            return {"success": False, "error": f"Failed to start peer compute: {exc}"}
        if status not in (200, 202):
            detail = ""
            if isinstance(payload, dict):
                detail = str(payload.get("error") or payload)
            return {
                "success": False,
                "error": f"Peer invoke was not accepted (status {status}): {detail}".rstrip(": "),
            }
        return {"success": True, "status": status}

    def run_long(self, extension, handler, payload):
        return {"success": False, "error": "This peer has no long-running task compute"}

    def start_long(self, extension, handler, payload):
        return {"success": False, "error": "This peer has no long-running task compute"}

    def storage_config(self, extension):
        bucket = (os.getenv("FILES_BUCKET") or "data").strip()
        if not bucket:
            return None
        return {
            "region": "",
            "s3_bucket": bucket,
            "payload_prefix": "payloads",
            "result_prefix": "results",
        }

    def put_async(self, extension, kind, request_id, document):
        cfg = self.storage_config(extension)
        if not cfg:
            return {"ok": False}
        key = f"{_prefix(cfg, kind)}/{request_id}.json"
        from renglo.files.files_model import FilesModel

        FilesModel(config=self.config).put_json(key, document, bucket=cfg["s3_bucket"], region=cfg["region"])
        return {"ok": True}

    def read_async(self, extension, kind, request_id):
        cfg = self.storage_config(extension)
        if not cfg:
            return {"ok": False, "body": None}
        key = f"{_prefix(cfg, kind)}/{request_id}.json"
        from renglo.files.files_model import FilesModel

        body = FilesModel(config=self.config).get_json(key, bucket=cfg["s3_bucket"], region=cfg["region"])
        return {"ok": True, "body": body}

    def image_base(self, extension_name: str) -> str:
        return f"{extension_name}-handler"

    def task_image_base(self, extension_name: str) -> str:
        return f"{extension_name}-task"

    def credential_env(self):
        return []

    def credential_mount(self):
        return None

    def async_keys(self, extension, request_id):
        cfg = self.storage_config(extension) or {}
        return {
            "storage": cfg,
            "payload_key": f"{_prefix(cfg, 'payload')}/{request_id}.json",
            "result_key": f"{_prefix(cfg, 'result')}/{request_id}.json",
            "status_key": f"status/{request_id}.json",
        }

    def task_container_env(self, request_id, storage, payload_key, result_key, status_key):
        bucket = storage["s3_bucket"]
        return [
            ("REQUEST_ID", request_id),
            ("PAYLOAD_S3_BUCKET", bucket),
            ("PAYLOAD_S3_KEY", payload_key),
            ("RESULT_S3_BUCKET", bucket),
            ("RESULT_S3_KEY", result_key),
            ("STATUS_S3_BUCKET", bucket),
            ("STATUS_S3_KEY", status_key),
        ]

    def local_images(self, extension_name: str) -> dict:
        return {
            "docker_image": f"{self.image_base(extension_name)}:latest",
            "task_image": f"{self.task_image_base(extension_name)}:latest",
        }

    def _post(self, route, event, mode):
        url, target = _endpoint(route)
        data = json.dumps(event).encode()
        headers = {
            "Content-Type": "application/json",
            "x-functions-key": _invoke_key(target),
        }
        if mode:
            headers["x-peer-mode"] = mode
        request = urllib.request.Request(url, data=data, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=900) as response:
                raw = response.read().decode()
                status = int(response.status)
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode()
            status = int(exc.code)
        parsed = json.loads(raw) if raw else {}
        return status, parsed


def _endpoint(route):
    host = str(route.get("host") or "").strip()
    target = str(route.get("target") or "").strip()
    if not host and target:
        host = f"{target}.azurewebsites.net"
    if not host:
        raise RuntimeError("peer route has no host")
    if "://" not in host:
        host = f"https://{host}"
    return host.rstrip("/") + "/dispatch", target


def _invoke_key(target: str) -> str:
    raw = (os.getenv("PEER_INVOKE_KEYS") or "").strip()
    if not raw:
        raise RuntimeError("PEER_INVOKE_KEYS is not set")
    mapping = json.loads(raw)
    key = str((mapping or {}).get(target) or "").strip()
    if not key:
        raise RuntimeError(f"no invoke key for {target}")
    return key


def _prefix(cfg, kind: str) -> str:
    if kind == "payload":
        return str(cfg.get("payload_prefix") or "payloads")
    if kind == "result":
        return str(cfg.get("result_prefix") or "results")
    return "status"
