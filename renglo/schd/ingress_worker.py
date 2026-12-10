"""Background execution for EventBridge webhook ingress (fire-and-forget)."""

from __future__ import annotations

import logging
import uuid
from typing import Any

from renglo.schd.schd_loader import SchdLoader

_logger = logging.getLogger(__name__)

INGRESS_WORKER_FLAG = "renglo_ingress_worker"


def try_invoke_async_ingress_worker(handler_route: str, payload: dict[str, Any]) -> dict[str, Any]:
    """Queue ``handler_route`` on a new invocation of this hub."""
    from renglo.schd.peer_model import PeerModel

    peer = PeerModel()
    if not peer.on_remote():
        return {"success": False, "error": "not running on remote compute"}

    request_id = str(uuid.uuid4())
    event = {
        INGRESS_WORKER_FLAG: True,
        "request_id": request_id,
        "handler": handler_route,
        "payload": dict(payload or {}),
    }
    try:
        response = peer.defer(event)
    except Exception as exc:
        _logger.exception("Async ingress self-invoke failed")
        return {"success": False, "error": f"Remote invoke failed: {exc}"}
    if not response.get("success"):
        return response
    return {
        "success": True,
        "action": "ingress_webhook_async",
        "request_id": request_id,
        "task_id": None,
        "worker": "remote_event",
    }


def run_ingress_webhook_worker(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    """Entry for async Lambda worker invocations (not API Gateway)."""
    handler_route = str(event.get("handler") or "").strip()
    payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
    request_id = str(event.get("request_id") or "")
    if not handler_route:
        return {"statusCode": 400, "success": False, "error": "handler required"}

    _logger.info(
        "Ingress worker start handler=%s request_id=%s",
        handler_route,
        request_id,
    )
    try:
        result = SchdLoader().load_and_run(handler_route, payload=payload)
        success = bool((result or {}).get("success", True))
        _logger.info(
            "Ingress worker done handler=%s request_id=%s success=%s action=%s",
            handler_route,
            request_id,
            success,
            (result or {}).get("action"),
        )
        return {
            "statusCode": 200,
            "success": success,
            "request_id": request_id,
            "output": result,
        }
    except Exception as exc:
        _logger.exception("Ingress worker failed handler=%s", handler_route)
        return {
            "statusCode": 500,
            "success": False,
            "request_id": request_id,
            "error": str(exc),
        }
