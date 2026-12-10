"""Peer compute on AWS.

Function invokes, long-running tasks, and the route parameter live here.
Shared scheduler code passes the route row through and does not read it.
"""

from __future__ import annotations

import json
import os
import sys
import time
import uuid
from typing import Any, Dict, Optional

import boto3


class PeerCompute:
    def __init__(self, config=None):
        self.config = config or {}

    def invoke(self, function_name, payload, invocation_type, region):
        client = boto3.client("lambda", region_name=region)
        body = payload if isinstance(payload, str) else json.dumps(payload)
        return client.invoke(
            FunctionName=function_name,
            InvocationType=invocation_type,
            Payload=body,
        )

    def function_configuration(self, function_name, region):
        client = boto3.client("lambda", region_name=region)
        return client.get_function_configuration(FunctionName=function_name)

    def update_environment(self, function_name, region, variables):
        client = boto3.client("lambda", region_name=region)
        return client.update_function_configuration(
            FunctionName=function_name,
            Environment={"Variables": variables},
        )

    def run_task(self, region, **params):
        client = boto3.client("ecs", region_name=region)
        return client.run_task(**params)

    def default_network(self, region):
        result = {"subnets": [], "security_groups": []}
        ec2 = boto3.client("ec2", region_name=region)
        vpcs = ec2.describe_vpcs(Filters=[{"Name": "is-default", "Values": ["true"]}]).get("Vpcs", [])
        if not vpcs:
            return result
        vpc_id = vpcs[0]["VpcId"]
        subnets = ec2.describe_subnets(Filters=[{"Name": "vpc-id", "Values": [vpc_id]}]).get("Subnets", [])
        result["subnets"] = [item["SubnetId"] for item in subnets if item.get("SubnetId")]
        groups = ec2.describe_security_groups(
            Filters=[
                {"Name": "vpc-id", "Values": [vpc_id]},
                {"Name": "group-name", "Values": ["default"]},
            ]
        ).get("SecurityGroups", [])
        if groups and groups[0].get("GroupId"):
            result["security_groups"] = [groups[0]["GroupId"]]
        return result

    def parameter_json(self, path, region):
        raw = boto3.client("ssm", region_name=region).get_parameter(Name=path, WithDecryption=True)
        value = str(raw["Parameter"]["Value"]).strip()
        if not value:
            return None
        return json.loads(value)

    def deployment_stage(self) -> str:
        name = (os.getenv("AWS_LAMBDA_FUNCTION_NAME") or "").strip().lower()
        for stage in ("staging", "production"):
            if name.endswith("-" + stage):
                return stage
        return ""

    def on_remote(self) -> bool:
        return bool((os.getenv("AWS_LAMBDA_FUNCTION_NAME") or "").strip())

    def defer(self, event):
        function_name = (os.getenv("AWS_LAMBDA_FUNCTION_NAME") or "").strip()
        if not function_name:
            return {"success": False, "error": "not running on remote compute"}
        region = _region({})
        try:
            response = self.invoke(function_name, event, "Event", region)
        except Exception as exc:
            return {"success": False, "error": f"Remote invoke failed: {exc}"}
        status = int(response.get("StatusCode") or 0)
        if status not in (200, 202):
            return {"success": False, "error": f"Remote invoke was not accepted (status {status})"}
        return {"success": True, "status": status}

    def load_route(self, handle):
        handle = str(handle or "").strip().lower()
        prefix = _routes_prefix()
        if not prefix or not handle:
            return None
        from renglo.schd.peer_config import _routes_for_stage, deployment_stage

        stage = deployment_stage()
        region = _region({})
        try:
            parsed = self.parameter_json(f"{prefix}/{handle}", region)
            if isinstance(parsed, dict):
                row = _routes_for_stage(parsed, stage).get(handle)
                if isinstance(row, dict):
                    return row
        except Exception:
            parsed = None
        try:
            combined = self.parameter_json(prefix, region)
        except Exception:
            return None
        if not isinstance(combined, dict):
            return None
        row = _routes_for_stage(combined, stage).get(handle)
        return row if isinstance(row, dict) else None

    def run(self, route, event, extension=""):
        target = _target(route, extension)
        if not target:
            return {"success": False, "error": f"No peer compute for extension: {extension}"}
        function_name, region = target
        try:
            self._sync_environment(function_name, region)
        except Exception as exc:
            print(f"Warning: Could not check peer environment: {exc}", file=sys.stderr)
        try:
            response = self.invoke(function_name, event, "RequestResponse", region)
            response_payload = _read_payload(response)
        except Exception as exc:
            return {"success": False, "error": f"Failed to invoke peer compute: {exc}"}
        if "FunctionError" in response:
            return {
                "success": False,
                "error": f"Peer function error: {response['FunctionError']}",
                "output": response_payload,
            }
        if isinstance(response_payload, dict) and response_payload.get("statusCode") == 200 and response_payload.get("success"):
            return {"success": True, "output": response_payload.get("body", {})}
        if isinstance(response_payload, dict):
            return {
                "success": False,
                "output": response_payload.get("error") or response_payload.get("body", {}),
                "error": response_payload.get("error", "Handler execution failed"),
            }
        return {"success": False, "error": "Handler execution failed"}

    def start(self, route, event, extension=""):
        target = _target(route, extension)
        if not target:
            return {"success": False, "error": f"No peer compute for extension: {extension}"}
        function_name, region = target
        try:
            response = self.invoke(function_name, event, "Event", region)
        except Exception as exc:
            return {"success": False, "error": f"Failed to start peer compute: {exc}"}
        status = int(response.get("StatusCode") or 0)
        if status not in (202, 200):
            return {"success": False, "error": f"Peer invoke was not accepted (status {status})"}
        return {"success": True, "status": status}

    def run_long(self, extension, handler, payload):
        ecs_cfg = get_ecs_config(extension)
        if not ecs_cfg:
            return {
                "success": False,
                "error": f"No long-running task configuration for extension: {extension}.",
            }
        bucket = ecs_cfg["s3_bucket"]
        region = ecs_cfg["region"]
        request_id = str(uuid.uuid4())
        payload_key = f"{ecs_cfg.get('payload_prefix', 'payloads')}/{request_id}.json"
        result_key = f"{ecs_cfg.get('result_prefix', 'results')}/{request_id}.json"
        event = {"handler": handler, "payload": payload}
        try:
            store = _object_store()
            store.put_json(payload_key, event, bucket=bucket, region=region)
            status_key = f"status/{request_id}.json"
            overrides = _task_overrides(request_id, bucket, payload_key, result_key, status_key)
            resp = self.run_task(region, **_run_task_params(ecs_cfg, overrides))
            failures = resp.get("failures", [])
            if failures:
                return {"success": False, "error": f"Task launch failed: {failures}"}
            if not resp.get("tasks"):
                return {"success": False, "error": "Task launch returned no tasks"}
            deadline = time.time() + 900
            while time.time() < deadline:
                try:
                    body = store.get_json(result_key, bucket=bucket, region=region)
                    if body is None:
                        pass
                    elif body.get("statusCode") == 200 and body.get("success"):
                        return {"success": True, "output": body.get("body", {})}
                    elif body is not None:
                        return {
                            "success": False,
                            "output": body.get("error") or body.get("body", {}),
                            "error": body.get("error", "Task handler failed"),
                        }
                except Exception as exc:
                    print(f"Task result poll error: {exc}", file=sys.stderr)
                time.sleep(2)
            return {"success": False, "error": f"Timeout waiting for task result (request_id={request_id})"}
        except Exception as exc:
            return {"success": False, "error": f"Task invocation failed: {exc}"}

    def start_long(self, extension, handler, payload):
        ecs_cfg = get_ecs_config(extension)
        if not ecs_cfg:
            return {"success": False, "error": f"No long-running task configuration for extension: {extension}."}
        bucket = ecs_cfg["s3_bucket"]
        region = ecs_cfg["region"]
        request_id = str(uuid.uuid4())
        payload_key = f"{ecs_cfg.get('payload_prefix', 'payloads')}/{request_id}.json"
        result_key = f"{ecs_cfg.get('result_prefix', 'results')}/{request_id}.json"
        status_key = f"status/{request_id}.json"
        event = {"handler": handler, "payload": payload}
        try:
            _object_store().put_json(payload_key, event, bucket=bucket, region=region)
            overrides = _task_overrides(request_id, bucket, payload_key, result_key, status_key)
            resp = self.run_task(region, **_run_task_params(ecs_cfg, overrides))
            failures = resp.get("failures", [])
            if failures:
                return {"success": False, "error": f"Task launch failed: {failures}"}
            tasks = resp.get("tasks", [])
            if not tasks:
                return {"success": False, "error": "Task launch returned no tasks"}
            task_arn = tasks[0].get("taskArn", "")
            task_id = task_arn.split("/")[-1] if task_arn else ""
            return {"success": True, "request_id": request_id, "task_id": task_id}
        except Exception as exc:
            return {"success": False, "error": f"Task invocation failed: {exc}"}

    def storage_config(self, extension):
        return get_ecs_config(extension) or get_async_s3_config(extension)

    def put_async(self, extension, kind, request_id, document):
        cfg = self.storage_config(extension)
        if not cfg:
            return {"ok": False}
        key = f"{_prefix(cfg, kind)}/{request_id}.json"
        _object_store().put_json(key, document, bucket=cfg["s3_bucket"], region=cfg["region"])
        return {"ok": True}

    def read_async(self, extension, kind, request_id):
        cfg = self.storage_config(extension)
        if not cfg:
            return {"ok": False, "body": None}
        key = f"{_prefix(cfg, kind)}/{request_id}.json"
        body = _object_store().get_json(key, bucket=cfg["s3_bucket"], region=cfg["region"])
        return {"ok": True, "body": body}

    def image_base(self, extension_name: str) -> str:
        return resolve_handlers_docker_image_base(extension_name)

    def task_image_base(self, extension_name: str) -> str:
        return resolve_handlers_ecs_image_base(extension_name)

    def credential_env(self):
        names = (
            "AWS_PROFILE",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "AWS_DEFAULT_REGION",
            "AWS_REGION",
        )
        return [(name, os.environ[name]) for name in names if os.getenv(name)]

    def credential_mount(self):
        path = os.path.expanduser("~/.aws")
        if os.path.isdir(path):
            return path, "/root/.aws:ro"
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
        from renglo.schd.peer_config import _peer_field

        image_base = self.image_base(extension_name)
        task_base = self.task_image_base(extension_name)
        docker = _peer_field(extension_name, "DOCKER_IMAGE", "") or f"{image_base}:latest"
        task = _peer_field(extension_name, "TASK_IMAGE", "") or f"{task_base}:latest"
        return {"docker_image": docker, "task_image": task}

    def _sync_environment(self, function_name, region):
        """Copy table names onto the function when a deploy left them unset."""
        from renglo.config_names import LEGACY, setting
        from renglo.schd.peer_runner import load_config_for_docker

        config = load_config_for_docker()
        func_config = self.function_configuration(function_name, region)
        current_env = func_config.get("Environment", {}).get("Variables", {})
        missing_critical = [
            key
            for key in ("DATA_TABLE", "ENTITY_TABLE")
            if key not in current_env and LEGACY[key] not in current_env and setting(config, key)
        ]
        reserved_env_keys = {
            "AWS_REGION",
            "AWS_DEFAULT_REGION",
            "AWS_EXECUTION_ENV",
            "AWS_LAMBDA_FUNCTION_NAME",
            "AWS_LAMBDA_LOG_GROUP_NAME",
            "AWS_LAMBDA_LOG_STREAM_NAME",
        }
        vars_to_update = {
            key: str(value)
            for key, value in config.items()
            if key not in current_env and value not in (None, "") and key not in reserved_env_keys
        }
        if not missing_critical:
            return
        self.update_environment(function_name, region, {**current_env, **vars_to_update})
        time.sleep(1)
        print(f"Updated peer environment: {list(vars_to_update.keys())}", file=sys.stderr)


def _read_payload(response):
    payload = response.get("Payload")
    if payload is None:
        return {}
    raw = payload.read() if hasattr(payload, "read") else payload
    if isinstance(raw, bytes):
        raw = raw.decode()
    if isinstance(raw, str):
        return json.loads(raw) if raw else {}
    return raw if isinstance(raw, dict) else {}


def _region(route: Dict[str, Any]) -> str:
    found = str((route or {}).get("region") or "").strip()
    if found:
        return found
    return os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "us-east-1"


def _routes_prefix() -> str:
    path = (os.getenv("PEER_ROUTES_SSM") or os.getenv("EXTERNAL_HANDLERS_PEER_ROUTES_SSM") or "").strip()
    if path:
        return path.rstrip("/")
    wl = (os.getenv("WL_NAME") or "").strip()
    if wl:
        return f"/{wl}/bootstrap/peer-routes"
    return ""


def _function_name_from_arn(arn: str) -> str:
    arn = arn.strip()
    marker = ":function:"
    if marker not in arn:
        return arn
    tail = arn.split(marker, 1)[1]
    return tail.split(":")[0] if tail else arn


def _function_name_from_route(route: Dict[str, Any]) -> str:
    fn = str(route.get("lambda_function_name") or "").strip()
    if fn:
        return fn
    arn = str(route.get("lambda_arn") or "").strip()
    if arn:
        return _function_name_from_arn(arn)
    return ""


def _resolve_handlers_lambda_function_name(extension_name: str) -> str:
    from renglo.schd.peer_config import get_peer_route

    route = get_peer_route(extension_name)
    if route:
        fn = _function_name_from_route(route)
        if fn:
            return fn
    return f"{extension_name}-handlers"


def _target(route, extension: str):
    if isinstance(route, dict):
        name = _function_name_from_route(route)
        if name:
            return name, _region(route)
    if not extension:
        return None
    config = get_lambda_config(extension)
    if not config:
        return None
    return config["function_name"], config["region"]


def resolve_handlers_docker_image_base(extension_name: str) -> str:
    from renglo.schd.peer_config import get_peer_route

    route = get_peer_route(extension_name)
    if route:
        fn = _function_name_from_route(route)
        if fn:
            return f"{fn}-lambda-builder"
        image = str(route.get("docker_image_base") or "").strip()
        if image:
            return image
    return f"{extension_name}-lambda-builder"


def resolve_handlers_ecs_image_base(extension_name: str) -> str:
    base = resolve_handlers_docker_image_base(extension_name)
    suffix = "-lambda-builder"
    if base.endswith(suffix):
        return f"{base[: -len(suffix)]}-ecs-builder"
    return f"{extension_name}-ecs-builder"


def get_lambda_config(extension_name: str) -> Optional[Dict[str, Any]]:
    from renglo.schd.peer_config import _peer_extension_names, _peer_field, get_peer_route, placed_on_peer

    if not placed_on_peer(extension_name):
        return None
    route = get_peer_route(extension_name)
    if route:
        return {
            "function_name": _resolve_handlers_lambda_function_name(extension_name),
            "region": _region(route),
        }
    if extension_name.lower() in _peer_extension_names():
        return {"function_name": f"{extension_name}-handlers", "region": _region({})}
    return {
        "function_name": _peer_field(extension_name, "LAMBDA_FUNCTION")
        or f"{extension_name}-handlers",
        "region": _peer_field(extension_name, "LAMBDA_REGION") or _region({}),
    }


def get_ecs_config(extension_name: str) -> Optional[Dict[str, Any]]:
    from renglo.schd.peer_config import get_peer_route, placed_on_peer

    if not placed_on_peer(extension_name):
        return None
    route = get_peer_route(extension_name)
    if not route:
        return None
    cluster = str(route.get("ecs_cluster") or route.get("cluster") or "").strip()
    if not cluster:
        return None
    region = _region(route)
    file_cfg: Dict[str, Any] = {}
    for src_key, dst_key in (
        ("ecs_cluster", "cluster"),
        ("cluster", "cluster"),
        ("ecs_task_definition", "task_definition"),
        ("task_definition", "task_definition"),
        ("ecs_results_bucket", "s3_bucket"),
        ("s3_bucket", "s3_bucket"),
        ("launch_type", "launch_type"),
        ("network_mode", "network_mode"),
        ("subnets", "subnets"),
        ("security_groups", "security_groups"),
    ):
        val = route.get(src_key)
        if val not in (None, ""):
            file_cfg.setdefault(dst_key, val)

    def _str(key: str, default: str = "") -> str:
        if key in file_cfg and file_cfg.get(key) not in (None, ""):
            return str(file_cfg[key]).strip()
        return default

    def _list(key: str) -> list:
        from_file = file_cfg.get(key)
        if isinstance(from_file, list) and from_file:
            return [str(item).strip() for item in from_file if item]
        return []

    bucket = _str("s3_bucket")
    cluster = _str("cluster")
    task_def = _str("task_definition") or f"{extension_name}-handlers-ecs"
    launch_type = (_str("launch_type") or "fargate").lower()
    if launch_type not in ("fargate", "ec2"):
        launch_type = "fargate"
    network_mode = (_str("network_mode") or "").lower()
    if network_mode not in ("awsvpc", "bridge", "host", ""):
        network_mode = ""
    if network_mode:
        effective = network_mode
    else:
        effective = "bridge" if launch_type == "ec2" else "awsvpc"
    if launch_type == "fargate" and effective != "awsvpc":
        effective = "awsvpc"
    needs_network = launch_type == "fargate" or (launch_type == "ec2" and effective == "awsvpc")
    subnets = _list("subnets")
    security_groups = _list("security_groups")
    if needs_network and bucket and cluster and (not subnets or not security_groups):
        default_net = PeerCompute().default_network(region)
        if not subnets and default_net.get("subnets"):
            subnets = default_net["subnets"]
        if not security_groups and default_net.get("security_groups"):
            security_groups = default_net["security_groups"]
    if not bucket or not cluster:
        return None
    if needs_network and (not subnets or not security_groups):
        return None
    return {
        "region": region,
        "s3_bucket": bucket,
        "cluster": cluster,
        "task_definition": task_def,
        "launch_type": launch_type,
        "network_mode": effective,
        "subnets": subnets,
        "security_groups": security_groups,
        "payload_prefix": "payloads",
        "result_prefix": "results",
    }


def get_async_s3_config(extension_name: str) -> Optional[Dict[str, Any]]:
    cfg = get_ecs_config(extension_name)
    if cfg:
        return {
            "region": cfg["region"],
            "s3_bucket": cfg["s3_bucket"],
            "payload_prefix": cfg.get("payload_prefix", "payloads"),
            "result_prefix": cfg.get("result_prefix", "results"),
        }
    try:
        from renglo.common import load_config

        config = load_config()
    except Exception:
        config = {}
    from renglo.config_names import setting

    bucket = (config.get("ECS_RESULTS_BUCKET") or os.getenv("ECS_RESULTS_BUCKET") or "").strip()
    region = (
        setting(config, "REGION", environ=True)
        or config.get("AWS_DEFAULT_REGION")
        or os.getenv("AWS_DEFAULT_REGION")
        or "us-east-1"
    )
    if not bucket:
        return None
    return {
        "region": region,
        "s3_bucket": bucket,
        "payload_prefix": "payloads",
        "result_prefix": "results",
    }


def _prefix(cfg, kind: str) -> str:
    if kind == "payload":
        return str(cfg.get("payload_prefix") or "payloads")
    if kind == "result":
        return str(cfg.get("result_prefix") or "results")
    return "status"


def _object_store():
    from renglo.files.files_model import FilesModel

    return FilesModel(config={})


def _task_overrides(request_id, bucket, payload_key, result_key, status_key):
    return {
        "containerOverrides": [
            {
                "name": "handler",
                "environment": [
                    {"name": "REQUEST_ID", "value": request_id},
                    {"name": "PAYLOAD_S3_BUCKET", "value": bucket},
                    {"name": "PAYLOAD_S3_KEY", "value": payload_key},
                    {"name": "RESULT_S3_BUCKET", "value": bucket},
                    {"name": "RESULT_S3_KEY", "value": result_key},
                    {"name": "STATUS_S3_BUCKET", "value": bucket},
                    {"name": "STATUS_S3_KEY", "value": status_key},
                ],
            }
        ]
    }


def _run_task_params(ecs_cfg: Dict[str, Any], overrides: Dict[str, Any]) -> Dict[str, Any]:
    launch = str(ecs_cfg.get("launch_type") or "fargate").upper()
    network_mode = str(ecs_cfg.get("network_mode") or "awsvpc").lower()
    params: Dict[str, Any] = {
        "cluster": ecs_cfg["cluster"],
        "taskDefinition": ecs_cfg["task_definition"],
        "overrides": overrides,
    }
    if launch not in ("FARGATE", "EC2"):
        launch = "FARGATE"
    params["launchType"] = launch
    if launch == "FARGATE" or (launch == "EC2" and network_mode == "awsvpc"):
        params["networkConfiguration"] = {
            "awsvpcConfiguration": {
                "subnets": ecs_cfg["subnets"],
                "securityGroups": ecs_cfg["security_groups"],
                "assignPublicIp": "ENABLED",
            }
        }
    return params
