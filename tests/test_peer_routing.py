#!/usr/bin/env python3
"""Handle → peer routing (peer-routes only; overflow fallback removed)."""

from __future__ import annotations

import json
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from renglo.schd.peer_config import (  # noqa: E402
    get_peer_route,
    peer_routing_enabled,
    _routes_for_stage,
)
from renglo.schd.peers.peer_aws import (  # noqa: E402
    get_ecs_config,
    get_lambda_config,
    resolve_handlers_docker_image_base,
    _resolve_handlers_lambda_function_name,
)

LAB_ARN = "arn:aws:lambda:us-east-1:123:function:arbitium0813-peer-lab"
TRIAGE_ARN = "arn:aws:lambda:eu-west-1:123:function:arbitium0813-peer-triage"

TWO_PEERS = json.dumps(
    {
        "arbitiumlab": {
            "lambda_arn": LAB_ARN,
            "ecs_cluster": "arbitium0813-peer-lab",
            "ecs_task_definition": "arbitium0813-peer-lab-ecs",
            "ecs_results_bucket": "arbitium0813-peer-lab-ecs-123",
            "region": "us-east-1",
            "subnets": ["subnet-lab"],
            "security_groups": ["sg-lab"],
        },
        "arbitiumtriage": {
            "lambda_arn": TRIAGE_ARN,
            "ecs_cluster": "arbitium0813-peer-triage",
            "ecs_task_definition": "arbitium0813-peer-triage-ecs",
            "ecs_results_bucket": "arbitium0813-peer-triage-ecs-123",
            "region": "eu-west-1",
            "subnets": ["subnet-triage"],
            "security_groups": ["sg-triage"],
        },
    }
)

SAME_PEER = json.dumps(
    {
        "arbitiumlab": {
            "lambda_arn": LAB_ARN,
            "ecs_cluster": "shared-lab",
            "ecs_results_bucket": "b",
            "subnets": ["subnet-shared"],
            "security_groups": ["sg-shared"],
        },
        "other": {
            "lambda_arn": LAB_ARN,
            "ecs_cluster": "shared-lab",
            "ecs_results_bucket": "b",
            "subnets": ["subnet-shared"],
            "security_groups": ["sg-shared"],
        },
    }
)


class PeerRoutingTests(unittest.TestCase):
    def setUp(self) -> None:
        self._env = patch.dict(
            os.environ,
            {
                "PEER_EXTENSIONS": "arbitiumlab,arbitiumtriage",
                "AWS_REGION": "us-east-1",
            },
            clear=False,
        )
        self._env.start()
        for key in (
            "PEER_ROUTES",
            "PEER_ROUTING",
            "EXTERNAL_HANDLERS",
            "EXTERNAL_HANDLERS_PEER_MAP",
            "EXTERNAL_HANDLERS_PEER_ROUTING",
        ):
            os.environ.pop(key, None)

    def tearDown(self) -> None:
        self._env.stop()

    def test_empty_map_uses_handle_convention(self) -> None:
        self.assertTrue(peer_routing_enabled())
        self.assertIsNone(get_peer_route("arbitiumlab"))
        self.assertEqual(
            _resolve_handlers_lambda_function_name("arbitiumlab"),
            "arbitiumlab-handlers",
        )
        self.assertEqual(
            _resolve_handlers_lambda_function_name("arbitiumtriage"),
            "arbitiumtriage-handlers",
        )
        cfg = get_lambda_config("arbitiumlab")
        self.assertEqual(cfg["function_name"], "arbitiumlab-handlers")
        self.assertIsNone(get_ecs_config("arbitiumlab"))
        self.assertEqual(
            resolve_handlers_docker_image_base("arbitiumlab"),
            "arbitiumlab-lambda-builder",
        )

    def test_peer_ecs_ignores_overflow_launch_type(self) -> None:
        os.environ["ECS_LAUNCH_TYPE"] = "ec2"
        os.environ["ECS_NETWORK_MODE"] = "bridge"
        os.environ["ECS_CLUSTER"] = "overflow-handlers"
        os.environ["PEER_ROUTES"] = json.dumps(
            {
                "arbitiumtriage": {
                    "lambda_arn": TRIAGE_ARN,
                    "ecs_cluster": "arbitium0813-peer-lab",
                    "ecs_task_definition": "arbitium0813-peer-lab-ecs",
                    "ecs_results_bucket": "arbitium0813-peer-lab-ecs-123",
                    "region": "us-east-1",
                    "subnets": ["subnet-peer"],
                    "security_groups": ["sg-peer"],
                }
            }
        )
        ecs = get_ecs_config("arbitiumtriage")
        self.assertIsNotNone(ecs)
        assert ecs is not None
        self.assertEqual(ecs["launch_type"], "fargate")
        self.assertEqual(ecs["network_mode"], "awsvpc")
        self.assertEqual(ecs["subnets"], ["subnet-peer"])
        self.assertEqual(ecs["security_groups"], ["sg-peer"])

    def test_two_handles_two_peers(self) -> None:
        os.environ["PEER_ROUTES"] = TWO_PEERS
        self.assertEqual(
            _resolve_handlers_lambda_function_name("arbitiumlab"),
            "arbitium0813-peer-lab",
        )
        self.assertEqual(
            _resolve_handlers_lambda_function_name("arbitiumtriage"),
            "arbitium0813-peer-triage",
        )
        self.assertEqual(
            resolve_handlers_docker_image_base("arbitiumlab"),
            "arbitium0813-peer-lab-lambda-builder",
        )
        self.assertEqual(
            resolve_handlers_docker_image_base("arbitiumtriage"),
            "arbitium0813-peer-triage-lambda-builder",
        )
        lab = get_ecs_config("arbitiumlab")
        triage = get_ecs_config("arbitiumtriage")
        self.assertEqual(lab["cluster"], "arbitium0813-peer-lab")
        self.assertEqual(triage["cluster"], "arbitium0813-peer-triage")
        self.assertEqual(triage["region"], "eu-west-1")
        self.assertEqual(get_lambda_config("arbitiumtriage")["region"], "eu-west-1")

    def test_two_handles_same_peer(self) -> None:
        os.environ["PEER_EXTENSIONS"] = "arbitiumlab,other"
        os.environ["PEER_ROUTES"] = SAME_PEER
        self.assertEqual(_resolve_handlers_lambda_function_name("arbitiumlab"), "arbitium0813-peer-lab")
        self.assertEqual(_resolve_handlers_lambda_function_name("other"), "arbitium0813-peer-lab")
        self.assertEqual(get_ecs_config("arbitiumlab")["cluster"], "shared-lab")
        self.assertEqual(get_ecs_config("other")["cluster"], "shared-lab")

    def test_partial_map_unmapped_handle_uses_convention(self) -> None:
        os.environ["PEER_ROUTES"] = json.dumps(
            {"arbitiumlab": {"lambda_arn": LAB_ARN, "ecs_cluster": "lab", "ecs_results_bucket": "b"}}
        )
        self.assertEqual(_resolve_handlers_lambda_function_name("arbitiumlab"), "arbitium0813-peer-lab")
        self.assertEqual(
            _resolve_handlers_lambda_function_name("arbitiumtriage"),
            "arbitiumtriage-handlers",
        )
        self.assertIsNone(get_ecs_config("arbitiumtriage"))

    def test_kill_switch_fails_closed(self) -> None:
        os.environ["PEER_ROUTES"] = TWO_PEERS
        os.environ["PEER_ROUTING"] = "off"
        self.assertFalse(peer_routing_enabled())
        self.assertIsNone(get_peer_route("arbitiumlab"))
        self.assertEqual(
            _resolve_handlers_lambda_function_name("arbitiumlab"),
            "arbitiumlab-handlers",
        )
        self.assertIsNone(get_ecs_config("arbitiumlab"))

    def test_previous_env_names_still_route(self) -> None:
        os.environ.pop("PEER_EXTENSIONS", None)
        os.environ.pop("PEER_ROUTES", None)
        os.environ["EXTERNAL_HANDLERS"] = "arbitiumlab,arbitiumtriage"
        os.environ["EXTERNAL_HANDLERS_PEER_MAP"] = TWO_PEERS
        self.assertEqual(
            _resolve_handlers_lambda_function_name("arbitiumlab"),
            "arbitium0813-peer-lab",
        )

    def test_staging_hub_calls_the_staging_peer(self) -> None:
        os.environ["PEER_ROUTES"] = json.dumps(
            {
                "stages": {
                    "staging": {
                        "arbitiumlab": {
                            "lambda_function_name": "arbitium0813-peer-lab-staging",
                            "region": "us-east-1",
                        }
                    },
                    "production": {
                        "arbitiumlab": {
                            "lambda_function_name": "arbitium0813-peer-lab-production",
                            "region": "us-east-1",
                        }
                    },
                },
                "routes": {
                    "arbitiumlab": {
                        "lambda_function_name": "arbitium0813-peer-lab-production",
                        "region": "us-east-1",
                    }
                },
            }
        )
        os.environ["AWS_LAMBDA_FUNCTION_NAME"] = "arbitium0813-backend-staging"
        self.assertEqual(
            _resolve_handlers_lambda_function_name("arbitiumlab"),
            "arbitium0813-peer-lab-staging",
        )
        os.environ["AWS_LAMBDA_FUNCTION_NAME"] = "arbitium0813-backend-production"
        self.assertEqual(
            _resolve_handlers_lambda_function_name("arbitiumlab"),
            "arbitium0813-peer-lab-production",
        )

    def test_extension_parameter_is_read_for_this_stage(self) -> None:
        os.environ["WL_NAME"] = "arbitium0813"
        os.environ["AWS_LAMBDA_FUNCTION_NAME"] = "arbitium0813-backend-staging"
        extension_doc = {
            "stages": {
                "staging": {
                    "arbitiumlab": {"lambda_function_name": "arbitium0813-peer-lab-staging"}
                },
                "production": {
                    "arbitiumlab": {"lambda_function_name": "arbitium0813-peer-lab-production"}
                },
            },
            "routes": {
                "arbitiumlab": {"lambda_function_name": "arbitium0813-peer-lab-production"}
            },
        }
        legacy = {"arbitiumlab": {"lambda_function_name": "arbitium0813-peer-lab"}}

        def get_parameter(Name, WithDecryption=False):
            if Name == "/arbitium0813/bootstrap/peer-routes/arbitiumlab":
                return {"Parameter": {"Value": json.dumps(extension_doc)}}
            if Name == "/arbitium0813/bootstrap/peer-routes":
                return {"Parameter": {"Value": json.dumps(legacy)}}
            raise AssertionError(Name)

        try:
            with patch("boto3.client") as client:
                client.return_value.get_parameter.side_effect = get_parameter
                self.assertEqual(
                    _resolve_handlers_lambda_function_name("arbitiumlab"),
                    "arbitium0813-peer-lab-staging",
                )
                requested = client.return_value.get_parameter.call_args.kwargs["Name"]
                self.assertEqual(requested, "/arbitium0813/bootstrap/peer-routes/arbitiumlab")
        finally:
            os.environ.pop("WL_NAME", None)
            os.environ.pop("AWS_LAMBDA_FUNCTION_NAME", None)

    def test_missing_extension_parameter_uses_the_legacy_map(self) -> None:
        os.environ["WL_NAME"] = "arbitium0813"
        legacy = {
            "stages": {
                "production": {
                    "arbitiumlab": {"lambda_function_name": "arbitium0813-peer-lab-production"}
                }
            },
            "routes": {
                "arbitiumlab": {"lambda_function_name": "arbitium0813-peer-lab-production"}
            },
        }

        def get_parameter(Name, WithDecryption=False):
            if Name == "/arbitium0813/bootstrap/peer-routes/arbitiumlab":
                raise RuntimeError("missing")
            if Name == "/arbitium0813/bootstrap/peer-routes":
                return {"Parameter": {"Value": json.dumps(legacy)}}
            raise AssertionError(Name)

        try:
            with patch("boto3.client") as client:
                client.return_value.get_parameter.side_effect = get_parameter
                self.assertEqual(
                    get_peer_route("arbitiumlab")["lambda_function_name"],
                    "arbitium0813-peer-lab-production",
                )
        finally:
            os.environ.pop("WL_NAME", None)

    def test_flat_routes_still_resolve_when_there_is_no_stage_split(self) -> None:
        parsed = json.loads(TWO_PEERS)
        self.assertEqual(
            _routes_for_stage({"routes": parsed}, "")["arbitiumlab"]["lambda_arn"],
            LAB_ARN,
        )

    def test_docker_stem_not_first_peer_extension_name(self) -> None:
        self.assertEqual(
            resolve_handlers_docker_image_base("arbitiumtriage"),
            "arbitiumtriage-lambda-builder",
        )


if __name__ == "__main__":
    unittest.main()
