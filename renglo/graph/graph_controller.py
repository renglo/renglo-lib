"""
Graph controller interface layer.

The controller exposes the public graph API to the application and delegates
data/persistence behavior to GraphModel.
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

from renglo.config_names import setting
from renglo.auth.auth_controller import AuthController
from renglo.auth.authorize import authorize
from renglo.graph.graph_model import (
    GraphEdge,
    GraphModel,
    GraphQueryCancelled,
    GraphQueryTimeout,
    GraphTraversalBudgetExceeded,
    PageResult,
    TraversalResult,
    TraversalStep,
)


class GraphController:
    """
    Application-facing interface for graph operations.

    Mirrors DataController-style composition by delegating to GraphModel while
    exposing all public graph functionality through controller methods.
    """

    def __init__(
        self,
        config: Optional[Dict[str, Any]] = None,
        *,
        region_name: Optional[str] = None,
        dynamodb_resource: Optional[Any] = None,
        reverse_index_name: str = "backward_index",
        clock: Optional[Callable[[], float]] = None,
    ) -> None:
        self.config = config or {}
        self.GRM = GraphModel(
            config=config,
            region_name=region_name,
            dynamodb_resource=dynamodb_resource,
            reverse_index_name=reverse_index_name,
            clock=clock or time.time,
        )
        # Cache blueprint lookups by (handle, ring) to avoid repeated DynamoDB
        # reads when processing many documents from the same rings.
        self._blueprint_cache: Dict[Tuple[str, str], Dict[str, Any]] = {}
        self.AUC = AuthController(config=self.config)



    @property
    def model(self) -> GraphModel:
        return self.GRM

    @property
    def dynamodb(self) -> Any:
        return self.GRM.dynamodb

    @property
    def table(self) -> Any:
        return self.GRM.table

    @property
    def reverse_index_name(self) -> str:
        return self.GRM.reverse_index_name

    @property
    def clock(self) -> Callable[[], float]:
        return self.GRM.clock

    @staticmethod
    def make_pk(portfolio: str, org: str) -> str:
        return GraphModel.make_pk(portfolio, org)

    @staticmethod
    def make_node_id(ring: str, node_id: str) -> str:
        return GraphModel.make_node_id(ring, node_id)

    @staticmethod
    def make_forward_sk(edge_type: str, from_node_id: str, to_node_id: str) -> str:
        return GraphModel.make_forward_sk(edge_type, from_node_id, to_node_id)

    @staticmethod
    def make_reverse_sk(edge_type: str, to_node_id: str, from_node_id: str) -> str:
        return GraphModel.make_reverse_sk(edge_type, to_node_id, from_node_id)

    @authorize()
    def put_edge(
        self,
        portfolio: str,
        org: str,
        edge_type: str,
        from_node_id: str,
        to_node_id: str,
        *,
        properties: Optional[Dict[str, Any]] = None,
    ) -> GraphEdge:
        return self.GRM.put_edge(
            portfolio,
            org,
            edge_type,
            from_node_id,
            to_node_id,
            properties=properties,
        )

    @authorize()
    def remove_edge(
        self,
        portfolio: str,
        org: str,
        edge_type: str,
        from_node_id: str,
        to_node_id: str,
    ) -> bool:
        return self.GRM.remove_edge(portfolio, org, edge_type, from_node_id, to_node_id)

    @authorize()
    def get_edge(
        self,
        portfolio: str,
        org: str,
        edge_type: str,
        from_node_id: str,
        to_node_id: str,
    ) -> Optional[GraphEdge]:
        return self.GRM.get_edge(portfolio, org, edge_type, from_node_id, to_node_id)

    @authorize()
    def list_edges_by_type(
        self,
        portfolio: str,
        org: str,
        edge_type: str,
        *,
        limit: int = 100,
        exclusive_start_key: Optional[Dict[str, Any]] = None,
    ) -> PageResult:
        return self.GRM.list_edges_by_type(
            portfolio,
            org,
            edge_type,
            limit=limit,
            exclusive_start_key=exclusive_start_key,
        )

    @authorize()
    def list_outgoing_edges(
        self,
        portfolio: str,
        org: str,
        edge_type: str,
        from_node_id: str,
        *,
        limit: int = 100,
        exclusive_start_key: Optional[Dict[str, Any]] = None,
    ) -> PageResult:
        return self.GRM.list_outgoing_edges(
            portfolio,
            org,
            edge_type,
            from_node_id,
            limit=limit,
            exclusive_start_key=exclusive_start_key,
        )

    @authorize()
    def list_incoming_edges(
        self,
        portfolio: str,
        org: str,
        edge_type: str,
        to_node_id: str,
        *,
        limit: int = 100,
        exclusive_start_key: Optional[Dict[str, Any]] = None,
    ) -> PageResult:
        return self.GRM.list_incoming_edges(
            portfolio,
            org,
            edge_type,
            to_node_id,
            limit=limit,
            exclusive_start_key=exclusive_start_key,
        )

    @authorize()
    def list_incoming_edges_any_type(
        self,
        portfolio: str,
        org: str,
        to_node_id: str,
        *,
        limit: int = 100,
        exclusive_start_key: Optional[Dict[str, Any]] = None,
    ) -> PageResult:
        return self.GRM.list_incoming_edges_any_type(
            portfolio,
            org,
            to_node_id,
            limit=limit,
            exclusive_start_key=exclusive_start_key,
        )

    @authorize()
    def list_edges_between_nodes(
        self,
        portfolio: str,
        org: str,
        edge_type: str,
        from_node_id: str,
        to_node_id: str,
    ) -> List[GraphEdge]:
        return self.GRM.list_edges_between_nodes(
            portfolio,
            org,
            edge_type,
            from_node_id,
            to_node_id,
        )

    @authorize()
    def traverse(
        self,
        portfolio: str,
        org: str,
        start_node_id: str,
        edge_types: Sequence[str],
        *,
        direction: str = "forward",
        max_depth: int = 3,
        per_query_limit: int = 100,
        max_nodes: int = 1_000,
        max_edges: int = 5_000,
        max_neighbors_per_node: int = 100,
        timeout_seconds: float = 10.0,
        cancel_check: Optional[Callable[[], bool]] = None,
        score_edge: Optional[Callable[[GraphEdge], float]] = None,
        min_score: Optional[float] = None,
        include_duplicate_steps: bool = True,
        return_frontier_on_stop: bool = False,
    ) -> TraversalResult:
        return self.GRM.traverse(
            portfolio,
            org,
            start_node_id,
            edge_types,
            direction=direction,
            max_depth=max_depth,
            per_query_limit=per_query_limit,
            max_nodes=max_nodes,
            max_edges=max_edges,
            max_neighbors_per_node=max_neighbors_per_node,
            timeout_seconds=timeout_seconds,
            cancel_check=cancel_check,
            score_edge=score_edge,
            min_score=min_score,
            include_duplicate_steps=include_duplicate_steps,
            return_frontier_on_stop=return_frontier_on_stop,
        )

    @authorize()
    def remove_node_edges(
        self,
        portfolio: str,
        org: str,
        node_id: str,
        edge_types: Sequence[str],
        *,
        batch_size: int = 25,
    ) -> Dict[str, int]:
        return self.GRM.remove_node_edges(
            portfolio,
            org,
            node_id,
            edge_types,
            batch_size=batch_size,
        )

    @authorize()
    def verify_node_edges_removed(
        self,
        portfolio: str,
        org: str,
        node_id: str,
        edge_types: Sequence[str],
    ) -> Dict[str, int]:
        return self.GRM.verify_node_edges_removed(portfolio, org, node_id, edge_types)

    @authorize()
    def find_orphan_edges_for_node(
        self,
        portfolio: str,
        org: str,
        node_id: str,
        edge_types: Sequence[str],
        node_exists: Callable[[str], bool],
    ) -> List[GraphEdge]:
        return self.GRM.find_orphan_edges_for_node(portfolio, org, node_id, edge_types, node_exists)

    @authorize()
    def scan_orphan_edges_by_type(
        self,
        portfolio: str,
        org: str,
        edge_type: str,
        node_exists: Callable[[str], bool],
        *,
        limit_pages: Optional[int] = None,
    ) -> List[GraphEdge]:
        return self.GRM.scan_orphan_edges_by_type(
            portfolio,
            org,
            edge_type,
            node_exists,
            limit_pages=limit_pages,
        )

    def remove_edges(self, edges: Iterable[GraphEdge]) -> int:
        return self.GRM.remove_edges(edges)

    @authorize()
    def sync_node_edges(
        self,
        portfolio: str,
        org: str,
        from_node_id: str,
        desired_edges: Sequence[Tuple[str, str, Optional[Dict[str, Any]]]],
        *,
        managed_edge_types: Optional[Sequence[str]] = None,
    ) -> Dict[str, int]:
        return self.GRM.sync_node_edges(
            portfolio,
            org,
            from_node_id,
            desired_edges,
            managed_edge_types=managed_edge_types,
        )

    @authorize()
    def traverse_dynamic_forward(
        self,
        portfolio: str,
        org: str,
        start_node_id: str,
        *,
        max_depth: int = 3,
        per_query_limit: int = 100,
        max_nodes: int = 1_000,
        max_edges: int = 5_000,
        max_neighbors_per_node: int = 100,
        timeout_seconds: float = 10.0,
        cancel_check: Optional[Callable[[], bool]] = None,
        include_duplicate_steps: bool = True,
        return_frontier_on_stop: bool = False,
    ) -> TraversalResult:
        """
        Forward traversal that infers edge types per node from each node ring blueprint.

        This is intended for explorer/debug scenarios where hop N may involve edge
        types that cannot be known from the start node blueprint alone.
        """
        if max_depth < 0:
            raise ValueError("max_depth must be >= 0")

        started_at = self.clock()
        visited_nodes: Set[str] = {start_node_id}
        visited_edges: Set[str] = set()
        duplicate_visits: Dict[str, int] = {}
        cycles_detected: List[List[str]] = []
        steps: List[TraversalStep] = []
        frontier: List[Tuple[str, int, List[str]]] = [(start_node_id, 0, [start_node_id])]
        stopped_reason: Optional[str] = None

        def check_cancel_or_timeout() -> None:
            if cancel_check and cancel_check():
                raise GraphQueryCancelled("Traversal cancelled")
            if timeout_seconds is not None and self.clock() - started_at > timeout_seconds:
                raise GraphQueryTimeout(f"Traversal exceeded {timeout_seconds} seconds")

        while frontier:
            check_cancel_or_timeout()
            current_node_id, depth, path = frontier.pop(0)
            if depth >= max_depth:
                continue

            neighbors_seen_for_node = 0
            try:
                ring, _ = GraphModel.split_node_id(current_node_id)
            except ValueError:
                continue

            blueprint = self._get_blueprint_for_ring(ring)
            edge_specs = self._get_edge_specs_from_blueprint(blueprint, ring)
            node_edge_types = sorted({spec["edge_type"] for spec in edge_specs})
            if not node_edge_types:
                continue

            for edge_type in node_edge_types:
                page_key = None
                while True:
                    check_cancel_or_timeout()
                    page = self.list_outgoing_edges(
                        portfolio,
                        org,
                        edge_type,
                        current_node_id,
                        limit=per_query_limit,
                        exclusive_start_key=page_key,
                    )
                    for edge in page.items:
                        check_cancel_or_timeout()
                        edge_id = edge.sk
                        if edge_id in visited_edges:
                            continue
                        visited_edges.add(edge_id)
                        next_node_id = edge.to_node_id
                        next_path = path + [next_node_id]

                        cycle_detected = next_node_id in path
                        duplicate_visit = next_node_id in visited_nodes
                        if cycle_detected:
                            cycles_detected.append(next_path)
                        if duplicate_visit:
                            duplicate_visits[next_node_id] = duplicate_visits.get(next_node_id, 0) + 1

                        if include_duplicate_steps or not duplicate_visit:
                            steps.append(
                                TraversalStep(
                                    depth=depth + 1,
                                    edge=edge,
                                    path=next_path,
                                    duplicate_visit=duplicate_visit,
                                    cycle_detected=cycle_detected,
                                )
                            )

                        if not duplicate_visit and not cycle_detected:
                            visited_nodes.add(next_node_id)
                            frontier.append((next_node_id, depth + 1, next_path))

                        neighbors_seen_for_node += 1
                        if len(visited_nodes) > max_nodes:
                            stopped_reason = "max_nodes_exceeded"
                            raise GraphTraversalBudgetExceeded(stopped_reason)
                        if len(visited_edges) > max_edges:
                            stopped_reason = "max_edges_exceeded"
                            raise GraphTraversalBudgetExceeded(stopped_reason)
                        if neighbors_seen_for_node >= max_neighbors_per_node:
                            stopped_reason = "max_neighbors_per_node_reached"
                            break

                    if stopped_reason == "max_neighbors_per_node_reached":
                        break
                    page_key = page.last_evaluated_key
                    if not page_key:
                        break

                if stopped_reason == "max_neighbors_per_node_reached":
                    break

        return TraversalResult(
            start_node_id=start_node_id,
            direction="forward",
            visited_nodes=visited_nodes,
            visited_edges=visited_edges,
            steps=steps,
            cycles_detected=cycles_detected,
            duplicate_visits=duplicate_visits,
            stopped_reason=stopped_reason,
            next_frontier=frontier if return_frontier_on_stop else None,
        )

    @authorize()
    def traverse_dynamic_backward(
        self,
        portfolio: str,
        org: str,
        start_node_id: str,
        *,
        max_depth: int = 3,
        per_query_limit: int = 100,
        max_nodes: int = 1_000,
        max_edges: int = 5_000,
        max_neighbors_per_node: int = 100,
        timeout_seconds: float = 10.0,
        cancel_check: Optional[Callable[[], bool]] = None,
        include_duplicate_steps: bool = True,
        return_frontier_on_stop: bool = False,
    ) -> TraversalResult:
        """
        Backward traversal that discovers incoming edges per node.

        Incoming edge types are declared on source blueprints, not the current
        node's blueprint, so each hop uses incoming-edge discovery rather than a
        fixed edge_types list from the start node.
        """
        if max_depth < 0:
            raise ValueError("max_depth must be >= 0")

        started_at = self.clock()
        visited_nodes: Set[str] = {start_node_id}
        visited_edges: Set[str] = set()
        duplicate_visits: Dict[str, int] = {}
        cycles_detected: List[List[str]] = []
        steps: List[TraversalStep] = []
        frontier: List[Tuple[str, int, List[str]]] = [(start_node_id, 0, [start_node_id])]
        stopped_reason: Optional[str] = None

        def check_cancel_or_timeout() -> None:
            if cancel_check and cancel_check():
                raise GraphQueryCancelled("Traversal cancelled")
            if timeout_seconds is not None and self.clock() - started_at > timeout_seconds:
                raise GraphQueryTimeout(f"Traversal exceeded {timeout_seconds} seconds")

        while frontier:
            check_cancel_or_timeout()
            current_node_id, depth, path = frontier.pop(0)
            if depth >= max_depth:
                continue

            neighbors_seen_for_node = 0
            page_key = None
            while True:
                check_cancel_or_timeout()
                page = self.list_incoming_edges_any_type(
                    portfolio,
                    org,
                    current_node_id,
                    limit=per_query_limit,
                    exclusive_start_key=page_key,
                )
                for edge in page.items:
                    check_cancel_or_timeout()
                    edge_id = edge.sk
                    if edge_id in visited_edges:
                        continue
                    visited_edges.add(edge_id)
                    next_node_id = edge.from_node_id
                    next_path = path + [next_node_id]

                    cycle_detected = next_node_id in path
                    duplicate_visit = next_node_id in visited_nodes
                    if cycle_detected:
                        cycles_detected.append(next_path)
                    if duplicate_visit:
                        duplicate_visits[next_node_id] = duplicate_visits.get(next_node_id, 0) + 1

                    if include_duplicate_steps or not duplicate_visit:
                        steps.append(
                            TraversalStep(
                                depth=depth + 1,
                                edge=edge,
                                path=next_path,
                                duplicate_visit=duplicate_visit,
                                cycle_detected=cycle_detected,
                            )
                        )

                    if not duplicate_visit and not cycle_detected:
                        visited_nodes.add(next_node_id)
                        frontier.append((next_node_id, depth + 1, next_path))

                    neighbors_seen_for_node += 1
                    if len(visited_nodes) > max_nodes:
                        stopped_reason = "max_nodes_exceeded"
                        raise GraphTraversalBudgetExceeded(stopped_reason)
                    if len(visited_edges) > max_edges:
                        stopped_reason = "max_edges_exceeded"
                        raise GraphTraversalBudgetExceeded(stopped_reason)
                    if neighbors_seen_for_node >= max_neighbors_per_node:
                        stopped_reason = "max_neighbors_per_node_reached"
                        break

                if stopped_reason == "max_neighbors_per_node_reached":
                    break
                page_key = page.last_evaluated_key
                if not page_key:
                    break

            if stopped_reason == "max_neighbors_per_node_reached":
                break

        return TraversalResult(
            start_node_id=start_node_id,
            direction="backward",
            visited_nodes=visited_nodes,
            visited_edges=visited_edges,
            steps=steps,
            cycles_detected=cycles_detected,
            duplicate_visits=duplicate_visits,
            stopped_reason=stopped_reason,
            next_frontier=frontier if return_frontier_on_stop else None,
        )

    # -----------------------------------------------------------------
    # Graph integration helpers
    # -----------------------------------------------------------------

    def _get_blueprint_controller(self):
        bpc = getattr(self, "_bpc", None)
        if bpc is None:
            from renglo.blueprint.blueprint_controller import BlueprintController
            self._bpc = BlueprintController(
                config=self.config,
                dynamodb_resource=self.GRM.dynamodb,
            )
            bpc = self._bpc
        return bpc

    def _parse_edge_source(self, source: Any):
        # Legacy format is supported:
        # "<target_blueprint>:<deprecated_target_key>:<preview>"
        # target key is ignored and always resolved as "_id".
        if isinstance(source, str):
            parts = [p.strip() for p in source.split(":")]
            if len(parts) != 3:
                return None
            to_ring, _deprecated_target_key, label_field = parts
            if not to_ring:
                return None
            label_fields = [token.strip() for token in str(label_field).split(",") if token and token.strip()]
            return {
                "to_ring": to_ring,
                "id_token": "_id",
                "label_fields": label_fields,
                "edge_type": None,
                "attribute_keys": [],
                "allow_extras": True,
                "projection_fields": [],
                "dynamic": False,
                "source_raw": source,
            }

        # Supported format:
        # {
        #   "target": "knowledge_concept",
        #   "preview": ["name"],
        #   "title": ["name", "element_type"],
        #   "label": ["DELEGATES_TO", "DELEGATED_BY"],
        #   "attributes": ["edge_taxonomy", "weight"],
        #   "allow_extras": true,
        #   "dynamic": true
        # }
        if not isinstance(source, dict):
            return None

        to_ring = source.get("target")
        preview = source.get("preview")
        if not isinstance(to_ring, str) or not to_ring.strip():
            return None

        label_fields: List[str] = []
        if isinstance(preview, list):
            label_fields = [str(token).strip() for token in preview if str(token).strip()]
        elif isinstance(preview, str) and preview.strip():
            label_fields = [token.strip() for token in preview.split(",") if token and token.strip()]

        attribute_keys = []
        raw_attributes = source.get("attributes")
        if not isinstance(raw_attributes, list):
            # Legacy blueprint key.
            raw_attributes = source.get("qualifiers")
        if isinstance(raw_attributes, list):
            attribute_keys = [str(token).strip() for token in raw_attributes if str(token).strip()]

        allow_extras = True
        if "allow_extras" in source:
            allow_extras = bool(source.get("allow_extras"))

        projection_fields: List[str] = []
        raw_projection = source.get("projection")
        if isinstance(raw_projection, list):
            projection_fields = [str(token).strip() for token in raw_projection if str(token).strip()]
        elif isinstance(raw_projection, str) and raw_projection.strip():
            projection_fields = [token.strip() for token in raw_projection.split(",") if token and token.strip()]

        title_fields: List[str] = []
        raw_title = source.get("title")
        if isinstance(raw_title, list):
            title_fields = [str(token).strip() for token in raw_title if str(token).strip()]
        elif isinstance(raw_title, str) and raw_title.strip():
            title_fields = [token.strip() for token in raw_title.split(",") if token and token.strip()]

        label_pair: List[str] = []
        raw_label = source.get("label")
        if isinstance(raw_label, list):
            label_pair = [str(token).strip() for token in raw_label if str(token).strip()]
        elif isinstance(raw_label, str) and raw_label.strip():
            label_pair = [token.strip() for token in raw_label.split(",") if token and token.strip()]

        return {
            "to_ring": to_ring.strip(),
            "id_token": "_id",
            "label_fields": label_fields,
            "title_fields": title_fields,
            "edge_labels": label_pair[:2],
            "attribute_keys": attribute_keys,
            "allow_extras": allow_extras,
            "projection_fields": projection_fields,
            "dynamic": bool(source.get("dynamic")),
            "source_raw": source,
        }

    def _implicit_edge_type(
        self,
        from_blueprint: str,
        from_field: str,
        to_blueprint: str,
        to_field: str,
    ) -> Optional[str]:
        if not from_blueprint or not from_field or not to_blueprint or not to_field:
            return None
        return f"{from_blueprint}:{from_field}:{to_blueprint}:{to_field}"

    def _is_graph_enabled(self, blueprint: Dict[str, Any]) -> bool:
        # Backward-compatible default: graphing is enabled unless explicitly disabled.
        if not isinstance(blueprint, dict):
            return True
        enabled = blueprint.get("enable_graph", True)
        return bool(enabled)

    @staticmethod
    def _is_literal_edge_enabled(field: Dict[str, Any]) -> bool:
        raw = field.get("literal_edge")
        if isinstance(raw, bool):
            return raw
        if isinstance(raw, (int, float)):
            return raw != 0
        if isinstance(raw, str):
            return raw.strip().lower() in {"1", "true", "yes", "y", "on"}
        return False

    @staticmethod
    def _to_upper_snake(raw: str) -> str:
        candidate = re.sub(r"[^A-Za-z0-9]+", "_", str(raw or "").strip())
        candidate = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", candidate)
        candidate = re.sub(r"_+", "_", candidate).strip("_")
        return candidate.upper()

    @staticmethod
    def _resolve_primary_id_field(blueprint: Dict[str, Any]) -> str:
        indexes = blueprint.get("indexes") if isinstance(blueprint, dict) else None
        if isinstance(indexes, dict):
            path = indexes.get("path")
            if isinstance(path, list):
                for entry in path:
                    entry_str = str(entry).strip()
                    if entry_str:
                        return entry_str
        return "_id"

    @staticmethod
    def _normalize_literal_scalar(value: Any) -> Any:
        if value is None:
            return None
        if isinstance(value, str):
            return value.strip()
        if isinstance(value, (int, float, bool)):
            return value
        if isinstance(value, dict):
            # Stable map ordering keeps canonical value deterministic.
            return {str(k): GraphController._normalize_literal_scalar(v) for k, v in sorted(value.items(), key=lambda kv: str(kv[0]))}
        if isinstance(value, list):
            return [GraphController._normalize_literal_scalar(v) for v in value]
        return str(value).strip()

    @staticmethod
    def _is_empty_literal_value(value: Any) -> bool:
        if value is None:
            return True
        if isinstance(value, str):
            return value.strip() == ""
        if isinstance(value, (list, dict)):
            return len(value) == 0
        return False

    def _literal_value_token(self, value: Any) -> str:
        encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        return hashlib.sha1(encoded.encode("utf-8")).hexdigest()

    def _extract_literal_edge_declarations(self, raw_value: Any, spec: Dict[str, Any]) -> List[Tuple[str, str, Dict[str, Any]]]:
        values = raw_value if isinstance(raw_value, list) else [raw_value]
        declarations: List[Tuple[str, str, Dict[str, Any]]] = []
        edge_type = str(spec.get("edge_type") or "").strip()
        label = str(spec.get("literal_edge_label") or edge_type).strip() or edge_type
        field_name = str(spec.get("field_name") or "").strip()
        if not edge_type or not field_name:
            return declarations

        seen_tokens: Set[str] = set()
        for value in values:
            normalized = self._normalize_literal_scalar(value)
            if self._is_empty_literal_value(normalized):
                continue
            value_token = self._literal_value_token(normalized)
            if value_token in seen_tokens:
                continue
            seen_tokens.add(value_token)
            to_node_id = f"_literal/{field_name}/{value_token}"
            declarations.append(
                (
                    edge_type,
                    to_node_id,
                    {
                        "value": normalized,
                        "label_forward": label,
                        "attributes": {},
                    },
                )
            )
        return declarations

    def _get_edge_specs_from_blueprint(self, blueprint, ring: str):
        if not isinstance(blueprint, dict):
            return []
        if not self._is_graph_enabled(blueprint):
            return []

        from_blueprint = blueprint.get("name") if isinstance(blueprint.get("name"), str) else ring
        primary_id_field = self._resolve_primary_id_field(blueprint)
        specs = []
        for field in blueprint.get("fields", []):
            if not isinstance(field, dict):
                continue
            field_name = field.get("name")
            if field_name is None:
                continue
            field_name_value = str(field_name)
            source = field.get("source")

            if source:
                source_parts = self._parse_edge_source(source)
                if source_parts:
                    edge_type = self._implicit_edge_type(
                        from_blueprint,
                        field_name_value,
                        source_parts["to_ring"],
                        source_parts["id_token"],
                    )
                    if edge_type:
                        specs.append(
                            {
                                "kind": "source",
                                "field_name": field_name_value,
                                "edge_type": edge_type,
                                "to_ring": source_parts["to_ring"],
                                "id_token": source_parts["id_token"],
                                "label_fields": source_parts.get("label_fields", []),
                                "title_fields": source_parts.get("title_fields", []),
                                "edge_labels": source_parts.get("edge_labels", []),
                                "attribute_keys": source_parts.get("attribute_keys", []),
                                "allow_extras": source_parts.get("allow_extras", True),
                                "projection_fields": source_parts.get("projection_fields", []),
                                "source": source_parts["source_raw"],
                            }
                        )

            if self._is_literal_edge_enabled(field):
                literal_label = f"HAS_{self._to_upper_snake(field_name_value)}"
                literal_edge_type = f"{from_blueprint}:{primary_id_field}:_literal:{field_name_value}"
                specs.append(
                    {
                        "kind": "literal",
                        "field_name": field_name_value,
                        "edge_type": literal_edge_type,
                        "literal_edge_label": literal_label,
                    }
                )
        return specs

    @staticmethod
    def _strip_projection_duplicate_bag(bag: Dict[str, Any]) -> Dict[str, Any]:
        cleaned: Dict[str, Any] = {}
        for key, value in (bag or {}).items():
            key_str = str(key)
            if key_str.startswith("to.") or key_str.startswith("from."):
                continue
            if key_str == "target_native_id":
                continue
            cleaned[key_str] = value
        return cleaned

    def _merge_edge_properties(self, current_props, next_props):
        if not isinstance(current_props, dict):
            return next_props if isinstance(next_props, dict) else None
        if not isinstance(next_props, dict):
            return current_props
        merged = dict(current_props)
        for key, value in next_props.items():
            if key in {"attributes", "extras", "qualifiers"} and isinstance(value, dict):
                # "qualifiers" kept briefly for merge of legacy stored edges.
                prior = merged.get(key) if isinstance(merged.get(key), dict) else {}
                merged[key] = self._strip_projection_duplicate_bag({**prior, **value})
            else:
                merged[key] = value
        if isinstance(merged.get("extras"), dict):
            merged["extras"] = self._strip_projection_duplicate_bag(merged["extras"])
        if isinstance(merged.get("attributes"), dict):
            merged["attributes"] = self._strip_projection_duplicate_bag(merged["attributes"])
        return merged

    def _get_ring_data_table(self):
        table = getattr(self, "_ring_data_table", None)
        if table is not None:
            return table
        table_name = str(setting(self.config, "DATA_TABLE", "") or "").strip()
        if not table_name:
            return None
        self._ring_data_table = self.dynamodb.Table(table_name)
        return self._ring_data_table

    def _load_node_projection_attributes(
        self,
        portfolio: str,
        org: str,
        node_id: str,
        cache: Dict[str, Dict[str, Any]],
    ) -> Dict[str, Any]:
        if node_id in cache:
            return cache[node_id]
        if (
            not isinstance(node_id, str)
            or not node_id
            or node_id.startswith("_literal/")
            or node_id.startswith("_dangling/")
        ):
            cache[node_id] = {}
            return cache[node_id]
        try:
            ring, idx = GraphModel.split_node_id(node_id)
        except ValueError:
            cache[node_id] = {}
            return cache[node_id]

        table = self._get_ring_data_table()
        if table is None:
            cache[node_id] = {}
            return cache[node_id]

        portfolio_index = f"irn:data:{portfolio}:{org}:{ring}"
        doc_index = idx
        response = table.get_item(
            Key={
                "portfolio_index": portfolio_index,
                "doc_index": doc_index,
            }
        )
        item = response.get("Item")
        if not isinstance(item, dict):
            cache[node_id] = {}
            return cache[node_id]

        attrs = item.get("attributes")
        extracted: Dict[str, Any] = dict(attrs) if isinstance(attrs, dict) else {}
        reserved = {
            "portfolio_index",
            "doc_index",
            "path_index",
            "index_a",
            "index_b",
            "index_c",
            "index_d",
            "index_e",
            "modified",
            "added",
            "attributes",
        }
        for key, value in item.items():
            if key not in reserved and key not in extracted:
                extracted[key] = value

        cache[node_id] = extracted
        return extracted

    @staticmethod
    def _assemble_node_caption(attributes: Dict[str, Any], field_order: List[str]) -> Optional[str]:
        if not isinstance(attributes, dict) or not field_order:
            return None
        parts: List[str] = []
        for field_name in field_order:
            raw = attributes.get(field_name)
            if raw is None or isinstance(raw, (dict, list)):
                continue
            text = str(raw).strip()
            if text:
                parts.append(text)
        return " | ".join(parts) if parts else None

    def _build_edge_projection(
        self,
        spec: Dict[str, Any],
        *,
        portfolio: str,
        org: str,
        to_node_id: str,
        outgoing_attributes: Dict[str, Any],
        node_attr_cache: Dict[str, Dict[str, Any]],
        projection_updated: str,
    ) -> Optional[Dict[str, Any]]:
        projection_fields = spec.get("projection_fields")
        if not isinstance(projection_fields, list) or not projection_fields:
            return None

        from_attrs = outgoing_attributes if isinstance(outgoing_attributes, dict) else {}
        to_attrs = self._load_node_projection_attributes(
            portfolio=portfolio,
            org=org,
            node_id=to_node_id,
            cache=node_attr_cache,
        )

        projection: Dict[str, Any] = {}
        for field_name_raw in projection_fields:
            field_name = str(field_name_raw).strip()
            if not field_name:
                continue
            if field_name in from_attrs:
                projection[f"from.{field_name}"] = from_attrs.get(field_name)
            if field_name in to_attrs:
                projection[f"to.{field_name}"] = to_attrs.get(field_name)

        caption_fields = (
            spec.get("title_fields")
            or spec.get("label_fields")
            or projection_fields
        )
        if isinstance(caption_fields, list) and caption_fields:
            from_caption = self._assemble_node_caption(from_attrs, caption_fields)
            to_caption = self._assemble_node_caption(to_attrs, caption_fields)
            if from_caption:
                projection["from._caption"] = from_caption
            if to_caption:
                projection["to._caption"] = to_caption

        projection["_updated"] = projection_updated
        return projection

    def _extract_edge_declarations(
        self,
        raw_value,
        spec,
        *,
        portfolio: str,
        org: str,
        from_node_id: str,
        outgoing_attributes: Dict[str, Any],
        node_attr_cache: Dict[str, Dict[str, Any]],
        projection_updated: str,
    ):
        values = raw_value if isinstance(raw_value, list) else [raw_value]
        declarations = []

        for value in values:
            if value is None:
                continue

            value_obj = value if isinstance(value, dict) else {}
            target_obj = value_obj.get("target") if isinstance(value_obj.get("target"), dict) else {}

            candidate_ids = []
            id_token = spec.get("id_token")
            if isinstance(id_token, str) and id_token:
                candidate_ids.append(target_obj.get(id_token))
                candidate_ids.append(value_obj.get(id_token))
            candidate_ids.extend(
                [
                    target_obj.get("id"),
                    target_obj.get("_id"),
                    target_obj.get("value"),
                    value_obj.get("_id"),
                    value_obj.get("id"),
                    value_obj.get("to_id"),
                    value_obj.get("value"),
                    value,
                ]
            )

            to_id = None
            for candidate in candidate_ids:
                if candidate is None or isinstance(candidate, (dict, list)):
                    continue
                candidate_str = str(candidate).strip()
                if candidate_str:
                    to_id = candidate_str
                    break
            if not to_id:
                continue

            edge_type = spec.get("edge_type")
            if not isinstance(edge_type, str) or not edge_type.strip():
                continue

            edge_props = {}
            declared_attributes = list(spec.get("attribute_keys") or [])
            # Legacy edge-spec key from older graph controllers.
            if not declared_attributes and isinstance(spec.get("qualifier_keys"), list):
                declared_attributes = [
                    str(token).strip() for token in spec.get("qualifier_keys", []) if str(token).strip()
                ]
            allow_extras = bool(spec.get("allow_extras", True))

            raw_attributes = value_obj.get("attributes")
            if not isinstance(raw_attributes, dict):
                raw_attributes = value_obj.get("qualifiers") if isinstance(value_obj.get("qualifiers"), dict) else {}
            raw_extras = value_obj.get("extras")
            if not isinstance(raw_extras, dict):
                # Legacy link bag: unfiltered properties.
                raw_extras = value_obj.get("properties") if isinstance(value_obj.get("properties"), dict) else {}

            attributes: Dict[str, Any] = {}
            if isinstance(raw_attributes, dict):
                if declared_attributes:
                    for attribute_key in declared_attributes:
                        if attribute_key in raw_attributes:
                            attributes[attribute_key] = raw_attributes[attribute_key]
                else:
                    attributes.update(raw_attributes)

            # Promote declared keys that handlers still put in extras/properties.
            if declared_attributes and isinstance(raw_extras, dict):
                for attribute_key in declared_attributes:
                    if attribute_key in raw_extras and attribute_key not in attributes:
                        attributes[attribute_key] = raw_extras[attribute_key]

            if declared_attributes:
                for attribute_key in declared_attributes:
                    if attribute_key in value_obj and attribute_key not in attributes:
                        attributes[attribute_key] = value_obj[attribute_key]

            extras: Dict[str, Any] = {}
            if allow_extras and isinstance(raw_extras, dict):
                for key, value in raw_extras.items():
                    key_str = str(key)
                    if declared_attributes and key_str in declared_attributes:
                        continue
                    if key_str.startswith("to.") or key_str.startswith("from."):
                        continue
                    extras[key_str] = value
            # Non-declared attributes keys become extras when allowlisted.
            if allow_extras and isinstance(raw_attributes, dict) and declared_attributes:
                for key, value in raw_attributes.items():
                    if key not in declared_attributes and key not in extras:
                        extras[key] = value

            spec_edge_labels = spec.get("edge_labels") if isinstance(spec.get("edge_labels"), list) else []
            raw_value_label = value_obj.get("label")
            value_edge_labels = []
            if isinstance(raw_value_label, list):
                value_edge_labels = [str(token).strip() for token in raw_value_label if str(token).strip()]
            elif isinstance(raw_value_label, str) and raw_value_label.strip():
                value_edge_labels = [token.strip() for token in raw_value_label.split(",") if token and token.strip()]

            resolved_edge_labels = value_edge_labels if value_edge_labels else spec_edge_labels
            forward_edge_label = resolved_edge_labels[0] if len(resolved_edge_labels) > 0 else edge_type.strip()
            backward_edge_label = resolved_edge_labels[1] if len(resolved_edge_labels) > 1 else edge_type.strip()

            if attributes:
                edge_props["attributes"] = self._strip_projection_duplicate_bag(attributes)
            if extras:
                edge_props["extras"] = self._strip_projection_duplicate_bag(extras)
            edge_props["label_forward"] = forward_edge_label
            edge_props["label_backward"] = backward_edge_label

            if isinstance(to_id, str) and to_id.startswith("_dangling/"):
                to_node_id = to_id
            else:
                to_node_id = self.make_node_id(spec["to_ring"], to_id)
            projection = self._build_edge_projection(
                spec,
                portfolio=portfolio,
                org=org,
                to_node_id=to_node_id,
                outgoing_attributes=outgoing_attributes,
                node_attr_cache=node_attr_cache,
                projection_updated=projection_updated,
            )
            if projection is not None:
                edge_props["projection"] = projection

            declarations.append((edge_type.strip(), to_id, edge_props))

        return declarations

    def _build_desired_edges(self, portfolio: str, org: str, from_node_id: str, edge_specs, attributes):
        if not isinstance(attributes, dict):
            return []

        desired_by_key = {}
        node_attr_cache: Dict[str, Dict[str, Any]] = {}
        projection_updated = str(int(self.clock()))
        for spec in edge_specs:
            field_name = spec["field_name"]
            if field_name not in attributes:
                continue
            if spec.get("kind") == "literal":
                declarations = self._extract_literal_edge_declarations(attributes.get(field_name), spec)
            else:
                declarations = self._extract_edge_declarations(
                    attributes.get(field_name),
                    spec,
                    portfolio=portfolio,
                    org=org,
                    from_node_id=from_node_id,
                    outgoing_attributes=attributes,
                    node_attr_cache=node_attr_cache,
                    projection_updated=projection_updated,
                )
            for edge_type, to_id, edge_props in declarations:
                if spec.get("kind") == "literal":
                    to_node_id = to_id
                elif isinstance(to_id, str) and to_id.startswith("_dangling/"):
                    to_node_id = to_id
                else:
                    to_node_id = self.make_node_id(spec["to_ring"], to_id)
                key = (edge_type, to_node_id)
                desired_by_key[key] = self._merge_edge_properties(desired_by_key.get(key), edge_props)

        return [(edge_type, to_node_id, props) for (edge_type, to_node_id), props in desired_by_key.items()]

    @authorize()
    def upsert_edge_and_verify(self, portfolio, org, edge_type, from_node_id, to_node_id, properties=None):
        before = self.get_edge(portfolio, org, edge_type, from_node_id, to_node_id)
        self.put_edge(
            portfolio,
            org,
            edge_type,
            from_node_id,
            to_node_id,
            properties=properties or {},
        )
        after = self.get_edge(portfolio, org, edge_type, from_node_id, to_node_id)
        return {
            'success': after is not None,
            'existed_before': before is not None,
            'exists_after': after is not None,
        }

    @authorize()
    def remove_edge_and_verify(self, portfolio, org, edge_type, from_node_id, to_node_id):
        existed_before = self.get_edge(portfolio, org, edge_type, from_node_id, to_node_id) is not None
        removed = self.remove_edge(portfolio, org, edge_type, from_node_id, to_node_id)
        exists_after = self.get_edge(portfolio, org, edge_type, from_node_id, to_node_id) is not None

        return {
            'success': not exists_after,
            'existed_before': existed_before,
            'removed': bool(removed),
            'exists_after': exists_after,
        }

    def _get_blueprint_for_ring(
        self,
        ring: str,
        blueprint_handle: Optional[str] = None,
        *,
        force_refresh: bool = False,
    ):
        bpc = self._get_blueprint_controller()
        if not bpc:
            return {}

        handles: List[str] = []
        if blueprint_handle:
            handles.append(str(blueprint_handle))
        cfg_handle = self.config.get("BLUEPRINT_HANDLE")
        if cfg_handle:
            handles.append(str(cfg_handle))
        handles.append("irma")

        seen = set()
        for handle in handles:
            if not handle or handle in seen:
                continue
            seen.add(handle)

            cache_key = (handle, ring)
            cached = None if force_refresh else self._blueprint_cache.get(cache_key)
            if cached is not None:
                blueprint = cached
            else:
                blueprint = bpc.get_blueprint(handle, ring, "last")
                if isinstance(blueprint, dict):
                    self._blueprint_cache[cache_key] = blueprint

            if isinstance(blueprint, dict) and isinstance(blueprint.get("fields"), list):
                return blueprint

        # Return the last attempted shape for diagnostics compatibility.
        return blueprint if "blueprint" in locals() else {}

    @authorize()
    def sync_document_graph_edges(self, portfolio, org, ring, idx, attributes, blueprint_handle: Optional[str] = None):
        # Writes should read the latest blueprint shape so newly-declared source
        # options (e.g. projection) apply without requiring process restart.
        blueprint = self._get_blueprint_for_ring(
            ring,
            blueprint_handle=blueprint_handle,
            force_refresh=True,
        )
        edge_specs = self._get_edge_specs_from_blueprint(blueprint, ring)
        if not edge_specs:
            return {'success': True, 'skipped': True, 'reason': 'No valid blueprint source relationships found'}

        from_node_id = GraphController.make_node_id(ring, idx)
        desired_edges = self._build_desired_edges(portfolio, org, from_node_id, edge_specs, attributes)
        managed_edge_types = sorted({spec["edge_type"] for spec in edge_specs})

        sync_result = self.sync_node_edges(
            portfolio,
            org,
            from_node_id,
            desired_edges=desired_edges,
            managed_edge_types=managed_edge_types or None,
        )

        missing = 0
        for edge_type, to_node_id, _ in desired_edges:
            if self.get_edge(portfolio, org, edge_type, from_node_id, to_node_id) is None:
                missing += 1

        return {
            'success': missing == 0,
            'node_id': from_node_id,
            'managed_edge_types': managed_edge_types,
            'edge_specs': len(edge_specs),
            'sync': sync_result,
            'missing_desired_edges': missing,
        }

    @authorize()
    def remove_document_graph_edges(self, portfolio, org, ring, idx, attributes, blueprint_handle: Optional[str] = None):
        blueprint = self._get_blueprint_for_ring(
            ring,
            blueprint_handle=blueprint_handle,
            force_refresh=True,
        )
        edge_specs = self._get_edge_specs_from_blueprint(blueprint, ring)
        managed_edge_types = sorted({spec["edge_type"] for spec in edge_specs})
        if not managed_edge_types:
            return {'success': True, 'skipped': True, 'reason': 'No valid blueprint source relationships found'}

        node_id = GraphController.make_node_id(ring, idx)
        remove_result = self.remove_node_edges(portfolio, org, node_id, managed_edge_types)
        verification = self.verify_node_edges_removed(portfolio, org, node_id, managed_edge_types)

        return {
            'success': verification.get('remaining', 0) == 0,
            'node_id': node_id,
            'managed_edge_types': managed_edge_types,
            'remove': remove_result,
            'verification': verification,
        }


if __name__ == "__main__":
    graph = GraphController(config={"GRAPH_TABLE": "renglo_graph", "REGION": "us-east-1"})

    portfolio = "p_acme"
    org = "o_hotelco"

    reservation = GraphController.make_node_id("Reservation", "resv_123")
    user = GraphController.make_node_id("User", "u_001")
    hotel = GraphController.make_node_id("Hotel", "h_999")

    graph.put_edge(portfolio, org, "BOOKED_BY", reservation, user)
    graph.put_edge(portfolio, org, "FOR_HOTEL", reservation, hotel)

    outgoing = graph.list_outgoing_edges(portfolio, org, "BOOKED_BY", reservation)
    print(outgoing.items)

    result = graph.traverse(
        portfolio,
        org,
        start_node_id=reservation,
        edge_types=["BOOKED_BY", "FOR_HOTEL"],
        max_depth=2,
        timeout_seconds=5,
    )
    print(result.visited_nodes)
