"""Collection keys, slot queries, and reverse graph pages."""

from __future__ import annotations

import copy
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from boto3.dynamodb.conditions import ConditionBase  # noqa: E402

from renglo.data.collection_index import slot_keys, slot_mapping  # noqa: E402
from renglo.data.collection_keys import collection_key, parse_collection_key  # noqa: E402
from renglo.data.submodels.data_model_aws import DataModel  # noqa: E402
from renglo.graph.submodels.graph_model_aws import GraphModel  # noqa: E402


class FakeTable:
    def __init__(self, name="data"):
        self.name = name
        self.items = {}
        self.meta = self

    @property
    def client(self):
        return self

    def put_item(self, Item):
        key = (Item.get("portfolio_index") or Item.get("graph_index"), Item.get("doc_index") or Item.get("forward_index"))
        self.items[key] = copy.deepcopy(Item)

    def get_item(self, Key, **_):
        key = (Key.get("portfolio_index") or Key.get("graph_index"), Key.get("doc_index") or Key.get("forward_index"))
        item = self.items.get(key)
        return {"Item": copy.deepcopy(item)} if item else {}

    def delete_item(self, Key, **_):
        key = (Key.get("portfolio_index") or Key.get("graph_index"), Key.get("doc_index") or Key.get("forward_index"))
        self.items.pop(key, None)
        return {}

    def update_item(self, Key, UpdateExpression, ExpressionAttributeNames, ExpressionAttributeValues, **_):
        key = (Key.get("graph_index"), Key.get("forward_index"))
        item = self.items.get(key) or {"graph_index": Key["graph_index"], "forward_index": Key["forward_index"]}
        for placeholder, value in ExpressionAttributeValues.items():
            name = placeholder[1:]
            if name == "created_at" and "created_at" in item:
                continue
            item[name] = value
        self.items[key] = item

    def query(self, **kwargs):
        rows = list(self.items.values())
        index = kwargs.get("IndexName")
        condition = kwargs.get("KeyConditionExpression")
        rows = [row for row in rows if _matches(row, condition, index)]
        sort_attr = index or ("doc_index" if rows and "doc_index" in rows[0] else "forward_index")
        if index == "backward_index":
            sort_attr = "backward_index"
        rows.sort(key=lambda row: str(row.get(sort_attr) or ""), reverse=kwargs.get("ScanIndexForward") is False)
        start = kwargs.get("ExclusiveStartKey")
        if start:
            marker = str(start.get(sort_attr) or start.get("doc_index") or "")
            if kwargs.get("ScanIndexForward") is False:
                rows = [row for row in rows if str(row.get(sort_attr) or "") < marker]
            else:
                rows = [row for row in rows if str(row.get(sort_attr) or "") > marker]
        limit = kwargs.get("Limit") or len(rows)
        page = rows[:limit]
        last = None
        if len(rows) > limit and page:
            last = {
                "portfolio_index": page[-1].get("portfolio_index"),
                "doc_index": page[-1].get("doc_index"),
            }
            if index:
                last[index if index != "backward_index" else "backward_index"] = page[-1].get(
                    "backward_index" if index == "backward_index" else index
                )
            if "graph_index" in page[-1]:
                last = {
                    "graph_index": page[-1]["graph_index"],
                    "forward_index": page[-1]["forward_index"],
                    "backward_index": page[-1].get("backward_index"),
                }
        if index and index.startswith("index_"):
            page = [
                {
                    "portfolio_index": row["portfolio_index"],
                    "doc_index": row["doc_index"],
                    index: row.get(index),
                }
                for row in page
            ]
        return {"Items": copy.deepcopy(page), "LastEvaluatedKey": last}

    def batch_get_item(self, RequestItems):
        table = next(iter(RequestItems))
        found = []
        for key in RequestItems[table]["Keys"]:
            item = self.get_item(key).get("Item")
            if item:
                found.append(item)
        return {"Responses": {table: found}, "UnprocessedKeys": {}}


def _matches(row, condition, index):
    if condition is None:
        return True
    expression = condition.get_expression()
    operator = expression["operator"]
    values = expression["values"]
    if operator == "AND":
        return all(_matches(row, value, index) for value in values)
    if operator == "=":
        return row.get(values[0].name) == values[1]
    if operator == "begins_with":
        return str(row.get(values[0].name) or "").startswith(values[1])
    return False


def _store():
    table = FakeTable()
    model = DataModel.__new__(DataModel)
    model.data_table = table
    model.table_name = "data"
    model.dynamodb = table
    return model, table


class KeyTests(unittest.TestCase):
    def test_the_partition_names_the_collection(self):
        self.assertEqual(collection_key("app", "inst", "birds"), "irn:data:app:inst:birds")
        self.assertEqual(parse_collection_key("irn:data:app:inst:birds"), ("app", "inst", "birds"))

    def test_two_collections_stay_apart(self):
        model, table = _store()
        model.post_a_b("app", "one", "birds", {"_id": "a", "attributes": {"name": "Owl"}, "index_a": "Owl"})
        model.post_a_b("app", "two", "birds", {"_id": "a", "attributes": {"name": "Hawk"}, "index_a": "Hawk"})
        first = model.get_a_b("app", "one", "birds")
        second = model.get_a_b("app", "two", "birds")
        self.assertEqual([row["attributes"]["name"] for row in first["items"]], ["Owl"])
        self.assertEqual([row["attributes"]["name"] for row in second["items"]], ["Hawk"])
        self.assertEqual(model.get_a_b_c("app", "one", "birds", "a")["attributes"]["name"], "Owl")


class QueryTests(unittest.TestCase):
    def setUp(self):
        self.model, self.table = _store()
        for doc_id, name, habitat in (("1", "Owl", "forest"), ("2", "Hawk", "desert"), ("3", "Wren", "forest")):
            self.model.post_a_b("app", "inst", "birds", {
                "_id": doc_id,
                "org": "inst",
                "ring": "birds",
                "attributes": {"name": name, "habitat": habitat},
                "index_a": habitat,
                "index_b": name,
            })
        self.model.post_a_b("app", "inst", "nests", {
            "_id": "9",
            "attributes": {"name": "Nest"},
            "index_a": "forest",
        })

    def test_a_slot_query_returns_documents_in_index_order(self):
        page = self.model.get_a_b_beginswith({
            "portfolio": "app", "org": "inst", "ring": "birds",
            "slot": "a", "value": "for", "limit": 10, "sort": "asc", "lastkey": None,
        })
        self.assertEqual([row["_id"] for row in page["items"]], ["1", "3"])

    def test_descending_sort_reads_backward(self):
        page = self.model.get_a_b_beginswith({
            "portfolio": "app", "org": "inst", "ring": "birds",
            "slot": "b", "value": "", "limit": 10, "sort": "desc", "lastkey": None,
        })
        self.assertEqual([row["attributes"]["name"] for row in page["items"]], ["Wren", "Owl", "Hawk"])

    def test_ascending_sort_reads_forward(self):
        page = self.model.get_a_b_beginswith({
            "portfolio": "app", "org": "inst", "ring": "birds",
            "slot": "b", "value": "", "limit": 10, "sort": "asc", "lastkey": None,
        })
        self.assertEqual([row["attributes"]["name"] for row in page["items"]], ["Hawk", "Owl", "Wren"])

    def test_a_missing_document_is_skipped(self):
        self.table.items.pop(("irn:data:app:inst:birds", "1"))
        page = self.model.get_a_b_beginswith({
            "portfolio": "app", "org": "inst", "ring": "birds",
            "slot": "a", "value": "forest", "limit": 10, "sort": "asc", "lastkey": None,
        })
        self.assertEqual([row["_id"] for row in page["items"]], ["3"])

    def test_pagination_keeps_the_slot_cursor(self):
        first = self.model.get_a_b_beginswith({
            "portfolio": "app", "org": "inst", "ring": "birds",
            "slot": "b", "value": "", "limit": 1, "sort": "asc", "lastkey": None,
        })
        self.assertEqual(first["items"][0]["attributes"]["name"], "Hawk")
        self.assertIn("index_b", first["lastkey"])
        second = self.model.get_a_b_beginswith({
            "portfolio": "app", "org": "inst", "ring": "birds",
            "slot": "b", "value": "", "limit": 1, "sort": "asc", "lastkey": first["lastkey"],
        })
        self.assertEqual(second["items"][0]["attributes"]["name"], "Owl")


class SchemaIndexTests(unittest.TestCase):
    def test_old_single_field_path_becomes_slot_a(self):
        mapping, error = slot_mapping({"indexes": {"path": ["status"]}, "fields": [{"name": "status"}]})
        self.assertIsNone(error)
        self.assertEqual(mapping, {"a": "status"})

    def test_a_multi_field_path_cannot_convert(self):
        _mapping, error = slot_mapping({"indexes": {"path": ["status", "owner"]}})
        self.assertIn("more than one field", error)

    def test_empty_values_write_no_key(self):
        schema = {"fields": [{"name": "status", "index": "a"}]}
        keys = slot_keys(schema, {"status": ""})
        self.assertIsNone(keys["index_a"])


class VersionFilterTests(unittest.TestCase):
    def test_a_query_leaves_out_a_document_on_an_older_slot_mapping(self):
        import logging
        from unittest.mock import MagicMock
        from renglo.data.data_controller import DataController
        from renglo.data.data_model import DataModel

        current = {
            "name": "birds",
            "version": "2.0.0",
            "fields": [{"name": "habitat", "index": "a"}, {"name": "name", "index": "b"}],
        }
        older = {
            "name": "birds",
            "version": "1.0.0",
            "fields": [{"name": "name", "index": "a"}],
        }
        rows = [
            {"_id": "1", "org": "inst", "ring": "birds", "blueprint_version": "2.0.0",
             "attributes": {"habitat": "forest"}, "index_a": "forest", "portfolio_index": "irn:data:app:inst:birds"},
            {"_id": "2", "org": "inst", "ring": "birds", "blueprint_version": "1.0.0",
             "attributes": {"name": "Owl"}, "index_a": "Owl", "portfolio_index": "irn:data:app:inst:birds"},
        ]
        store = MagicMock()
        store.get_a_b_beginswith.return_value = {"items": rows, "lastkey": None}
        model = DataModel.__new__(DataModel)
        model._impl = store
        data = DataController.__new__(DataController)
        data.config, data.logger, data.DAM = {}, logging.getLogger("test"), model
        data.BPC = MagicMock()
        data.BPC.get_blueprint.side_effect = lambda handle, name, version: older if version == "1.0.0" else current
        data.BPC.list_blueprint_versions.return_value = {"success": True, "items": [older, current]}
        data.ring_is_deleted = lambda *_: False
        data._governed = lambda *_: True
        result = DataController.get_a_b_query.__wrapped__(data, {
            "portfolio": "app", "org": "inst", "ring": "birds",
            "operator": "begins_with", "index": "habitat", "value": "",
            "limit": 10, "lastkey": None, "sort": "asc",
        })
        self.assertEqual([item["_id"] for item in result["items"]], ["1"])
        rows[1]["blueprint_version"] = "2.0.0"
        rows[1]["index_a"] = "forest"
        rows[1]["attributes"] = {"habitat": "forest", "name": "Owl"}
        restored = DataController.get_a_b_query.__wrapped__(data, {
            "portfolio": "app", "org": "inst", "ring": "birds",
            "operator": "begins_with", "index": "habitat", "value": "",
            "limit": 10, "lastkey": None, "sort": "asc",
        })
        self.assertEqual([item["_id"] for item in restored["items"]], ["1", "2"])


class GraphTests(unittest.TestCase):
    def test_reverse_query_pages_with_the_table_and_index_keys(self):
        table = FakeTable("graph")
        model = GraphModel.__new__(GraphModel)
        model.table = table
        model.table_name = "graph"
        model.reverse_index_name = "backward_index"
        model.put_edge("app", "inst", "owns", "birds/1", "nests/9")
        model.put_edge("app", "inst", "owns", "birds/2", "nests/9")
        first = model.list_incoming_edges("app", "inst", "owns", "nests/9", limit=1)
        self.assertEqual(len(first.items), 1)
        self.assertIsNotNone(first.last_evaluated_key)
        self.assertIn("forward_index", first.last_evaluated_key)
        self.assertIn("backward_index", first.last_evaluated_key)
        second = model.list_incoming_edges(
            "app", "inst", "owns", "nests/9", limit=1, exclusive_start_key=first.last_evaluated_key
        )
        self.assertEqual(len(second.items), 1)
        self.assertNotEqual(first.items[0].from_node_id, second.items[0].from_node_id)


if __name__ == "__main__":
    unittest.main()
