"""An update rebuilds every slot key from the latest stored document."""

from __future__ import annotations

import copy
import logging
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from botocore.exceptions import ClientError  # noqa: E402

from renglo.data.data_controller import DataController  # noqa: E402
from renglo.data.data_model import DataModel  # noqa: E402
from renglo.data.submodels.data_model_aws import DataModel as AwsDataModel  # noqa: E402

SCHEMA = {
    "name": "birds",
    "version": "1.0.0",
    "uri": "",
    "fields": [
        {"name": "habitat", "type": "string", "index": "a"},
        {"name": "name", "type": "string", "index": "b"},
        {"name": "note", "type": "string"},
    ],
}


class Table:
    """One DynamoDB item. Understands the expressions put_a_b_c sends."""

    def __init__(self):
        self.item = None
        self.writes = []
        self.before_write = None

    def put_item(self, Item):
        self.item = copy.deepcopy(Item)

    def get_item(self, Key, **_):
        return {"Item": copy.deepcopy(self.item)} if self.item else {}

    def update_item(self, **call):
        if self.before_write:
            self.before_write(self.item)
        names, values = call["ExpressionAttributeNames"], call["ExpressionAttributeValues"]
        condition = call.get("ConditionExpression", "")
        failed = (":seen" in values and self.item.get("modified") != values[":seen"]) or (
            "attribute_not_exists" in condition and "modified" in self.item)
        if failed:
            raise ClientError({"Error": {"Code": "ConditionalCheckFailedException", "Message": "x"}}, "UpdateItem")
        self.writes.append(call)
        expression = call["UpdateExpression"]
        set_part, _, remove_part = expression.partition(" REMOVE ")
        for part in set_part.split(" ", 1)[1].split(","):
            target, value = (side.strip() for side in part.split("="))
            if target.startswith("attributes."):
                self.item["attributes"][names[target.split(".")[1]]] = values[value]
            else:
                self.item[names.get(target, target)] = values[value]
        for target in [piece.strip() for piece in remove_part.split(",") if piece.strip()]:
            self.item.pop(names.get(target, target), None)
        return {"Attributes": {}}


class ReindexTests(unittest.TestCase):
    def setUp(self):
        self.table = Table()
        store = AwsDataModel.__new__(AwsDataModel)
        store.data_table = self.table
        model = DataModel.__new__(DataModel)
        model._impl = store
        self.schema = copy.deepcopy(SCHEMA)
        data = DataController.__new__(DataController)
        data.config, data.logger, data.DAM = {}, logging.getLogger("test"), model
        data.BPC = MagicMock()
        data.BPC.get_blueprint.side_effect = lambda *_: self.schema
        data.ring_is_deleted = lambda *_: False
        data._sync_saved_document = MagicMock()
        data._governed = lambda *_: False
        self.data = data

    def create(self):
        item = self.data.construct_post_item("p", "o", "birds", {"habitat": "desert", "name": "Owl", "note": ""})
        self.data.DAM.post_a_b("p", "o", "birds", item)
        self.where = ("p", "o", "birds", item["_id"])

    def update(self, **changes):
        return DataController.put_a_b_c.__wrapped__(self.data, *self.where, changes)

    def test_an_indexed_field_moves_the_key_in_the_same_write(self):
        self.create()
        self.assertEqual(self.table.item["portfolio_index"], "irn:data:p:o:birds")
        self.assertEqual(self.table.item["doc_index"], self.where[3])
        self.assertEqual(self.update(habitat="forest")[1], 200)
        self.assertEqual(self.table.item["index_a"], "forest")
        self.assertEqual(self.table.item["index_b"], "Owl")
        self.assertEqual(len(self.table.writes), 1)
        self.assertIn("ConditionExpression", self.table.writes[0])

    def test_other_fields_leave_the_key(self):
        self.create()
        self.update(note="seen")
        self.assertNotIn(":index_a", self.table.writes[0]["ExpressionAttributeValues"])

    def test_no_change_writes_nothing(self):
        self.create()
        self.assertEqual(self.update(name="Owl")[1], 200)
        self.assertEqual(self.table.writes, [])

    def test_a_stale_or_missing_key_is_repaired(self):
        self.create()
        self.table.item["index_a"] = "old"
        self.update(name="Owl")
        self.assertEqual(self.table.item["index_a"], "desert")
        del self.table.item["index_a"]
        del self.table.item["modified"]
        self.update(note="seen")
        self.assertEqual(self.table.item["index_a"], "desert")

    def test_a_concurrent_update_is_kept_in_the_key(self):
        self.create()

        def race(item):
            self.table.before_write = None
            item["attributes"]["name"] = "Hawk"
            item["index_b"] = "Hawk"
            item["modified"] = "later"

        self.table.before_write = race
        self.assertEqual(self.update(habitat="forest")[1], 200)
        self.assertEqual(self.table.item["index_a"], "forest")
        self.assertEqual(self.table.item["index_b"], "Hawk")
        synced = self.data._sync_saved_document.call_args[0][5]
        self.assertEqual(synced["attributes"]["name"], "Hawk")

    def test_endless_conflicts_give_up(self):
        self.create()
        self.table.before_write = lambda item: item.update(modified=item["modified"] + "x")
        self.assertEqual(self.update(habitat="forest")[1], 500)
        self.assertEqual(self.table.item["attributes"]["habitat"], "desert")

    def test_an_empty_value_removes_the_slot(self):
        self.create()
        self.update(habitat="")
        self.assertNotIn("index_a", self.table.item)
        self.assertEqual(self.table.item["index_b"], "Owl")

    def test_a_slot_the_schema_no_longer_uses_is_removed(self):
        self.create()
        self.schema["fields"][1].pop("index")
        self.schema["version"] = "2.0.0"
        self.update(note="seen")
        self.assertNotIn("index_b", self.table.item)
        self.assertEqual(self.table.item["index_a"], "desert")
        self.assertEqual(self.table.item["blueprint_version"], "2.0.0")

    def test_a_time_only_key_keeps_its_creation_time(self):
        self.schema["fields"] = [{"name": n, "type": "string"} for n in ("habitat", "name", "note")]
        self.schema["indexes"] = {"time": ["name"]}
        self.create()
        kept = self.table.item["index_a"]
        self.assertEqual(self.update(name="Hawk")[1], 200)
        self.assertEqual(self.table.item["index_a"], kept)

    def test_fields_added_by_a_direct_caller_are_saved(self):
        self.create()
        item = self.data.construct_put_item(*self.where, {"name": "Hawk"})
        item["attributes"]["stamp"] = "1"
        self.data.DAM.put_a_b_c(*self.where, item)
        self.assertEqual(self.table.item["attributes"]["stamp"], "1")
        self.assertEqual(self.table.item["index_b"], "Hawk")


if __name__ == "__main__":
    unittest.main()
