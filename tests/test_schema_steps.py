"""Schema steps edit a copy and report the step that cannot be applied."""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from renglo.blueprint.schema_steps import apply_steps  # noqa: E402


def _field(name, field_type="string"):
    return {
        "name": name,
        "label": name.title(),
        "type": field_type,
        "widget": "number" if field_type == "number" else "text",
        "cardinality": "single",
        "layer": "0",
        "required": False,
        "default": 0 if field_type == "number" else "",
    }


def _schema():
    return {
        "name": "projects",
        "label": "Projects",
        "fields": [{**_field("title"), "index": "a"}, {**_field("budget", "number"), "index": "b"}],
        "dictionaries": ["food.1.0.0"],
        "transformations": [],
    }


class SchemaStepTests(unittest.TestCase):
    def test_steps_edit_a_copy_and_a_bad_step_leaves_the_original(self):
        schema = _schema()
        edited, message = apply_steps(schema, [
            {"op": "set", "key": "singleton", "value": True},
            {"op": "addField", "after": "title", "field": _field("owner")},
            {"op": "moveField", "name": "budget"},
            {"op": "removeField", "name": "owner"},
            {"op": "removeField", "name": "title"},
            {"op": "setField", "name": "budget", "key": "index", "value": ""},
            {"op": "addDictionary", "id": "place.1.0.0"},
            {"op": "removeDictionary", "id": "food.1.0.0"},
        ])
        self.assertIsNone(message)
        self.assertIs(edited["singleton"], True)
        self.assertEqual([field["name"] for field in edited["fields"]], ["budget"])
        self.assertNotIn("index", edited["fields"][0])
        self.assertEqual(edited["dictionaries"], ["place.1.0.0"])
        self.assertEqual(schema["fields"][0]["name"], "title")
        self.assertEqual(schema["fields"][1]["index"], "b")

        untouched, message = apply_steps(schema, [
            {"op": "setField", "name": "missing", "key": "label", "value": "Missing"},
        ])
        self.assertIsNone(untouched)
        self.assertIn("missing", message)
        self.assertEqual(len(schema["fields"]), 2)

    def test_rename_keeps_the_slot(self):
        edited, message = apply_steps(_schema(), [
            {"op": "renameField", "from": "title", "to": "name"},
        ])
        self.assertIsNone(message)
        self.assertEqual(edited["fields"][0]["name"], "name")
        self.assertEqual(edited["fields"][0]["index"], "a")


if __name__ == "__main__":
    unittest.main()
