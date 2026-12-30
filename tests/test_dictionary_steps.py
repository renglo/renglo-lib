"""Dictionary steps edit a copy and report the step that cannot be applied."""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from renglo.blueprint.dictionary_steps import apply_steps  # noqa: E402


def _term(key, **extra):
    body = {
        "id": f"food.{key}",
        "label": key.title(),
        "description": f"The {key}.",
        "external_mappings": [],
        "status": "active",
    }
    body.update(extra)
    return body


def _dictionary():
    return {
        "id": "food.0.0.0+draft.1",
        "name": "food",
        "description": "Food terms.",
        "version": "0.0.0+draft.1",
        "status": "draft",
        "origin": "",
        "transformations": [],
        "terms": {
            "fruit": _term("fruit", external_mappings=["Fruit"]),
            "contains": _term("contains", inverse="food.belongs_to"),
            "belongs_to": _term("belongs_to", inverse="food.contains"),
        },
    }


class DictionaryStepTests(unittest.TestCase):
    def test_steps_edit_a_copy_and_a_bad_step_leaves_the_original(self):
        dictionary = _dictionary()
        edited, message = apply_steps(dictionary, [
            {"op": "set", "key": "description", "value": "Foods."},
            {"op": "addTerm", "key": "tomato", "term": {"label": "Tomato", "description": "A tomato."}},
            {"op": "addMapping", "term": "tomato", "value": "Tomato"},
            {"op": "setTerm", "key": "fruit", "field": "status", "value": "deprecated"},
            {"op": "removeMapping", "term": "fruit", "value": "Fruit"},
        ])
        self.assertIsNone(message)
        self.assertEqual(edited["description"], "Foods.")
        self.assertEqual(edited["terms"]["tomato"]["id"], "food.tomato")
        self.assertEqual(edited["terms"]["tomato"]["status"], "active")
        self.assertEqual(edited["terms"]["tomato"]["external_mappings"], ["Tomato"])
        self.assertEqual(edited["terms"]["fruit"]["status"], "deprecated")
        self.assertEqual(edited["terms"]["fruit"]["external_mappings"], [])
        self.assertNotIn("tomato", dictionary["terms"])
        self.assertEqual(dictionary["terms"]["fruit"]["status"], "active")

        untouched, message = apply_steps(dictionary, [
            {"op": "setTerm", "key": "missing", "field": "label", "value": "Missing"},
        ])
        self.assertIsNone(untouched)
        self.assertIn("missing", message)

    def test_rename_updates_the_id_and_every_inverse(self):
        edited, message = apply_steps(_dictionary(), [
            {"op": "renameTerm", "from": "contains", "to": "includes"},
        ])
        self.assertIsNone(message)
        self.assertEqual(list(edited["terms"]), ["fruit", "includes", "belongs_to"])
        self.assertEqual(edited["terms"]["includes"]["id"], "food.includes")
        self.assertEqual(edited["terms"]["belongs_to"]["inverse"], "food.includes")
        self.assertEqual(edited["terms"]["includes"]["inverse"], "food.belongs_to")

    def test_a_pair_of_inverses_can_be_set_across_steps(self):
        edited, message = apply_steps(_dictionary(), [
            {"op": "addTerm", "key": "part_of", "term": {"label": "Part of", "description": "Part of."}},
            {"op": "addTerm", "key": "has_part", "term": {"label": "Has part", "description": "Has part."}},
            {"op": "setTerm", "key": "part_of", "field": "inverse", "value": "food.has_part"},
            {"op": "setTerm", "key": "has_part", "field": "inverse", "value": "food.part_of"},
        ])
        self.assertIsNone(message)
        self.assertEqual(edited["terms"]["part_of"]["inverse"], "food.has_part")

    def test_removing_one_side_of_a_pair_is_refused_by_the_result(self):
        edited, message = apply_steps(_dictionary(), [{"op": "removeTerm", "key": "contains"}])
        self.assertIsNone(edited)
        self.assertIn("food.contains", message)

        edited, message = apply_steps(_dictionary(), [
            {"op": "removeTerm", "key": "contains"},
            {"op": "removeTerm", "key": "belongs_to"},
        ])
        self.assertIsNone(message)
        self.assertEqual(list(edited["terms"]), ["fruit"])

    def test_refusals_name_the_step(self):
        cases = [
            ([{"op": "explode"}], 'steps[0] has unknown op "explode"'),
            ([{}], "steps[0] needs an op"),
            (["nope"], "steps[0] must be an object"),
            ([{"op": "removeTerm"}], "steps[0] needs key"),
            ([{"op": "removeTerm", "key": "fruit", "extra": 1}], 'steps[0] has unknown property "extra"'),
            ([{"op": "set", "key": "name", "value": "other"}], 'steps[0] cannot set "name"'),
            ([{"op": "addTerm", "key": "fruit", "term": {}}], 'steps[0] term "fruit" already exists'),
            ([{"op": "addTerm", "key": "x", "term": "no"}], "steps[0].term must be an object"),
            ([{"op": "removeTerm", "key": "nothing"}], 'steps[0] term "nothing" was not found'),
            ([{"op": "renameTerm", "from": "fruit", "to": "fruit"}], 'steps[0] renames "fruit" to the same name'),
            ([{"op": "renameTerm", "from": "fruit", "to": "contains"}], 'steps[0] term "contains" already exists'),
            ([{"op": "setTerm", "key": "fruit", "field": "id", "value": "x"}], 'steps[0] cannot set term "id"'),
            ([{"op": "addMapping", "term": "fruit", "value": "Fruit"}], 'steps[0] term "fruit" already maps "Fruit"'),
            ([{"op": "removeMapping", "term": "fruit", "value": "Other"}], 'steps[0] term "fruit" does not map "Other"'),
            ([{"op": "addMapping", "term": "fruit", "value": " "}], "steps[0].value must be a non-blank string"),
        ]
        for steps, expected in cases:
            with self.subTest(steps=steps):
                edited, message = apply_steps(_dictionary(), steps)
                self.assertIsNone(edited)
                self.assertEqual(message, expected)

    def test_steps_must_be_a_list(self):
        edited, message = apply_steps(_dictionary(), {"op": "set"})
        self.assertIsNone(edited)
        self.assertEqual(message, "steps must be a list")


if __name__ == "__main__":
    unittest.main()
