"""Ontology steps edit a copy and report the step that cannot be applied."""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from renglo.blueprint.ontology_format import ontology_errors, ontology_skeleton  # noqa: E402
from renglo.blueprint.ontology_steps import apply_steps  # noqa: E402


def _type(name, semantic, parent=None, abstract=False):
    item = {"type": name, "semantic": semantic, "description": name, "examples": []}
    if parent:
        item["parent_type"] = parent
    if abstract:
        item["abstract"] = True
    return item


def _domain(domain_id, root, types):
    return {
        "id": domain_id,
        "label": domain_id.title(),
        "semantic": f"food.domain.{domain_id}",
        "root_type": root,
        "types": types,
    }


def _relationship(label, reverse, semantic, reverse_semantic):
    return {
        "label": label,
        "semantic": semantic,
        "reverse_label": reverse,
        "reverse_semantic": reverse_semantic,
        "description": label,
        "edge_taxonomy": "structural",
        "relationship_class": "containment",
    }


def _ontology():
    document = ontology_skeleton("food")
    document["version"] = "0.0.0+draft.1"
    document["description"] = "Food."
    document["dictionaries"] = ["food.1.0.0"]
    document["relationship_classes"] = [{"id": "containment", "description": "Holds."}]
    document["edge_taxonomies"] = [{"id": "structural", "description": "Structure.", "default_weight": 1}]
    document["node_types"] = [
        _type("Food", "food.item", abstract=True),
        _type("Fruit", "food.fruit", parent="Food"),
        _type("Vegetable", "food.vegetable", parent="Food"),
    ]
    document["functional_domains"] = [
        _domain("sweet", "Food", ["Fruit"]),
        _domain("savory", "Food", ["Vegetable"]),
    ]
    document["relationship_types"] = [
        _relationship("CONTAINS", "CONTAINED_BY", "food.contains", "food.contained_by"),
        _relationship("CONTAINED_BY", "CONTAINS", "food.contained_by", "food.contains"),
    ]
    document["rules"] = [{"source_type": "Fruit", "relationship": "CONTAINS", "target_type": "Vegetable"}]
    document["canonical_alignment"] = [{"label": "CONTAINS", "canonical_label": "CONTAINED_BY"}]
    return document


class OntologyStepTests(unittest.TestCase):
    def test_the_fixture_is_an_ontology(self):
        self.assertIsNone(ontology_errors(_ontology()))

    def test_steps_edit_a_copy_and_a_bad_step_leaves_the_original(self):
        ontology = _ontology()
        edited, message = apply_steps(ontology, [
            {"op": "set", "key": "description", "value": "Foods."},
            {"op": "setPolicy", "key": "derivation", "value": "By plant part."},
            {"op": "addNodeType", "node": _type("Grain", "food.grain", parent="Food")},
            {"op": "addDomain", "domain": _domain("starch", "Food", [])},
            {"op": "addToDomain", "domain": "starch", "type": "Grain"},
            {"op": "setNodeType", "type": "Grain", "key": "description", "value": "Seeds."},
            {"op": "setDomain", "id": "starch", "key": "label", "value": "Starchy"},
            {"op": "addDictionary", "id": "place.1.0.0"},
            {"op": "removeDictionary", "id": "food.1.0.0"},
        ])
        self.assertIsNone(message)
        self.assertEqual(edited["description"], "Foods.")
        self.assertEqual(edited["classification_policy"]["derivation"], "By plant part.")
        self.assertEqual([item["type"] for item in edited["node_types"]][-1], "Grain")
        self.assertEqual(edited["node_types"][-1]["description"], "Seeds.")
        self.assertEqual(edited["functional_domains"][-1]["types"], ["Grain"])
        self.assertEqual(edited["functional_domains"][-1]["label"], "Starchy")
        self.assertEqual(edited["dictionaries"], ["place.1.0.0"])
        self.assertEqual(len(ontology["node_types"]), 3)
        self.assertEqual(ontology["dictionaries"], ["food.1.0.0"])

        untouched, message = apply_steps(ontology, [
            {"op": "setNodeType", "type": "Missing", "key": "description", "value": "x"},
        ])
        self.assertIsNone(untouched)
        self.assertIn("Missing", message)

    def test_removing_a_node_type_leaves_its_domain(self):
        edited, message = apply_steps(_ontology(), [
            {"op": "removeRule", "source_type": "Fruit", "relationship": "CONTAINS", "target_type": "Vegetable"},
            {"op": "removeNodeType", "type": "Vegetable"},
        ])
        self.assertIsNone(message)
        self.assertEqual(edited["functional_domains"][1]["types"], [])

    def test_removing_a_referenced_node_type_is_refused_by_the_result(self):
        edited, message = apply_steps(_ontology(), [{"op": "removeNodeType", "type": "Vegetable"}])
        self.assertIsNone(edited)
        self.assertIn('"Vegetable" is not a node type', message)

    def test_renaming_a_node_type_updates_everything_that_cites_it(self):
        edited, message = apply_steps(_ontology(), [
            {"op": "renameNodeType", "from": "Food", "to": "Edible"},
            {"op": "renameNodeType", "from": "Vegetable", "to": "Veg"},
        ])
        self.assertIsNone(message)
        names = [item["type"] for item in edited["node_types"]]
        self.assertEqual(names, ["Edible", "Fruit", "Veg"])
        self.assertEqual(edited["node_types"][1]["parent_type"], "Edible")
        self.assertEqual(edited["functional_domains"][0]["root_type"], "Edible")
        self.assertEqual(edited["functional_domains"][1]["types"], ["Veg"])
        self.assertEqual(edited["rules"][0]["target_type"], "Veg")

    def test_renaming_a_relationship_type_updates_rules_reverses_and_alignment(self):
        edited, message = apply_steps(_ontology(), [
            {"op": "renameRelationshipType", "from": "CONTAINS", "to": "HOLDS"},
        ])
        self.assertIsNone(message)
        self.assertEqual(edited["relationship_types"][0]["label"], "HOLDS")
        self.assertEqual(edited["relationship_types"][1]["reverse_label"], "HOLDS")
        self.assertEqual(edited["rules"][0]["relationship"], "HOLDS")
        self.assertEqual(edited["canonical_alignment"][0]["label"], "HOLDS")

    def test_relationship_classification_and_rules(self):
        edited, message = apply_steps(_ontology(), [
            {"op": "addRelationshipClass", "class": {"id": "ownership", "description": "Owns."}},
            {"op": "setRelationshipClass", "id": "ownership", "key": "description", "value": "Owns things."},
            {"op": "addEdgeTaxonomy", "taxonomy": {"id": "weak", "description": "Weak.", "default_weight": 0}},
            {"op": "setEdgeTaxonomy", "id": "weak", "key": "default_weight", "value": 0.5},
            {"op": "addRelationshipType", "relationship": {
                **_relationship("OWNS", "OWNED_BY", "food.owns", "food.owned_by"),
                "edge_taxonomy": "weak",
                "relationship_class": "ownership",
            }},
            {"op": "addRelationshipType", "relationship": {
                **_relationship("OWNED_BY", "OWNS", "food.owned_by", "food.owns"),
                "edge_taxonomy": "weak",
                "relationship_class": "ownership",
            }},
            {"op": "setRelationshipType", "label": "OWNS", "key": "description", "value": "Owns."},
            {"op": "addRule", "source_type": "Vegetable", "relationship": "OWNS", "target_type": "Fruit"},
            {"op": "setAlignment", "label": "OWNS", "canonical_label": "OWNED_BY", "notes": "Same idea."},
            {"op": "setAlignment", "label": "OWNS", "canonical_label": "OWNED_BY"},
        ])
        self.assertIsNone(message)
        self.assertEqual(edited["relationship_classes"][-1]["description"], "Owns things.")
        self.assertEqual(edited["edge_taxonomies"][-1]["default_weight"], 0.5)
        self.assertEqual(len(edited["rules"]), 2)
        self.assertEqual(edited["canonical_alignment"][-1], {"label": "OWNS", "canonical_label": "OWNED_BY"})

        edited, message = apply_steps(edited, [
            {"op": "removeAlignment", "label": "OWNS"},
            {"op": "removeRule", "source_type": "Vegetable", "relationship": "OWNS", "target_type": "Fruit"},
            {"op": "removeRelationshipType", "label": "OWNS"},
            {"op": "removeRelationshipType", "label": "OWNED_BY"},
            {"op": "removeFromDomain", "domain": "savory", "type": "Vegetable"},
            {"op": "removeDomain", "id": "savory"},
        ])
        self.assertIn('node type "Vegetable" is not listed in a functional domain', message)

    def test_clearing_a_parent_makes_a_root(self):
        edited, message = apply_steps(_ontology(), [
            {"op": "setNodeType", "type": "Fruit", "key": "parent_type", "value": None},
        ])
        self.assertIsNone(edited)
        self.assertIn("one type with no parent_type", message)

    def test_refusals_name_the_step(self):
        cases = [
            ([{"op": "explode"}], 'steps[0] has unknown op "explode"'),
            ([{}], "steps[0] needs an op"),
            (["nope"], "steps[0] must be an object"),
            ([{"op": "removeNodeType"}], "steps[0] needs type"),
            ([{"op": "removeNodeType", "type": "Fruit", "extra": 1}], 'steps[0] has unknown property "extra"'),
            ([{"op": "set", "key": "name", "value": "x"}], 'steps[0] cannot set "name"'),
            ([{"op": "setPolicy", "key": "other", "value": "x"}], 'steps[0] cannot set policy "other"'),
            ([{"op": "addNodeType", "node": "no"}], "steps[0].node must be an object"),
            ([{"op": "addNodeType", "node": {}}], "steps[0].node type is required"),
            ([{"op": "addNodeType", "node": _type("Fruit", "food.x", parent="Food")}], 'steps[0] node type "Fruit" already exists'),
            ([{"op": "removeNodeType", "type": "Nothing"}], 'steps[0] node type "Nothing" was not found'),
            ([{"op": "renameNodeType", "from": "Fruit", "to": "Fruit"}], 'steps[0] renames "Fruit" to the same name'),
            ([{"op": "renameNodeType", "from": "Fruit", "to": "Vegetable"}], 'steps[0] node type "Vegetable" already exists'),
            ([{"op": "setNodeType", "type": "Fruit", "key": "type", "value": "X"}], 'steps[0] cannot set node type "type"'),
            ([{"op": "addToDomain", "domain": "nope", "type": "Fruit"}], 'steps[0] domain "nope" was not found'),
            ([{"op": "addToDomain", "domain": "sweet", "type": "Fruit"}], 'steps[0] domain "sweet" already lists "Fruit"'),
            ([{"op": "removeFromDomain", "domain": "sweet", "type": "Vegetable"}], 'steps[0] domain "sweet" does not list "Vegetable"'),
            ([{"op": "addRule", "source_type": "Fruit", "relationship": "CONTAINS", "target_type": "Vegetable"}], "steps[0] rule Fruit CONTAINS Vegetable already exists"),
            ([{"op": "removeRule", "source_type": "Fruit", "relationship": "CONTAINS", "target_type": "Fruit"}], "steps[0] rule Fruit CONTAINS Fruit was not found"),
            ([{"op": "removeAlignment", "label": "NOPE"}], 'steps[0] alignment "NOPE" was not found'),
            ([{"op": "addDictionary", "id": "food.1.0.0"}], 'steps[0] dictionary "food.1.0.0" is already on this ontology'),
            ([{"op": "removeDictionary", "id": "none.1.0.0"}], 'steps[0] dictionary "none.1.0.0" is not on this ontology'),
        ]
        for steps, expected in cases:
            with self.subTest(steps=steps):
                edited, message = apply_steps(_ontology(), steps)
                self.assertIsNone(edited)
                self.assertEqual(message, expected)

    def test_steps_must_be_a_list(self):
        edited, message = apply_steps(_ontology(), {"op": "set"})
        self.assertIsNone(edited)
        self.assertEqual(message, "steps must be a list")


if __name__ == "__main__":
    unittest.main()
