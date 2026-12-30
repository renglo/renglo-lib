#!/usr/bin/env python3
"""Action catalog: core types, wildcards, and extension-declared types."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from renglo.auth.actions import (  # noqa: E402
    CORE_TYPE_PATTERN,
    DOMAIN_OWN,
    PLATFORM_COORDINATE,
    ActionCatalog,
    ActionError,
    ObjectType,
    action_matches,
    core_catalog,
    parse_action,
)


class ParseActionTests(unittest.TestCase):
    def test_splits_type_and_verb(self) -> None:
        self.assertEqual(parse_action("handler:run"), ("handler", "run"))

    def test_type_wildcard(self) -> None:
        self.assertEqual(parse_action("handler:*"), ("handler", "*"))

    def test_global_wildcard(self) -> None:
        self.assertEqual(parse_action("*"), ("*", "*"))

    def test_extension_type(self) -> None:
        self.assertEqual(parse_action("acme.campaign:launch"), ("acme.campaign", "launch"))

    def test_rejects_malformed(self) -> None:
        for text in ("", "run", "handler", "handler:", ":run", "a:b:c", "Handler:run", "handler:Run", "handler:ru n"):
            with self.subTest(text=text):
                with self.assertRaises(ActionError):
                    parse_action(text)


class ActionMatchesTests(unittest.TestCase):
    def test_exact(self) -> None:
        self.assertTrue(action_matches("handler:run", "handler:run"))
        self.assertFalse(action_matches("handler:run", "handler:schedule"))

    def test_type_wildcard_covers_its_own_type_only(self) -> None:
        self.assertTrue(action_matches("handler:*", "handler:schedule"))
        self.assertFalse(action_matches("handler:*", "collection:get"))

    def test_global_wildcard(self) -> None:
        self.assertTrue(action_matches("*", "collection:delete"))

    def test_a_request_is_never_a_wildcard(self) -> None:
        self.assertFalse(action_matches("*", "*"))
        self.assertFalse(action_matches("handler:*", "handler:*"))

    def test_malformed_never_matches(self) -> None:
        self.assertFalse(action_matches("nope", "handler:run"))
        self.assertFalse(action_matches("handler:run", "nope"))


class CoreCatalogTests(unittest.TestCase):
    def setUp(self) -> None:
        self.catalog = core_catalog()

    def test_has_the_types_the_controllers_use(self) -> None:
        for name in (
            "extension", "collection", "document", "file", "handler", "job",
            "activity", "heartbeat", "rule", "graph", "vector", "search",
            "timeseries", "thread", "turn", "workspace",
        ):
            with self.subTest(type=name):
                self.assertIn(name, self.catalog)

    def test_handler_actions_match_the_product_language(self) -> None:
        self.assertEqual(
            sorted(self.catalog.get("handler").actions),
            ["check", "result", "run", "schedule"],
        )

    def test_collection_actions(self) -> None:
        self.assertEqual(
            sorted(self.catalog.get("collection").actions),
            ["delete", "get", "post", "put", "query", "refresh"],
        )

    def test_extension_access_is_an_action(self) -> None:
        self.assertIsNone(self.catalog.check_action("extension:access"))

    def test_document_is_declared_but_not_evaluated(self) -> None:
        self.assertFalse(self.catalog.get("document").evaluated)
        self.assertTrue(self.catalog.get("collection").evaluated)

    def test_every_type_is_valid(self) -> None:
        # register() runs the same check, so building the catalog proves it.
        self.assertGreater(len(self.catalog.types()), 10)

    def test_action_names_are_type_colon_verb(self) -> None:
        names = self.catalog.action_names("handler")
        self.assertEqual(names, ("handler:check", "handler:result", "handler:run", "handler:schedule"))

    def test_check_action_reports_problems(self) -> None:
        self.assertIn("Unknown object type", self.catalog.check_action("spaceship:launch"))
        self.assertIn("no action", self.catalog.check_action("handler:launch"))
        self.assertIsNone(self.catalog.check_action("handler:*"))
        self.assertIsNone(self.catalog.check_action("*"))
        self.assertIn("type:verb", self.catalog.check_action("run"))

    def test_catalogs_are_independent(self) -> None:
        first = core_catalog()
        first.register(
            ObjectType("zzz", "x", ("extension", "zzz"), {"go": "go"})
        )
        self.assertNotIn("zzz", core_catalog())


class RegistrationTests(unittest.TestCase):
    def test_duplicate_type_is_refused(self) -> None:
        catalog = core_catalog()
        with self.assertRaises(ActionError):
            catalog.register(ObjectType("handler", "x", ("extension", "handler"), {"run": "r"}))

    def test_extension_type_needs_the_own_domain(self) -> None:
        catalog = ActionCatalog()
        with self.assertRaises(ActionError):
            catalog.register(ObjectType("acme.campaign", "x", ("campaign",), {"go": "g"}))
        catalog.register(
            ObjectType("acme.campaign", "x", ("campaign",), {"go": "g"}, domain=DOMAIN_OWN)
        )

    def test_core_type_cannot_claim_the_own_domain(self) -> None:
        with self.assertRaises(ActionError):
            ActionCatalog().register(
                ObjectType("campaign", "x", ("campaign",), {"go": "g"}, domain=DOMAIN_OWN)
            )

    def test_type_needs_actions_and_a_path(self) -> None:
        with self.assertRaises(ActionError):
            ActionCatalog().register(ObjectType("thing", "x", ("thing",), {}))
        with self.assertRaises(ActionError):
            ActionCatalog().register(ObjectType("thing", "x", (), {"go": "g"}))

    def test_every_core_type_belongs_to_an_extension(self) -> None:
        for object_type in core_catalog().types():
            with self.subTest(type=object_type.name):
                self.assertEqual(object_type.path[0], "extension")

    def test_a_core_type_must_start_with_the_extension(self) -> None:
        with self.assertRaises(ActionError):
            ActionCatalog().register(ObjectType("thing", "x", ("thing",), {"go": "g"}))
        ActionCatalog().register(ObjectType("thing", "x", ("extension", "thing"), {"go": "g"}))

    def test_a_blueprint_has_two_coordinates(self) -> None:
        for name in ("collection", "document", "file", "search"):
            with self.subTest(type=name):
                self.assertEqual(core_catalog().get(name).path[:2], ("extension", "blueprint"))

    def test_the_platform_coordinate_is_not_a_valid_handle(self) -> None:
        self.assertFalse(CORE_TYPE_PATTERN.match(PLATFORM_COORDINATE))

    def test_with_types_leaves_the_base_alone(self) -> None:
        base = core_catalog()
        extended = base.with_types(
            [ObjectType("acme.campaign", "x", ("campaign",), {"go": "g"}, domain=DOMAIN_OWN)]
        )
        self.assertIn("acme.campaign", extended)
        self.assertNotIn("acme.campaign", base)
        self.assertIsNone(extended.check_action("acme.campaign:go"))


if __name__ == "__main__":
    unittest.main()
