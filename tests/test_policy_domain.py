#!/usr/bin/env python3
"""Extension domain: which subjects an extension owns."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from renglo.auth.actions import DOMAIN_OWN, PLATFORM_COORDINATE, ObjectType, core_catalog  # noqa: E402
from renglo.auth.domain import (  # noqa: E402
    DomainError,
    domain_from_parts,
    domain_from_workspace,
)
from renglo.auth.subjects import build_subject, parse_subject  # noqa: E402

WORKSPACE = ROOT.parents[1]


def concrete(type_name, *path):
    return build_subject(type_name, *path, portfolio="p1", org="o1")


class ContainsTests(unittest.TestCase):
    def setUp(self) -> None:
        self.schd = domain_from_parts(
            "schd",
            handlers=["check_weather", "sync_handlers"],
            blueprints=["schd_jobs", "schd_runs"],
        )

    def test_own_handlers(self) -> None:
        self.assertTrue(self.schd.contains(concrete("handler", "schd", "check_weather")))
        self.assertTrue(self.schd.contains(concrete("handler", "schd", "check_weather", "sub")))

    def test_handlers_of_another_extension(self) -> None:
        self.assertFalse(self.schd.contains(concrete("handler", "data", "batch_handler")))

    def test_handler_not_listed_is_still_in_the_namespace(self) -> None:
        # The namespace is what the extension owns. A handler removed from the
        # config does not become somebody else's.
        self.assertTrue(self.schd.contains(concrete("handler", "schd", "removed_later")))

    def test_own_collections_and_what_hangs_off_them(self) -> None:
        for type_name, path in (
            ("collection", ("schd", "schd_jobs")),
            ("document", ("schd", "schd_jobs", "abc")),
            ("file", ("schd", "schd_jobs", "a.pdf")),
            ("search", ("schd", "schd_jobs")),
        ):
            with self.subTest(type=type_name):
                self.assertTrue(self.schd.contains(concrete(type_name, *path)))

    def test_a_blueprint_has_two_coordinates(self) -> None:
        # The same name in two extensions is two different collections.
        self.assertTrue(self.schd.contains(concrete("collection", "schd", "notes")))
        self.assertFalse(self.schd.contains(concrete("collection", "data", "notes")))

    def test_the_blueprint_handle_field_is_not_a_coordinate(self) -> None:
        # Every shipped blueprint says handle "irma". That must not matter.
        self.assertFalse(self.schd.contains(concrete("collection", "irma", "schd_jobs")))

    def test_the_namespace_is_owned_not_the_list(self) -> None:
        self.assertTrue(self.schd.contains(concrete("collection", "schd", "removed_later")))

    def test_collections_of_another_extension(self) -> None:
        self.assertFalse(self.schd.contains(concrete("collection", "data", "data_onboardings")))
        self.assertFalse(self.schd.contains(concrete("document", "data", "data_onboardings", "x")))

    def test_the_extension_itself(self) -> None:
        self.assertTrue(self.schd.contains(concrete("extension", "schd")))
        self.assertFalse(self.schd.contains(concrete("extension", "data")))

    def test_platform_types_on_its_own_objects(self) -> None:
        data = domain_from_parts("data", blueprints=["data_onboardings"])
        for type_name, path in (
            ("job", ("schd", "j1")),
            ("activity", ("schd", "e1")),
            ("heartbeat", ("schd", "h1")),
            ("rule", ("schd", "r1")),
            ("graph", ("schd", "follows")),
            ("vector", ("schd", "person")),
            ("timeseries", ("schd", "a")),
            ("thread", ("schd", "person", "p1")),
            ("turn", ("schd", "person", "p1", "t1")),
            ("workspace", ("schd", "person", "p1", "t1")),
        ):
            with self.subTest(type=type_name):
                self.assertTrue(self.schd.contains(concrete(type_name, *path)))
                self.assertFalse(data.contains(concrete(type_name, *path)))

    def test_platform_types_on_the_objects_of_somebody_else(self) -> None:
        for type_name, path in (
            ("job", ("data", "j1")),
            ("rule", ("data", "r1")),
            ("graph", ("data", "follows")),
            ("thread", ("data", "person", "p1")),
        ):
            with self.subTest(type=type_name):
                self.assertFalse(self.schd.contains(concrete(type_name, *path)))

    def test_objects_that_no_extension_owns(self) -> None:
        for type_name, path in (
            ("collection", (PLATFORM_COORDINATE, "sys_threads")),
            ("file", (PLATFORM_COORDINATE, "_tmp", "x")),
            ("job", (PLATFORM_COORDINATE, "j1")),
        ):
            with self.subTest(type=type_name):
                self.assertFalse(self.schd.contains(concrete(type_name, *path)))

    def test_own_types_by_prefix(self) -> None:
        self.assertTrue(self.schd.contains(concrete("schd.campaign", "x")))
        self.assertFalse(self.schd.contains(concrete("data.campaign", "x")))

    def test_a_prefix_lookalike_is_not_owned(self) -> None:
        # "schdx" must not own "schd.*" types and "schd" must not own "schdx".
        self.assertFalse(self.schd.contains(concrete("schdx.campaign", "x")))
        self.assertFalse(self.schd.contains(concrete("handler", "schdx", "run")))

    def test_unknown_type_is_not_owned(self) -> None:
        self.assertFalse(self.schd.contains(concrete("spaceship", "x")))


class PatternProblemTests(unittest.TestCase):
    def setUp(self) -> None:
        self.schd = domain_from_parts("schd", blueprints=["schd_jobs", "schd_runs"])

    def problem(self, text):
        return self.schd.pattern_problem(parse_subject(text))

    def test_accepted(self) -> None:
        for text in (
            "handler:schd/*",
            "handler:schd/run_job",
            "collection:schd/schd_jobs",
            "collection:schd/schd_*",
            "collection:schd/*",
            "document:schd/schd_jobs/abc",
            "document:schd/schd_jobs/*",
            "file:schd/schd_jobs/*",
            "search:schd/schd_runs",
            "extension:schd",
            "job:schd/*",
            "job:schd/j1",
            "rule:schd/nightly",
            "graph:schd/follows",
            "vector:schd/*",
            "thread:schd/person/*",
        ):
            with self.subTest(text=text):
                self.assertIsNone(self.problem(text))

    def test_rejected(self) -> None:
        for text in (
            "handler:*",                          # every extension
            "handler:data/*",                     # somebody else
            "collection:*",                       # every extension's collections
            "collection:data/data_onboardings",   # somebody else
            "collection:schd/data_onboardings",   # not shipped by schd
            "collection:schd/zzz_*",              # matches nothing schd ships
            "collection:irma/schd_jobs",          # the legacy blueprint handle
            "extension:data",
            "job:*",                              # every extension's jobs
            "job:data/*",
            "rule:data/nightly",
            "graph:*",
            "graph:data/follows",
            "thread:*",
            "job:_platform/*",                    # no extension owns it
            "data.campaign:x",                    # belongs to another extension
        ):
            with self.subTest(text=text):
                self.assertIsNotNone(self.problem(text))

    def test_a_wildcard_collection_needs_something_to_match(self) -> None:
        empty = domain_from_parts("schd")
        found = empty.pattern_problem(parse_subject("collection:schd/*"))
        self.assertIn("ships no collections", found)

    def test_message_names_the_extension(self) -> None:
        self.assertIn("outside extension 'schd'", self.problem("job:data/*"))

    def test_own_types_accept_wildcards(self) -> None:
        self.assertIsNone(self.problem("schd.campaign:*"))

    def test_extension_declared_types_resolve_through_the_catalog(self) -> None:
        catalog = core_catalog().with_types(
            [ObjectType("schd.campaign", "c", ("campaign",), {"go": "g"}, domain=DOMAIN_OWN)]
        )
        self.assertIsNone(self.schd.pattern_problem(parse_subject("schd.campaign:*"), catalog))


class HandleTests(unittest.TestCase):
    def test_invalid_handle(self) -> None:
        for handle in ("", "Schd", "1x", "a.b", "a-b"):
            with self.subTest(handle=handle):
                with self.assertRaises(DomainError):
                    domain_from_parts(handle)


class WorkspaceTests(unittest.TestCase):
    def test_reads_handlers_and_blueprints(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw) / "acme"
            (root / "package").mkdir(parents=True)
            (root / "blueprints").mkdir()
            (root / "package" / "handlers_config.json").write_text(
                json.dumps({"handlers": {"one": "acme.handlers.one.One"}}), encoding="utf-8"
            )
            (root / "blueprints" / "acme_things.json").write_text(
                json.dumps({"handle": "irma", "name": "acme_things", "fields": []}), encoding="utf-8"
            )
            domain = domain_from_workspace(root)
        self.assertEqual(domain.handle, "acme")
        self.assertEqual(domain.handlers, frozenset({"one"}))
        self.assertEqual(domain.blueprints, frozenset({"acme_things"}))

    def test_missing_files_give_an_empty_domain(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            domain = domain_from_workspace(Path(raw) / "acme")
        self.assertEqual(domain.handlers, frozenset())
        self.assertEqual(domain.blueprints, frozenset())

    def test_unreadable_handlers_config_is_an_error(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw) / "acme"
            (root / "package").mkdir(parents=True)
            (root / "package" / "handlers_config.json").write_text("{", encoding="utf-8")
            with self.assertRaises(DomainError):
                domain_from_workspace(root)

    @unittest.skipUnless((WORKSPACE / "extensions" / "schd").is_dir(), "workspace checkout not present")
    def test_real_schd_extension(self) -> None:
        domain = domain_from_workspace(WORKSPACE / "extensions" / "schd")
        self.assertEqual(domain.handle, "schd")
        self.assertIn("sync_handlers", domain.handlers)
        self.assertIn("schd_jobs", domain.blueprints)
        self.assertTrue(domain.contains(concrete("collection", "schd", "schd_jobs")))
        self.assertFalse(domain.contains(concrete("collection", "data", "data_onboardings")))

    @unittest.skipUnless((WORKSPACE / "extensions" / "data").is_dir(), "workspace checkout not present")
    def test_real_data_extension(self) -> None:
        domain = domain_from_workspace(WORKSPACE / "extensions" / "data")
        self.assertEqual(domain.handle, "data")
        self.assertIn("batch_handler", domain.handlers)
        self.assertEqual(domain.blueprints, frozenset({"data_onboardings"}))


if __name__ == "__main__":
    unittest.main()
