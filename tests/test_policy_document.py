#!/usr/bin/env python3
"""Statement checks for a policy that an owner or maintainer writes."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from renglo.auth.actions import core_catalog  # noqa: E402
from renglo.auth.domain import domain_from_parts  # noqa: E402
from renglo.auth.policy_document import (  # noqa: E402
    ERROR,
    WARNING,
    errors_in,
    validate_statement,
    validate_statements,
)

CATALOG = core_catalog()


def statement(**overrides):
    body = {
        "effect": "allow",
        "subject": "collection:schd/schd_jobs",
        "actions": ["collection:get"],
    }
    body.update(overrides)
    return body


def authored(**overrides):
    return validate_statement(statement(**overrides), "s", CATALOG)


def templated(**overrides):
    domain = domain_from_parts("schd", blueprints=["schd_jobs"])
    return validate_statement(statement(**overrides), "s", CATALOG, domain)


class DocumentStatementTests(unittest.TestCase):
    """Document grants are held by the policy even though nothing enforces them."""

    def test_a_document_statement_with_an_org_is_held(self) -> None:
        problems = authored(
            subject="irn:res:document:p1:o1:schd/schd_jobs/abc",
            actions=["document:get", "document:put"],
        )
        self.assertEqual(errors_in(problems), [])
        self.assertEqual([problem.level for problem in problems], [WARNING])
        self.assertIn("stored and has no effect", problems[0].message)

    def test_a_document_statement_without_an_org_is_held(self) -> None:
        problems = authored(subject="document:schd/schd_jobs/*", actions=["document:*"])
        self.assertEqual(errors_in(problems), [])

    def test_a_deny_on_a_document_is_held(self) -> None:
        problems = authored(
            effect="deny",
            subject="irn:res:document:p1:o1:schd/schd_jobs/abc",
            actions=["document:delete"],
        )
        self.assertEqual(errors_in(problems), [])

    def test_a_document_in_any_collection_is_held(self) -> None:
        # An owner is not bound to an extension's collections.
        problems = authored(subject="document:other/anything/doc1", actions=["document:get"])
        self.assertEqual(errors_in(problems), [])

    def test_a_document_still_needs_its_collection_and_id(self) -> None:
        self.assertTrue(errors_in(authored(subject="document:schd/schd_jobs", actions=["document:get"])))

    def test_a_document_action_must_exist(self) -> None:
        self.assertTrue(errors_in(authored(subject="document:schd/schd_jobs/a", actions=["document:launch"])))


class AuthoredRulesTests(unittest.TestCase):
    def test_instance_irn_is_allowed(self) -> None:
        self.assertEqual(
            errors_in(authored(subject="irn:res:collection:p1:o1:schd/schd_jobs")),
            [],
        )

    def test_any_collection_and_any_type(self) -> None:
        self.assertEqual(errors_in(authored(subject="collection:*")), [])
        self.assertEqual(
            errors_in(authored(subject="graph:*", actions=["graph:read", "graph:write"])),
            [],
        )

    def test_global_wildcard_action(self) -> None:
        self.assertEqual(errors_in(authored(subject="collection:*", actions=["*"])), [])

    def test_type_wildcard_action(self) -> None:
        self.assertEqual(errors_in(authored(actions=["collection:*"])), [])

    def test_deny(self) -> None:
        self.assertEqual(errors_in(authored(effect="deny", actions=["collection:delete"])), [])

    def test_still_rejects_malformed_statements(self) -> None:
        self.assertTrue(errors_in(authored(effect="permit")))
        self.assertTrue(errors_in(authored(resource="x")))
        self.assertTrue(errors_in(authored(subject="nonsense")))
        self.assertTrue(errors_in(authored(subject="spaceship:x", actions=["spaceship:go"])))
        self.assertTrue(errors_in(authored(actions=[])))
        self.assertTrue(errors_in(authored(actions=["handler:run"])))  # not the subject's type
        self.assertTrue(errors_in(validate_statement("collection:get", "s", CATALOG)))


class AuthoredVersusTemplateTests(unittest.TestCase):
    """The same statement, judged by the two sets of rules."""

    def test_instance_irn(self) -> None:
        subject = "irn:res:collection:p1:o1:schd/schd_jobs"
        self.assertEqual(errors_in(authored(subject=subject)), [])
        self.assertTrue(errors_in(templated(subject=subject)))

    def test_global_wildcard_action(self) -> None:
        self.assertEqual(errors_in(authored(actions=["*"])), [])
        self.assertTrue(errors_in(templated(actions=["*"])))

    def test_a_collection_outside_the_extension(self) -> None:
        self.assertEqual(errors_in(authored(subject="collection:data/data_onboardings")), [])
        self.assertTrue(errors_in(templated(subject="collection:data/data_onboardings")))

    def test_a_platform_type(self) -> None:
        kwargs = {"subject": "graph:*", "actions": ["graph:read"]}
        self.assertEqual(errors_in(authored(**kwargs)), [])
        self.assertTrue(errors_in(templated(**kwargs)))

    def test_a_platform_type_on_the_extensions_own_objects(self) -> None:
        kwargs = {"subject": "graph:schd/follows", "actions": ["graph:read"]}
        self.assertEqual(errors_in(authored(**kwargs)), [])
        self.assertEqual(errors_in(templated(**kwargs)), [])

    def test_a_document_in_the_extensions_own_collection_is_held_by_both(self) -> None:
        kwargs = {"subject": "document:schd/schd_jobs/*", "actions": ["document:get"]}
        self.assertEqual(errors_in(authored(**kwargs)), [])
        self.assertEqual(errors_in(templated(**kwargs)), [])


class StatementListTests(unittest.TestCase):
    def test_paths_name_the_statement(self) -> None:
        problems = errors_in(
            validate_statements([statement(), statement(effect="permit")], "policy", CATALOG)
        )
        self.assertEqual(problems[0].path, "policy.statements[1]")

    def test_duplicate_sid(self) -> None:
        problems = errors_in(
            validate_statements([statement(sid="a"), statement(sid="a")], "policy", CATALOG)
        )
        self.assertEqual([problem.level for problem in problems], [ERROR])
        self.assertIn("duplicate sid", problems[0].message)

    def test_needs_a_list(self) -> None:
        for value in (None, [], "x", {}):
            with self.subTest(value=value):
                self.assertTrue(errors_in(validate_statements(value, "policy", CATALOG)))


if __name__ == "__main__":
    unittest.main()
