#!/usr/bin/env python3
"""The policy engine: decisions, precedence, the backing grant, and the extension clamp."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from renglo.auth.policy_engine import (  # noqa: E402
    Attachment,
    Grants,
    Request,
    attachments_from_trees,
    decide,
    decide_all,
    grants_from_trees,
    policies_from_tree,
)
from renglo.auth.subjects import build_subject  # noqa: E402


def request(type_name, *path, action, org="o1"):
    subject = build_subject(type_name, *path, portfolio="p1", org=org)
    return Request("p1", org, subject, action)


def allow(subject, *actions, sid=""):
    return {"sid": sid, "effect": "allow", "subject": subject, "actions": list(actions)}


def deny(subject, *actions, sid=""):
    return {"sid": sid, "effect": "deny", "subject": subject, "actions": list(actions)}


def policy(name, *statements, extension=None):
    origin = {"extension": extension, "template": "staff"} if extension else {"author": "u1"}
    return {"policy_id": name, "name": name, "origin": origin, "statements": list(statements)}


def grants(*entries):
    return Grants(frozenset(entries))


SCHD_GRANT = ("t1", "o1", "schd")


class BasicDecisionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.policies = {
            "staff": policy("staff", allow("handler:schd/*", "handler:run", "handler:result"), extension="schd")
        }
        self.attachments = [Attachment("t1", "o1", "staff")]

    def decide(self, req, **overrides):
        args = {
            "attachments": self.attachments,
            "policies": self.policies,
            "grants": grants(SCHD_GRANT),
        }
        args.update(overrides)
        return decide(req, **args)

    def test_an_attached_allow(self) -> None:
        decision = self.decide(request("handler", "schd", "run_job", action="handler:run"))
        self.assertTrue(decision.allowed)
        self.assertEqual(decision.reason, "allow_statement")
        self.assertEqual(decision.matched[0]["policy_id"], "staff")
        self.assertEqual(decision.matched[0]["team_id"], "t1")

    def test_nothing_matches_is_a_deny(self) -> None:
        decision = self.decide(request("handler", "schd", "run_job", action="handler:schedule"))
        self.assertFalse(decision.allowed)
        self.assertEqual(decision.reason, "no_matching_statement")

    def test_no_attachments_is_a_deny(self) -> None:
        decision = self.decide(request("handler", "schd", "x", action="handler:run"), attachments=[])
        self.assertFalse(decision.allowed)

    def test_type_wildcard_action(self) -> None:
        policies = {"p": policy("p", allow("handler:schd/*", "handler:*"), extension="schd")}
        decision = self.decide(
            request("handler", "schd", "x", action="handler:schedule"),
            policies=policies,
            attachments=[Attachment("t1", "o1", "p")],
        )
        self.assertTrue(decision.allowed)

    def test_global_wildcard_action_in_an_authored_policy(self) -> None:
        policies = {"p": policy("p", allow("collection:*", "*"))}
        decision = self.decide(
            request("collection", "data", "notes", action="collection:delete"),
            policies=policies,
            attachments=[Attachment("t1", "o1", "p")],
        )
        self.assertTrue(decision.allowed)


class DenyTests(unittest.TestCase):
    def test_a_deny_beats_an_allow_in_the_same_policy(self) -> None:
        policies = {
            "p": policy(
                "p",
                allow("handler:schd/*", "handler:*"),
                deny("handler:schd/danger", "handler:run"),
                extension="schd",
            )
        }
        attachments = [Attachment("t1", "o1", "p")]
        safe = decide(request("handler", "schd", "ok", action="handler:run"), attachments, policies, grants(SCHD_GRANT))
        danger = decide(request("handler", "schd", "danger", action="handler:run"), attachments, policies, grants(SCHD_GRANT))
        self.assertTrue(safe.allowed)
        self.assertFalse(danger.allowed)
        self.assertEqual(danger.reason, "deny_statement")
        self.assertEqual(len(danger.matched), 2)

    def test_a_deny_in_one_team_beats_an_allow_in_another(self) -> None:
        policies = {
            "a": policy("a", allow("collection:data/notes", "collection:get")),
            "b": policy("b", deny("collection:data/notes", "collection:get")),
        }
        attachments = [Attachment("t1", "o1", "a"), Attachment("t2", "o1", "b")]
        decision = decide(
            request("collection", "data", "notes", action="collection:get"),
            attachments,
            policies,
            grants(("t1", "o1", "data"), ("t2", "o1", "data")),
        )
        self.assertFalse(decision.allowed)

    def test_an_overlay_can_narrow_a_shared_policy(self) -> None:
        policies = {
            "shared": policy("shared", allow("handler:schd/*", "handler:run"), extension="schd"),
            "overlay": policy("overlay", deny("handler:schd/payroll", "handler:run"), extension="schd"),
        }
        attachments = [Attachment("t1", "o1", "shared"), Attachment("t1", "o1", "overlay")]
        decision = decide(
            request("handler", "schd", "payroll", action="handler:run"),
            attachments,
            policies,
            grants(SCHD_GRANT),
        )
        self.assertFalse(decision.allowed)
        other_org = decide(
            request("handler", "schd", "payroll", action="handler:run", org="o2"),
            [Attachment("t1", "o2", "shared")],
            policies,
            grants(("t1", "o2", "schd")),
        )
        self.assertTrue(other_org.allowed)


class AttachmentTests(unittest.TestCase):
    def setUp(self) -> None:
        self.policies = {"p": policy("p", allow("handler:schd/*", "handler:run"), extension="schd")}

    def test_an_attachment_in_another_org_does_nothing(self) -> None:
        decision = decide(
            request("handler", "schd", "x", action="handler:run", org="o1"),
            [Attachment("t1", "o2", "p")],
            self.policies,
            grants(("t1", "o1", "schd"), ("t1", "o2", "schd")),
        )
        self.assertFalse(decision.allowed)
        self.assertEqual(decision.skipped[0]["reason"], "other_org")

    def test_the_portfolio_scope_org_applies_everywhere_the_grant_holds(self) -> None:
        attachments = [Attachment("t1", "_all", "p")]
        got = decide(
            request("handler", "schd", "x", action="handler:run", org="o1"),
            attachments,
            self.policies,
            grants(SCHD_GRANT),
        )
        self.assertTrue(got.allowed)
        no_grant_in_org = decide(
            request("handler", "schd", "x", action="handler:run", org="o2"),
            attachments,
            self.policies,
            grants(SCHD_GRANT),
        )
        self.assertFalse(no_grant_in_org.allowed)

    def test_a_request_for_the_pseudo_org_matches_its_own_attachment(self) -> None:
        decision = decide(
            request("handler", "schd", "x", action="handler:run", org="_all"),
            [Attachment("t1", "_all", "p")],
            self.policies,
            grants(("t1", "_all", "schd")),
        )
        self.assertTrue(decision.allowed)

    def test_without_the_extension_grant_the_policy_is_off(self) -> None:
        decision = decide(
            request("handler", "schd", "x", action="handler:run"),
            [Attachment("t1", "o1", "p")],
            self.policies,
            grants(),
        )
        self.assertFalse(decision.allowed)
        self.assertEqual(decision.skipped[0]["reason"], "no_backing_grant")

    def test_the_grant_must_be_the_policys_extension(self) -> None:
        decision = decide(
            request("handler", "schd", "x", action="handler:run"),
            [Attachment("t1", "o1", "p")],
            self.policies,
            grants(("t1", "o1", "data")),
        )
        self.assertFalse(decision.allowed)

    def test_an_authored_policy_needs_any_grant_in_that_org(self) -> None:
        policies = {"p": policy("p", allow("collection:data/notes", "collection:get"))}
        attachments = [Attachment("t1", "o1", "p")]
        req = request("collection", "data", "notes", action="collection:get")
        self.assertTrue(decide(req, attachments, policies, grants(("t1", "o1", "data"))).allowed)
        self.assertFalse(decide(req, attachments, policies, grants(("t1", "o2", "data"))).allowed)
        self.assertFalse(decide(req, attachments, policies, grants(("t2", "o1", "data"))).allowed)

    def test_a_missing_policy_is_skipped_not_an_error(self) -> None:
        decision = decide(
            request("handler", "schd", "x", action="handler:run"),
            [Attachment("t1", "o1", "gone")],
            {},
            grants(SCHD_GRANT),
        )
        self.assertFalse(decision.allowed)
        self.assertEqual(decision.skipped[0]["reason"], "policy_missing")


class ExtensionClampTests(unittest.TestCase):
    def test_a_bad_stored_statement_cannot_reach_outside_the_extension(self) -> None:
        # Validation would refuse this. The engine clamps it anyway.
        policies = {"p": policy("p", allow("handler:data/*", "handler:run"), extension="schd")}
        decision = decide(
            request("handler", "data", "batch_handler", action="handler:run"),
            [Attachment("t1", "o1", "p")],
            policies,
            grants(SCHD_GRANT),
        )
        self.assertFalse(decision.allowed)
        self.assertEqual(len(decision.dropped), 1)
        self.assertIn("outside extension 'schd'", decision.dropped[0]["reason"])

    def test_the_clamp_covers_a_wildcard_over_every_extension(self) -> None:
        policies = {"p": policy("p", allow("job:*", "job:pause"), extension="schd")}
        attachments = [Attachment("t1", "o1", "p")]
        own = decide(request("job", "schd", "j1", action="job:pause"), attachments, policies, grants(SCHD_GRANT))
        other = decide(request("job", "data", "j1", action="job:pause"), attachments, policies, grants(SCHD_GRANT))
        self.assertTrue(own.allowed)
        self.assertFalse(other.allowed)

    def test_a_dropped_deny_does_not_deny(self) -> None:
        policies = {"p": policy("p", deny("handler:*", "handler:run"), extension="schd")}
        decision = decide(
            request("handler", "data", "x", action="handler:run"),
            [Attachment("t1", "o1", "p")],
            policies,
            grants(SCHD_GRANT),
        )
        self.assertEqual(decision.reason, "no_matching_statement")

    def test_an_authored_policy_is_not_clamped(self) -> None:
        policies = {"p": policy("p", allow("handler:*", "handler:run"))}
        decision = decide(
            request("handler", "data", "x", action="handler:run"),
            [Attachment("t1", "o1", "p")],
            policies,
            grants(("t1", "o1", "schd")),
        )
        self.assertTrue(decision.allowed)

    def test_the_platform_coordinate_is_never_inside_an_extension(self) -> None:
        policies = {"p": policy("p", allow("collection:*", "collection:get"), extension="schd")}
        decision = decide(
            request("collection", "_platform", "sys_threads", action="collection:get"),
            [Attachment("t1", "o1", "p")],
            policies,
            grants(SCHD_GRANT),
        )
        self.assertFalse(decision.allowed)

    def test_an_invalid_origin_handle_matches_nothing(self) -> None:
        policies = {"p": policy("p", allow("handler:*", "handler:run"), extension="Bad Handle")}
        decision = decide(
            request("handler", "schd", "x", action="handler:run"),
            [Attachment("t1", "o1", "p")],
            policies,
            grants(("t1", "o1", "Bad Handle")),
        )
        self.assertFalse(decision.allowed)


class RequestTests(unittest.TestCase):
    def test_a_document_request_is_not_enforced(self) -> None:
        decision = decide(request("document", "data", "notes", "d1", action="document:get"), [], {}, grants())
        self.assertTrue(decision.allowed)
        self.assertEqual(decision.reason, "type_not_enforced")

    def test_document_statements_are_ignored(self) -> None:
        policies = {"p": policy("p", deny("document:data/notes/*", "document:get"))}
        decision = decide(
            request("collection", "data", "notes", action="collection:get"),
            [Attachment("t1", "o1", "p")],
            policies,
            grants(("t1", "o1", "data")),
        )
        self.assertEqual(decision.matched, [])

    def test_an_action_of_another_type_is_a_bad_request(self) -> None:
        decision = decide(request("handler", "schd", "x", action="collection:get"), [], {}, grants())
        self.assertFalse(decision.allowed)
        self.assertEqual(decision.reason, "bad_request")

    def test_an_unknown_action_is_a_bad_request(self) -> None:
        decision = decide(request("handler", "schd", "x", action="handler:launch"), [], {}, grants())
        self.assertEqual(decision.reason, "bad_request")

    def test_the_legacy_access_action_is_a_bad_request(self) -> None:
        decision = decide(request("handler", "schd", "x", action="access"), [], {}, grants())
        self.assertEqual(decision.reason, "bad_request")

    def test_a_request_is_never_a_wildcard_action(self) -> None:
        decision = decide(request("handler", "schd", "x", action="handler:*"), [], {}, grants())
        self.assertEqual(decision.reason, "bad_request")

    def test_a_subject_without_an_org_is_refused(self) -> None:
        subject = build_subject("handler", "schd", "x")
        decision = decide(Request("p1", "o1", subject, "handler:run"), [], {}, grants())
        self.assertEqual(decision.reason, "bad_request")

    def test_a_subject_for_another_org_is_refused(self) -> None:
        subject = build_subject("handler", "schd", "x", portfolio="p1", org="o2")
        decision = decide(Request("p1", "o1", subject, "handler:run"), [], {}, grants())
        self.assertEqual(decision.reason, "bad_request")

    def test_a_wildcard_inside_a_request_segment_is_refused(self) -> None:
        subject = build_subject("job", "schd", "j*", portfolio="p1", org="o1")
        decision = decide(Request("p1", "o1", subject, "job:get"), [], {}, grants())
        self.assertEqual(decision.reason, "bad_request")

    def test_listing_needs_a_blanket_grant(self) -> None:
        policies = {
            "one": policy("one", allow("job:schd/j1", "job:list"), extension="schd"),
            "all": policy("all", allow("job:schd/*", "job:list"), extension="schd"),
        }
        listing = request("job", "schd", "*", action="job:list")
        specific = decide(listing, [Attachment("t1", "o1", "one")], policies, grants(SCHD_GRANT))
        blanket = decide(listing, [Attachment("t1", "o1", "all")], policies, grants(SCHD_GRANT))
        self.assertFalse(specific.allowed)
        self.assertTrue(blanket.allowed)


class DecideAllTests(unittest.TestCase):
    def test_every_request_gets_its_own_decision(self) -> None:
        policies = {"p": policy("p", allow("graph:schd/follows", "graph:read"), extension="schd")}
        decisions = decide_all(
            [
                request("graph", "schd", "follows", action="graph:read"),
                request("graph", "schd", "blocks", action="graph:read"),
            ],
            [Attachment("t1", "o1", "p")],
            policies,
            grants(SCHD_GRANT),
        )
        self.assertEqual([d.allowed for d in decisions], [True, False])


class ExplainTests(unittest.TestCase):
    def test_the_explanation_names_the_policy_the_team_and_the_statement(self) -> None:
        policies = {
            "staff": policy("staff", allow("handler:schd/*", "handler:run", sid="run"), extension="schd")
        }
        decision = decide(
            request("handler", "schd", "run_job", action="handler:run"),
            [Attachment("t1", "o1", "staff"), Attachment("t2", "o9", "staff")],
            policies,
            grants(SCHD_GRANT),
        )
        explained = decision.explain()
        self.assertEqual(explained["allowed"], True)
        self.assertEqual(explained["request"]["org"], "o1")
        self.assertEqual(explained["request"]["subject"], "irn:res:handler:p1:o1:schd/run_job")
        match = explained["matched"][0]
        self.assertEqual(
            (match["policy_id"], match["policy_name"], match["sid"], match["team_id"], match["effect"]),
            ("staff", "staff", "run", "t1", "allow"),
        )
        self.assertEqual(explained["skipped"][0]["reason"], "other_org")

    def test_summary_is_short(self) -> None:
        decision = decide(request("handler", "schd", "x", action="handler:run"), [], {}, grants())
        self.assertEqual(
            set(decision.summary()), {"allowed", "reason", "subject", "action"}
        )


class TreeReaderTests(unittest.TestCase):
    def setUp(self) -> None:
        self.teams = {
            "t1": {
                "extensions": {"ext-1": {"orgs": ["o1", "o2"], "roles": []}},
                "policies": {"staff": {"orgs": ["o1"]}, "viewer": {"orgs": ["o1", "o2"]}},
            },
            "t2": {"tools": {"legacy": {"orgs": ["o1"]}}, "policies": {}},
        }
        self.portfolio = {
            "extensions": {"ext-1": {"handle": "schd"}},
            "tools": {"legacy": {"handle": "old"}},
            "policies": {"staff": {"name": "Staff", "statements": []}},
        }

    def test_attachments(self) -> None:
        found = attachments_from_trees(self.teams)
        self.assertEqual(
            found,
            [
                Attachment("t1", "o1", "staff"),
                Attachment("t1", "o1", "viewer"),
                Attachment("t1", "o2", "viewer"),
            ],
        )

    def test_grants_use_the_handle_and_the_legacy_bag(self) -> None:
        found = grants_from_trees(self.teams, self.portfolio)
        self.assertTrue(found.backs("t1", "o1", "schd"))
        self.assertTrue(found.backs("t1", "o2", "schd"))
        self.assertFalse(found.backs("t1", "o3", "schd"))
        self.assertTrue(found.backs("t2", "o1", "old"))

    def test_policies(self) -> None:
        self.assertEqual(list(policies_from_tree(self.portfolio)), ["staff"])
        self.assertEqual(policies_from_tree(None), {})

    def test_an_extension_without_a_handle_grants_nothing(self) -> None:
        found = grants_from_trees(
            {"t1": {"extensions": {"ext-1": {"orgs": ["o1"]}}}},
            {"extensions": {"ext-1": {"handle": ""}}},
        )
        self.assertFalse(found.backs("t1", "o1", None))


if __name__ == "__main__":
    unittest.main()
