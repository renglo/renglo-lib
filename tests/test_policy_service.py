"""Policies on the auth controller: documents, attachments, trees, and the gate in authorize."""

from __future__ import annotations

import json
import logging
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from renglo.auth import policies as policy_lib  # noqa: E402
from renglo.auth.actions import core_catalog  # noqa: E402
from renglo.auth.auth_trees import AuthTreeStore, MemoryTreeS3  # noqa: E402
from renglo.auth.authorize import authorize  # noqa: E402
from renglo.auth.domain import ExtensionDomain  # noqa: E402
from renglo.auth.extension_policies import LoadedExtension  # noqa: E402
from renglo.auth.subject_resolver import SubjectResolver  # noqa: E402
from renglo.auth.subjects import build_subject  # noqa: E402
from tests.test_auth_tree_membership import FakeAuth, _controller, _doc, _seed_portfolio  # noqa: E402

PORTFOLIO = "p1"
OWNER = "owner"
MEMBER = "member"

STAFF_STATEMENTS = [
    {"sid": "run", "effect": "allow", "subject": "handler:schd/*", "actions": ["handler:run", "handler:result"]},
]
MANIFEST = {
    "policy_templates": {
        "staff": {"description": "Staff", "statements": STAFF_STATEMENTS},
        "rogue": {
            "description": "Reaches outside",
            "statements": [
                {"effect": "allow", "subject": "handler:data/*", "actions": ["handler:run"]}
            ],
        },
    }
}


def schd_extension(manifest=MANIFEST):
    return LoadedExtension(
        "schd", manifest, ExtensionDomain("schd", blueprints=None), core_catalog()
    )


class PolicyFake(FakeAuth):
    """FakeAuth plus the entity and rel calls the policy service makes."""

    def get_rel(self, index, rel):
        if any(item.get("rel") == rel for item in self.rels.get(index, [])):
            return {"success": True, "document": {"index": index, "rel": rel}, "status": 200}
        return {"success": False, "message": "Not found", "status": 404}

    def create_entity(self, data):
        self.entities[(data["index"], data["_id"])] = data
        return {"success": True, "document": data, "status": 200}

    def update_entity(self, data):
        self.entities[(data["index"], data["_id"])] = data
        return {"success": True, "document": data, "status": 200}

    def delete_entity(self, **document):
        self.entities.pop((document["index"], document["_id"]), None)
        return {"success": True, "status": 200}

    def set_entity_attributes(self, index, entity_id, attributes):
        self.entities[(index, entity_id)].update(attributes)
        return {"success": True, "status": 200}


def build(config=None):
    store = PolicyFake()
    _seed_portfolio(store, PORTFOLIO, "org-1", "t1")
    store.entities[(f"irn:entity:portfolio/org:{PORTFOLIO}/*", "org-2")] = _doc(
        f"irn:entity:portfolio/org:{PORTFOLIO}/*", "org-2", "org", "Wrap"
    )
    store.entities[(f"irn:entity:portfolio/extension:{PORTFOLIO}/*", "ext-1")] = _doc(
        f"irn:entity:portfolio/extension:{PORTFOLIO}/*", "ext-1", "extension", "Schd"
    )
    store.rels[f"irn:rel:user:portfolio:{OWNER}:*"] = [{"rel": PORTFOLIO}]
    controller = _controller(store, MemoryTreeS3())
    if config:
        controller.config.update(config)
    controller.create_rel("user:team", user_id=MEMBER, team_id="t1")
    policy_lib.clear_extension_cache()
    return store, controller


def grant_extension(controller, org_id="org-1", team_id="t1"):
    controller.create_rel("team:extension", team_id=team_id, extension_id="ext-1")
    controller.create_rel(
        "team/extension:org", team_id=team_id, extension_id="ext-1", org_id=org_id
    )


class Case(unittest.TestCase):
    def setUp(self) -> None:
        self.store, self.controller = build()
        patcher = patch("renglo.auth.extension_policies.load_extension", return_value=schd_extension())
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(policy_lib.clear_extension_cache)

    def tree(self, kind, ident):
        return json.loads(self.controller.trees._client.objects[AuthTreeStore.key(kind, ident)])

    def staff(self):
        made = self.controller.instantiate_policy_template(PORTFOLIO, "schd", "staff", user_id=OWNER)
        self.assertTrue(made["success"], made)
        return made["document"]["policy_id"]


class CreateTests(Case):
    def test_an_owner_writes_a_policy_and_the_portfolio_tree_holds_it(self) -> None:
        made = self.controller.create_policy(
            PORTFOLIO,
            "Viewers",
            [{"effect": "allow", "subject": "collection:data/notes", "actions": ["collection:get"]}],
            user_id=OWNER,
        )
        self.assertTrue(made["success"], made)
        policy_id = made["document"]["policy_id"]
        self.assertEqual(made["document"]["origin"], {"author": OWNER})
        node = self.tree("portfolio", PORTFOLIO)["policies"][policy_id]
        self.assertEqual(node["name"], "Viewers")
        self.assertEqual(node["statements"][0]["actions"], ["collection:get"])

    def test_a_bad_statement_is_refused_with_the_problems(self) -> None:
        made = self.controller.create_policy(
            PORTFOLIO,
            "Broken",
            [{"effect": "maybe", "subject": "handler:schd/*", "actions": ["handler:fly"]}],
            user_id=OWNER,
        )
        self.assertFalse(made["success"])
        self.assertEqual(made["status"], 400)
        self.assertTrue(made["problems"])
        self.assertEqual(self.store.list_entity(policy_lib.policy_index(PORTFOLIO))["document"]["items"], [])

    def test_a_name_is_required(self) -> None:
        made = self.controller.create_policy(
            PORTFOLIO,
            " ",
            [{"effect": "allow", "subject": "handler:schd/*", "actions": ["handler:run"]}],
            user_id=OWNER,
        )
        self.assertEqual(made["status"], 400)

    def test_a_member_cannot_write_policies(self) -> None:
        made = self.controller.create_policy(
            PORTFOLIO,
            "Mine",
            [{"effect": "allow", "subject": "handler:schd/*", "actions": ["handler:run"]}],
            user_id=MEMBER,
        )
        self.assertFalse(made["success"])
        self.assertEqual(made["status"], 403)
        for call in (
            lambda: self.controller.list_policies(PORTFOLIO, user_id=MEMBER),
            lambda: self.controller.get_policy(PORTFOLIO, "x", user_id=MEMBER),
            lambda: self.controller.delete_policy(PORTFOLIO, "x", user_id=MEMBER),
            lambda: self.controller.attach_policy(PORTFOLIO, "t1", "x", "org-1", user_id=MEMBER),
            lambda: self.controller.explain_access(PORTFOLIO, "org-1", "handler:schd/x", "handler:run", user_id=MEMBER),
        ):
            self.assertEqual(call()["status"], 403)

    def test_a_maintainer_can(self) -> None:
        self.store.rels[f"irn:rel:user:maintainer:{MEMBER}:*"] = [{"rel": PORTFOLIO}]
        made = self.controller.create_policy(
            PORTFOLIO,
            "Mine",
            [{"effect": "allow", "subject": "handler:schd/*", "actions": ["handler:run"]}],
            user_id=MEMBER,
        )
        self.assertTrue(made["success"], made)

    def test_listing_and_reading(self) -> None:
        policy_id = self.staff()
        listed = self.controller.list_policies(PORTFOLIO, user_id=OWNER)
        self.assertEqual([item["policy_id"] for item in listed["document"]], [policy_id])
        got = self.controller.get_policy(PORTFOLIO, policy_id, user_id=OWNER)
        self.assertEqual(got["document"]["statements"][0]["sid"], "run")
        self.assertEqual(self.controller.get_policy(PORTFOLIO, "nope", user_id=OWNER)["status"], 404)


class TemplateTests(Case):
    def test_a_template_becomes_a_policy_with_its_origin(self) -> None:
        made = self.controller.instantiate_policy_template(PORTFOLIO, "schd", "staff", user_id=OWNER)
        document = made["document"]
        self.assertEqual(document["origin"]["extension"], "schd")
        self.assertEqual(document["origin"]["template"], "staff")
        self.assertEqual(len(document["origin"]["template_version"]), 12)
        self.assertEqual(document["name"], "schd: staff")
        self.assertFalse(document["diverged"])
        self.assertEqual(document["statements"], STAFF_STATEMENTS)

    def test_the_copy_does_not_alias_the_template(self) -> None:
        self.staff()
        self.assertEqual(MANIFEST["policy_templates"]["staff"]["statements"], STAFF_STATEMENTS)

    def test_an_unknown_template_is_not_found(self) -> None:
        made = self.controller.instantiate_policy_template(PORTFOLIO, "schd", "nope", user_id=OWNER)
        self.assertEqual(made["status"], 404)

    def test_an_extension_that_is_not_installed_is_not_found(self) -> None:
        made = self.controller.instantiate_policy_template(PORTFOLIO, "data", "staff", user_id=OWNER)
        self.assertEqual(made["status"], 404)

    def test_a_template_that_reaches_outside_its_extension_is_refused_again_here(self) -> None:
        made = self.controller.instantiate_policy_template(PORTFOLIO, "schd", "rogue", user_id=OWNER)
        self.assertFalse(made["success"])
        self.assertEqual(made["status"], 400)
        self.assertIn("outside extension 'schd'", json.dumps(made["problems"]))

    def test_the_templates_of_the_installed_extensions_are_listed(self) -> None:
        listed = self.controller.list_policy_templates(PORTFOLIO, user_id=OWNER)
        self.assertEqual(
            sorted(item["template"] for item in listed["document"]), ["rogue", "staff"]
        )
        self.assertTrue(all(item["extension"] == "schd" for item in listed["document"]))


class UpdateTests(Case):
    def test_an_edit_bumps_the_version_and_flags_a_template_copy_as_diverged(self) -> None:
        policy_id = self.staff()
        edited = self.controller.update_policy(
            PORTFOLIO,
            policy_id,
            statements=[{"effect": "allow", "subject": "handler:schd/*", "actions": ["handler:run"]}],
            user_id=OWNER,
        )
        self.assertTrue(edited["success"], edited)
        self.assertEqual(edited["document"]["version"], 2)
        self.assertTrue(edited["document"]["diverged"])
        self.assertEqual(self.tree("portfolio", PORTFOLIO)["policies"][policy_id]["version"], 2)

    def test_a_rename_alone_does_not_diverge(self) -> None:
        policy_id = self.staff()
        edited = self.controller.update_policy(PORTFOLIO, policy_id, name="Crew", user_id=OWNER)
        self.assertEqual(edited["document"]["name"], "Crew")
        self.assertFalse(edited["document"]["diverged"])

    def test_an_extension_policy_cannot_be_edited_outside_its_extension(self) -> None:
        policy_id = self.staff()
        edited = self.controller.update_policy(
            PORTFOLIO,
            policy_id,
            statements=[{"effect": "allow", "subject": "handler:data/*", "actions": ["handler:run"]}],
            user_id=OWNER,
        )
        self.assertEqual(edited["status"], 400)

    def test_an_authored_policy_may_reach_any_extension(self) -> None:
        made = self.controller.create_policy(
            PORTFOLIO,
            "Mine",
            [{"effect": "allow", "subject": "handler:schd/*", "actions": ["handler:run"]}],
            user_id=OWNER,
        )
        edited = self.controller.update_policy(
            PORTFOLIO,
            made["document"]["policy_id"],
            statements=[{"effect": "allow", "subject": "handler:data/*", "actions": ["handler:run"]}],
            user_id=OWNER,
        )
        self.assertTrue(edited["success"], edited)
        self.assertFalse(edited["document"]["diverged"])

    def test_an_unknown_policy_is_not_found(self) -> None:
        self.assertEqual(self.controller.update_policy(PORTFOLIO, "x", name="a", user_id=OWNER)["status"], 404)


class AttachmentTests(Case):
    def test_attaching_needs_the_extension_grant_in_that_org(self) -> None:
        policy_id = self.staff()
        refused = self.controller.attach_policy(PORTFOLIO, "t1", policy_id, "org-1", user_id=OWNER)
        self.assertEqual(refused["status"], 409)
        grant_extension(self.controller, "org-1")
        wrong_org = self.controller.attach_policy(PORTFOLIO, "t1", policy_id, "org-2", user_id=OWNER)
        self.assertEqual(wrong_org["status"], 409)
        attached = self.controller.attach_policy(PORTFOLIO, "t1", policy_id, "org-1", user_id=OWNER)
        self.assertTrue(attached["success"], attached)

    def test_the_team_tree_holds_the_attachment_not_the_statements(self) -> None:
        policy_id = self.staff()
        grant_extension(self.controller, "org-1")
        self.controller.attach_policy(PORTFOLIO, "t1", policy_id, "org-1", user_id=OWNER)
        team = self.tree("team", "t1")
        self.assertEqual(team["policies"], {policy_id: {"orgs": ["org-1"]}})

    def test_an_edit_rewrites_the_portfolio_tree_and_no_team_tree(self) -> None:
        policy_id = self.staff()
        grant_extension(self.controller, "org-1")
        self.controller.attach_policy(PORTFOLIO, "t1", policy_id, "org-1", user_id=OWNER)
        team_key = AuthTreeStore.key("team", "t1")
        before = self.controller.trees._client.puts.count(team_key)
        self.controller.update_policy(PORTFOLIO, policy_id, name="Crew", user_id=OWNER)
        self.assertEqual(self.controller.trees._client.puts.count(team_key), before)

    def test_the_same_policy_can_be_attached_in_two_orgs(self) -> None:
        policy_id = self.staff()
        grant_extension(self.controller, "org-1")
        grant_extension(self.controller, "org-2")
        self.controller.attach_policy(PORTFOLIO, "t1", policy_id, "org-1", user_id=OWNER)
        self.controller.attach_policy(PORTFOLIO, "t1", policy_id, "org-2", user_id=OWNER)
        self.assertEqual(self.tree("team", "t1")["policies"][policy_id]["orgs"], ["org-1", "org-2"])

    def test_an_authored_policy_needs_any_extension_in_the_org(self) -> None:
        made = self.controller.create_policy(
            PORTFOLIO,
            "Mine",
            [{"effect": "allow", "subject": "collection:data/notes", "actions": ["collection:get"]}],
            user_id=OWNER,
        )
        policy_id = made["document"]["policy_id"]
        self.assertEqual(
            self.controller.attach_policy(PORTFOLIO, "t1", policy_id, "org-1", user_id=OWNER)["status"], 409
        )
        grant_extension(self.controller, "org-1")
        self.assertTrue(
            self.controller.attach_policy(PORTFOLIO, "t1", policy_id, "org-1", user_id=OWNER)["success"]
        )

    def test_the_portfolio_scope_org_attaches_where_the_grant_is_all(self) -> None:
        policy_id = self.staff()
        grant_extension(self.controller, "_all")
        attached = self.controller.attach_policy(PORTFOLIO, "t1", policy_id, "_all", user_id=OWNER)
        self.assertTrue(attached["success"], attached)
        self.assertEqual(self.tree("team", "t1")["policies"][policy_id]["orgs"], ["_all"])

    def test_all_means_every_org_where_the_team_holds_the_extension(self) -> None:
        policy_id = self.staff()
        refused = self.controller.attach_policy(PORTFOLIO, "t1", policy_id, "_all", user_id=OWNER)
        self.assertEqual(refused["status"], 409)
        grant_extension(self.controller, "org-1")
        attached = self.controller.attach_policy(PORTFOLIO, "t1", policy_id, "_all", user_id=OWNER)
        self.assertTrue(attached["success"], attached)
        self.controller.set_policy_mode(PORTFOLIO, "enforce", user_id=OWNER)
        ask = lambda org: self.controller.authorize(
            PORTFOLIO, org, resource="extension", tool_id="schd", user_id=MEMBER,
            action="handler:run", subject="handler:schd/x",
        )
        self.assertTrue(ask("org-1")["success"])
        self.assertFalse(ask("org-2")["success"])

    def test_unknown_team_policy_and_org(self) -> None:
        policy_id = self.staff()
        grant_extension(self.controller, "org-1")
        self.assertEqual(self.controller.attach_policy(PORTFOLIO, "zzz", policy_id, "org-1", user_id=OWNER)["status"], 404)
        self.assertEqual(self.controller.attach_policy(PORTFOLIO, "t1", "zzz", "org-1", user_id=OWNER)["status"], 404)
        self.assertEqual(self.controller.attach_policy(PORTFOLIO, "t1", policy_id, "org-9", user_id=OWNER)["status"], 404)

    def test_detaching_the_last_org_drops_the_team_link(self) -> None:
        policy_id = self.staff()
        grant_extension(self.controller, "org-1")
        grant_extension(self.controller, "org-2")
        for org in ("org-1", "org-2"):
            self.controller.attach_policy(PORTFOLIO, "t1", policy_id, org, user_id=OWNER)
        self.controller.detach_policy(PORTFOLIO, "t1", policy_id, "org-1", user_id=OWNER)
        self.assertEqual(self.tree("team", "t1")["policies"][policy_id]["orgs"], ["org-2"])
        self.controller.detach_policy(PORTFOLIO, "t1", policy_id, "org-2", user_id=OWNER)
        self.assertEqual(self.tree("team", "t1")["policies"], {})
        again = self.controller.detach_policy(PORTFOLIO, "t1", policy_id, "org-2", user_id=OWNER)
        self.assertEqual(again["status"], 404)

    def test_a_policy_that_is_attached_cannot_be_deleted(self) -> None:
        policy_id = self.staff()
        grant_extension(self.controller, "org-1")
        self.controller.attach_policy(PORTFOLIO, "t1", policy_id, "org-1", user_id=OWNER)
        refused = self.controller.delete_policy(PORTFOLIO, policy_id, user_id=OWNER)
        self.assertEqual(refused["status"], 409)
        self.assertEqual(refused["teams"], ["t1"])
        self.controller.detach_policy(PORTFOLIO, "t1", policy_id, "org-1", user_id=OWNER)
        deleted = self.controller.delete_policy(PORTFOLIO, policy_id, user_id=OWNER)
        self.assertTrue(deleted["success"], deleted)
        self.assertNotIn(policy_id, self.tree("portfolio", PORTFOLIO)["policies"])

    def test_removing_a_team_removes_its_attachments(self) -> None:
        policy_id = self.staff()
        grant_extension(self.controller, "org-1")
        self.controller.attach_policy(PORTFOLIO, "t1", policy_id, "org-1", user_id=OWNER)
        transaction = []
        self.assertIsNone(self.controller._remove_team_links("t1", transaction))
        self.assertEqual(self.controller._rel_values("team:policy", team_id="t1"), [])
        self.assertEqual(
            self.controller._rel_values("team/policy:org", team_id="t1", policy_id=policy_id), []
        )

    def test_attachments_are_listed(self) -> None:
        policy_id = self.staff()
        grant_extension(self.controller, "org-1")
        self.controller.attach_policy(PORTFOLIO, "t1", policy_id, "org-1", user_id=OWNER)
        listed = self.controller.list_policy_attachments(PORTFOLIO, user_id=OWNER)
        self.assertEqual(
            listed["document"], [{"team_id": "t1", "policy_id": policy_id, "org_id": "org-1"}]
        )
        self.assertEqual(
            self.controller.list_policy_attachments(PORTFOLIO, policy_id="other", user_id=OWNER)["document"], []
        )


class ModeTests(Case):
    def test_only_the_owner_sets_the_mode(self) -> None:
        self.store.rels[f"irn:rel:user:maintainer:{MEMBER}:*"] = [{"rel": PORTFOLIO}]
        self.assertEqual(self.controller.set_policy_mode(PORTFOLIO, "shadow", user_id=MEMBER)["status"], 403)
        self.assertTrue(self.controller.set_policy_mode(PORTFOLIO, "shadow", user_id=OWNER)["success"])
        self.assertEqual(self.tree("portfolio", PORTFOLIO)["policy_mode"], "shadow")

    def test_an_unknown_mode_is_refused(self) -> None:
        self.assertEqual(self.controller.set_policy_mode(PORTFOLIO, "loud", user_id=OWNER)["status"], 400)

    def test_the_mode_can_be_read_by_a_maintainer_and_not_by_a_member(self) -> None:
        self.assertEqual(self.controller.get_policy_mode(PORTFOLIO, user_id=OWNER)["document"], {"mode": "off"})
        self.controller.set_policy_mode(PORTFOLIO, "shadow", user_id=OWNER)
        self.assertEqual(self.controller.get_policy_mode(PORTFOLIO, user_id=OWNER)["document"], {"mode": "shadow"})
        self.assertEqual(self.controller.get_policy_mode(PORTFOLIO, user_id=MEMBER)["status"], 403)

    def test_default_is_off_and_config_can_change_it(self) -> None:
        self.assertEqual(self.controller.policy_mode_of({}), "off")
        self.assertEqual(self.controller.policy_mode_of(None), "off")
        self.controller.config["AUTH_POLICY_MODE"] = "shadow"
        self.assertEqual(self.controller.policy_mode_of({}), "shadow")
        self.assertEqual(self.controller.policy_mode_of({"policy_mode": "enforce"}), "enforce")
        self.controller.config["AUTH_POLICY_MODE"] = "nonsense"
        self.assertEqual(self.controller.policy_mode_of({}), "off")


class AuthorizeGateTests(Case):
    def setUp(self) -> None:
        super().setUp()
        grant_extension(self.controller, "org-1")
        self.policy_id = self.staff()
        self.controller.attach_policy(PORTFOLIO, "t1", self.policy_id, "org-1", user_id=OWNER)

    def ask(self, subject="handler:schd/run_job", action="handler:run", org="org-1", **extra):
        return self.controller.authorize(
            PORTFOLIO, org, resource="extension", tool_id="schd", user_id=MEMBER,
            action=action, subject=subject, **extra,
        )

    def mode(self, mode):
        self.assertTrue(self.controller.set_policy_mode(PORTFOLIO, mode, user_id=OWNER)["success"])

    def test_with_no_subject_nothing_changes_in_any_mode(self) -> None:
        for mode in ("off", "shadow", "enforce"):
            self.mode(mode)
            result = self.controller.authorize(
                PORTFOLIO, "org-1", resource="extension", tool_id="schd", user_id=MEMBER
            )
            self.assertTrue(result["success"], mode)

    def test_off_runs_nothing(self) -> None:
        with patch("renglo.auth.policy_service.decide") as engine:
            self.assertTrue(self.ask(action="handler:schedule")["success"])
        engine.assert_not_called()

    def test_enforce_allows_what_a_statement_allows(self) -> None:
        self.mode("enforce")
        self.assertTrue(self.ask()["success"])

    def test_enforce_denies_what_nothing_allows(self) -> None:
        self.mode("enforce")
        denied = self.ask(action="handler:schedule")
        self.assertFalse(denied["success"])
        self.assertEqual(denied["status"], 403)
        self.assertEqual(denied["policy"]["reason"], "no_matching_statement")
        self.assertEqual(denied["roles"], [])

    def test_enforce_denies_another_extensions_handler_through_an_extension_policy(self) -> None:
        self.mode("enforce")
        self.assertFalse(self.ask(subject="handler:data/batch")["success"])

    def test_enforce_extension_id_is_the_same_as_tool_id(self) -> None:
        self.mode("enforce")
        result = self.controller.authorize(
            PORTFOLIO, "org-1", resource="extension", extension_id="schd", user_id=MEMBER,
            action="handler:run", subject="handler:schd/x",
        )
        self.assertTrue(result["success"])

    def test_enforce_a_list_of_subjects_needs_every_one(self) -> None:
        self.mode("enforce")
        both = self.ask(subject=["handler:schd/a", "handler:schd/b"])
        self.assertTrue(both["success"])
        mixed = self.ask(subject=["handler:schd/a", "handler:data/b"])
        self.assertFalse(mixed["success"])

    def test_enforce_checks_pairs(self) -> None:
        self.mode("enforce")
        result = self.controller.authorize(
            PORTFOLIO, "org-1", resource="extension", tool_id="schd", user_id=MEMBER,
            checks=[("handler:run", "handler:schd/a"), ("handler:result", "handler:schd/a")],
        )
        self.assertTrue(result["success"])
        result = self.controller.authorize(
            PORTFOLIO, "org-1", resource="extension", tool_id="schd", user_id=MEMBER,
            checks=[("handler:run", "handler:schd/a"), ("handler:schedule", "handler:schd/a")],
        )
        self.assertFalse(result["success"])

    def test_enforce_a_deny_statement_overrides(self) -> None:
        overlay = self.controller.create_policy(
            PORTFOLIO,
            "No payroll",
            [{"effect": "deny", "subject": "handler:schd/payroll", "actions": ["handler:run"]}],
            user_id=OWNER,
        )["document"]["policy_id"]
        self.controller.attach_policy(PORTFOLIO, "t1", overlay, "org-1", user_id=OWNER)
        self.mode("enforce")
        self.assertTrue(self.ask(subject="handler:schd/ok")["success"])
        self.assertFalse(self.ask(subject="handler:schd/payroll")["success"])

    def test_enforce_a_bad_subject_is_a_deny(self) -> None:
        self.mode("enforce")
        for bad in ("", "nonsense", "handler:"):
            self.assertFalse(self.ask(subject=bad)["success"], bad)

    def test_enforce_a_legacy_action_with_a_subject_is_a_deny(self) -> None:
        self.mode("enforce")
        self.assertFalse(self.ask(action="access")["success"])

    def test_enforce_detaching_the_policy_takes_the_access_away(self) -> None:
        self.mode("enforce")
        self.assertTrue(self.ask()["success"])
        self.controller.detach_policy(PORTFOLIO, "t1", self.policy_id, "org-1", user_id=OWNER)
        self.assertFalse(self.ask()["success"])

    def test_enforce_removing_the_extension_grant_turns_the_policy_off(self) -> None:
        self.mode("enforce")
        self.controller.delete_rel("team/extension:org", team_id="t1", extension_id="ext-1", org_id="org-1")
        # The legacy check already refuses. The policy would too.
        self.assertFalse(self.ask()["success"])

    def test_enforce_an_attachment_in_another_org_does_nothing(self) -> None:
        grant_extension(self.controller, "org-2")
        self.mode("enforce")
        self.assertFalse(self.ask(org="org-2")["success"])

    def test_the_legacy_checks_still_run_first(self) -> None:
        self.mode("enforce")
        denied = self.controller.authorize(
            PORTFOLIO, "org-1", resource="extension", tool_id="nonesuch", user_id=MEMBER,
            action="handler:run", subject="handler:schd/x",
        )
        self.assertFalse(denied["success"])
        self.assertNotIn("policy", denied)

    def test_the_portfolio_scope_org(self) -> None:
        grant_extension(self.controller, "_all")
        policy_id = self.staff()
        self.controller.attach_policy(PORTFOLIO, "t1", policy_id, "_all", user_id=OWNER)
        self.mode("enforce")
        result = self.controller.authorize(
            PORTFOLIO, "_all", resource="extension", tool_id="schd", user_id=MEMBER,
            action="handler:run", subject="handler:schd/x",
        )
        self.assertTrue(result["success"], result)
        org_only = self.controller.authorize(
            PORTFOLIO, "_all", resource="org", user_id=MEMBER,
            action="handler:run", subject="handler:schd/x",
        )
        self.assertTrue(org_only["success"], org_only)

    def test_shadow_enforces_nothing_and_logs_the_disagreement(self) -> None:
        self.mode("shadow")
        with self.assertLogs(self.controller.logger, level=logging.WARNING) as captured:
            result = self.ask(action="handler:schedule")
        self.assertTrue(result["success"])
        lines = [line for line in captured.output if "AUTH_POLICY_SHADOW" in line]
        self.assertEqual(len(lines), 1)
        payload = json.loads(lines[0].split("AUTH_POLICY_SHADOW ", 1)[1])
        self.assertEqual(payload["user"], MEMBER)
        self.assertEqual(payload["org"], "org-1")
        self.assertEqual(payload["action"], "handler:schedule")
        self.assertEqual(payload["subject"], "irn:res:handler:p1:org-1:schd/run_job")
        self.assertEqual((payload["legacy"], payload["engine"]), ("allow", "deny"))

    def test_shadow_is_quiet_when_the_engine_agrees(self) -> None:
        self.mode("shadow")
        with self.assertNoLogs(self.controller.logger, level=logging.WARNING):
            self.assertTrue(self.ask()["success"])

    def test_an_engine_failure_fails_closed_only_when_enforcing(self) -> None:
        with patch("renglo.auth.policy_service.decide", side_effect=RuntimeError("boom")):
            self.mode("shadow")
            self.assertTrue(self.ask()["success"])
            self.mode("enforce")
            self.assertEqual(self.ask()["status"], 403)

    def test_explain_names_the_policy_and_the_team(self) -> None:
        explained = self.controller.explain_access(
            PORTFOLIO, "org-1", "handler:schd/run_job", "handler:run",
            target_user_id=MEMBER, user_id=OWNER,
        )["document"]
        self.assertTrue(explained["allowed"])
        self.assertEqual(explained["mode"], "off")
        match = explained["matched"][0]
        self.assertEqual((match["policy_id"], match["team_id"], match["sid"]), (self.policy_id, "t1", "run"))
        denied = self.controller.explain_access(
            PORTFOLIO, "org-1", "handler:schd/run_job", "handler:schedule",
            target_user_id=MEMBER, user_id=OWNER,
        )["document"]
        self.assertFalse(denied["allowed"])

    def test_explain_needs_a_user_on_the_portfolio(self) -> None:
        stranger = self.controller.explain_access(
            PORTFOLIO, "org-1", "handler:schd/x", "handler:run", target_user_id="nobody", user_id=OWNER
        )
        self.assertEqual(stranger["status"], 404)


class RecordingAuth:
    def __init__(self):
        self.calls = []

    def authorize(self, portfolio, org, **kwargs):
        self.calls.append((portfolio, org, kwargs))
        return {"success": True, "roles": []}


class Host:
    def __init__(self):
        self.AUC = RecordingAuth()

    @authorize(action="handler:run", subject="handler:{extension}/{handler}")
    def run(self, portfolio, org, extension, handler):
        return "ran"

    @authorize(action="file:get", subject="file:{extension}/{blueprint}/{path:path}")
    def read(self, portfolio, org, extension, blueprint, path):
        return "read"

    @authorize(action="handler:run", subject=lambda self, arguments: ["handler:schd/a", "handler:schd/b"])
    def many(self, portfolio, org):
        return "many"

    @authorize(resource="extension", extension_id_param="extension")
    def by_new_name(self, portfolio, org, extension):
        return "ok"

    @authorize(resource="tool", tool_id_param="extension")
    def by_old_name(self, portfolio, org, extension):
        return "ok"

    @authorize()
    def plain(self, portfolio, org):
        return "ok"


class DecoratorTests(unittest.TestCase):
    def setUp(self) -> None:
        self.host = Host()

    def last(self):
        return self.host.AUC.calls[-1][2]

    def test_the_subject_is_formatted_from_the_arguments(self) -> None:
        self.assertEqual(self.host.run("p", "o", "schd", "run_job"), "ran")
        self.assertEqual(self.last()["subject"], "handler:schd/run_job")
        self.assertEqual(self.last()["action"], "handler:run")

    def test_a_call_without_a_subject_passes_none_of_it(self) -> None:
        self.host.plain("p", "o")
        self.assertNotIn("subject", self.last())

    def test_a_value_cannot_add_segments_or_wildcards(self) -> None:
        for bad in ("a/b", "a:b", "*", "a b", "", ".."):
            self.host.run("p", "o", "schd", bad)
            self.assertEqual(self.last()["subject"], "", bad)

    def test_a_missing_value_is_invalid(self) -> None:
        self.host.run("p", "o", "schd", None)
        self.assertEqual(self.last()["subject"], "")

    def test_the_path_spec_allows_slashes_between_real_segments(self) -> None:
        self.host.read("p", "o", "data", "notes", "a/b/c.txt")
        self.assertEqual(self.last()["subject"], "file:data/notes/a/b/c.txt")
        for bad in ("a//b", "../x", "a/../b", "/a", "a/*", "a:b"):
            self.host.read("p", "o", "data", "notes", bad)
            self.assertEqual(self.last()["subject"], "", bad)

    def test_a_callable_can_build_subjects(self) -> None:
        self.host.many("p", "o")
        self.assertEqual(self.last()["subject"], ["handler:schd/a", "handler:schd/b"])

    def test_extension_id_param_is_the_new_name_and_tool_id_param_still_works(self) -> None:
        self.host.by_new_name("p", "o", "schd")
        self.assertEqual(self.last()["tool_id"], "schd")
        self.assertEqual(self.last()["resource"], "extension")
        self.host.by_old_name("p", "o", "schd")
        self.assertEqual(self.last()["tool_id"], "schd")


class ResolverTests(unittest.TestCase):
    def resolver(self):
        return SubjectResolver(
            ring_blueprint={"my_notes": "notes"}.get,
            blueprint_extension={"notes": "data", "tickets": "schd"}.get,
        )

    def test_a_ring_resolves_to_its_blueprints_two_coordinates(self) -> None:
        self.assertEqual(self.resolver().coordinates("my_notes"), ("data", "notes"))
        subject = self.resolver().collection("my_notes", "p1", "o1")
        self.assertEqual(str(subject), "irn:res:collection:p1:o1:data/notes")

    def test_an_unknown_ring_is_its_own_blueprint(self) -> None:
        self.assertEqual(self.resolver().blueprint_of("tickets"), "tickets")
        self.assertEqual(self.resolver().coordinates("tickets"), ("schd", "tickets"))

    def test_a_blueprint_no_extension_ships_is_platform_owned(self) -> None:
        self.assertEqual(self.resolver().coordinates("sys_threads"), ("_platform", "sys_threads"))

    def test_each_subject_type(self) -> None:
        resolver = self.resolver()
        self.assertEqual(str(resolver.document("my_notes", "d1", "p1", "o1")), "irn:res:document:p1:o1:data/notes/d1")
        self.assertEqual(str(resolver.search("my_notes", "p1", "o1")), "irn:res:search:p1:o1:data/notes")
        self.assertEqual(str(resolver.file("my_notes", "a/b.txt", "p1", "o1")), "irn:res:file:p1:o1:data/notes/a/b.txt")
        self.assertEqual(str(resolver.handler("schd", "run_job", "p1", "o1")), "irn:res:handler:p1:o1:schd/run_job")

    def test_the_default_lookup_reads_installed_blueprints_and_drops_the_ambiguous(self) -> None:
        owners = {"notes": {"data"}, "twice": {"data", "schd"}}
        with patch("renglo.blueprint.extension_blueprints.installed_blueprint_owners", return_value=owners):
            resolver = SubjectResolver()
            self.assertEqual(resolver.extension_of("notes"), "data")
            self.assertEqual(resolver.extension_of("twice"), "_platform")
            self.assertEqual(resolver.extension_of("missing"), "_platform")


class PolicyHelperTests(unittest.TestCase):
    def test_modes(self) -> None:
        self.assertEqual(policy_lib.normalize_mode(" Shadow "), "shadow")
        self.assertEqual(policy_lib.normalize_mode("x"), "off")
        self.assertEqual(policy_lib.normalize_mode(None, "enforce"), "enforce")

    def test_a_statement_copy_keeps_only_the_known_keys(self) -> None:
        cleaned = policy_lib.clean_statements(
            [{"effect": "allow", "subject": " handler:schd/* ", "actions": [" handler:run "], "sid": " "}]
        )
        self.assertEqual(cleaned, [{"effect": "allow", "subject": "handler:schd/*", "actions": ["handler:run"]}])

    def test_the_document_is_shaped_for_the_entity_table(self) -> None:
        document = policy_lib.new_policy_document("p1", "abc", " Staff ", "d", STAFF_STATEMENTS, {"author": "u"})
        self.assertEqual(document["index"], "irn:entity:portfolio/policy:p1/*")
        self.assertEqual(document["irn"], "irn:entity:portfolio/policy:p1/abc")
        self.assertEqual(document["name"], "Staff")
        self.assertEqual(document["type"], "policy")
        self.assertEqual(policy_lib.public_view(document)["policy_id"], "abc")

    def test_too_many_statements_and_long_names_are_refused(self) -> None:
        statement = {"effect": "allow", "subject": "handler:schd/*", "actions": ["handler:run"]}
        problems = policy_lib.check_authored("x" * 500, None, [statement] * 300)
        self.assertEqual(sorted(p.path for p in problems), ["name", "statements"])


class BuildSubjectSmokeTests(unittest.TestCase):
    def test_subjects_round_trip_through_the_service_helper(self) -> None:
        from renglo.auth.policy_service import PolicyServiceMixin

        subject = PolicyServiceMixin._concrete_subject("handler:schd/x", "p1", "o1")
        self.assertEqual(subject, build_subject("handler", "schd", "x", portfolio="p1", org="o1"))


if __name__ == "__main__":
    unittest.main()
