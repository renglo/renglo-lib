"""The policy access model: _app grants, defaults, and document CRUD without extensions."""

from __future__ import annotations

import copy
import logging
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from renglo.auth.auth_trees import MemoryTreeS3  # noqa: E402
from renglo.blueprint.app_schemas import effective_version  # noqa: E402
from renglo.data.data_controller import DataController  # noqa: E402
from tests.test_auth_tree_membership import _controller  # noqa: E402
from tests.test_policy_service import MEMBER, OWNER, PORTFOLIO, PolicyFake, build, grant_extension  # noqa: E402

OTHER = "other"
READ = [{"effect": "allow", "subject": "collection:_app/*", "actions": ["collection:get", "collection:query"]}]
SCHEMA = {
    "name": "notes",
    "label": "Notes",
    "version": "1.0.0",
    "status": "final",
    "uri": "",
    "fields": [{"name": "title", "type": "string"}, {"name": "count", "type": "number"}],
    "indexes": {"path": ["title"]},
}


class Store(PolicyFake):
    def create_rel_exclusive(self, index=None, rel=None, **_kwargs):
        return self.create_rel(index=index, rel=rel)

    def update_entity(self, data):
        return {**super().update_entity(data), "message": "Entity updated"}


class Schemas:
    def __init__(self):
        self.rows = {}
        self.legacy = []

    def add(self, handle, schema):
        row = copy.deepcopy(schema)
        row["irn"] = f"irn:blueprint:{handle}:{row['name']}"
        self.rows.setdefault((handle, row["name"]), []).append(row)

    def list_blueprint_versions(self, handle, name):
        return {"success": True, "items": list(self.rows.get((handle, name), []))}

    def get_blueprint(self, handle, name, version):
        self.legacy.append(handle)
        rows = self.rows.get((handle, name))
        return rows[-1] if rows else {"success": False, "message": "Document not found"}


class Documents:
    def __init__(self):
        self.rows = {}

    def post_a_b(self, portfolio, org, ring, item):
        row = copy.deepcopy(item)
        row["doc_index"] = row["_id"]
        row["portfolio_index"] = f"irn:data:{portfolio}:{org}:{ring}"
        self.rows[(portfolio, org, ring, row["_id"])] = row
        return {"success": True}

    def put_a_b_c(self, portfolio, org, ring, idx, item):
        self.rows[(portfolio, org, ring, idx)] = copy.deepcopy(item)
        return {"success": True}

    def get_a_b_c(self, portfolio, org, ring, idx):
        row = self.rows.get((portfolio, org, ring, idx))
        return copy.deepcopy(row) if row else {"error": "Document not found"}

    def delete_a_b_c(self, portfolio, org, ring, idx):
        self.rows.pop((portfolio, org, ring, idx), None)
        return {"success": True}

    def get_a_b(self, portfolio, org, ring, limit=1000, lastkey=None):
        rows = [copy.deepcopy(v) for k, v in self.rows.items() if k[:3] == (portfolio, org, ring)]
        return {"items": rows, "last_id": None}

    def get_a_b_beginswith(self, query):
        return {"items": [copy.deepcopy(v) for v in self.rows.values()], "lastkey": None}


def data_controller(auth):
    data = DataController.__new__(DataController)
    data.config = {}
    data.logger = logging.getLogger("test")
    data.AUC = auth
    data.BPC = Schemas()
    data.DAM = Documents()
    data.search_controller = data.vector_controller = data.vector_index_service = data.GRC = None
    data.graph_db_enabled = False
    return data


def query(portfolio, org, ring="notes"):
    return {"portfolio": portfolio, "org": org, "ring": ring, "operator": "begins_with",
            "value": "", "limit": 10, "lastkey": None, "sort": "asc"}


class Case(unittest.TestCase):
    def setUp(self):
        self.store = Store()
        self.auth = _controller(self.store, MemoryTreeS3())
        made = self.auth.create_governed_portfolio("Movies", OWNER)
        self.assertTrue(made["success"], made)
        self.app = made["document"]["_id"]
        self.team = made["defaults"]["team_id"]
        self.policy = made["defaults"]["policy_id"]
        self.org = self.new_org("One")
        self.data = data_controller(self.auth)
        self.data.BPC.add(self.app, SCHEMA)
        self.auth.set_invocation_user(OWNER)

    def new_org(self, name):
        made = self.auth.create_org_funnel(name=name, portfolio_id=self.app, user_id=OWNER)
        return made["document"][0]["document"]["_id"]

    def new_team(self, member=OTHER):
        team = self.auth.create_team(self.app, "Readers", user_id=OWNER)["document"]["team_id"]
        self.auth.add_user_to_team_funnel(user_id=member, team_id=team)
        return team

    def new_policy(self, statements=READ):
        made = self.auth.create_policy(self.app, "P", statements, user_id=OWNER)
        self.assertTrue(made["success"], made)
        return made["document"]["policy_id"]

    def can(self, user, org=None, verb="get", subject="collection:_app/notes"):
        return self.auth.authorize(
            self.app, org or self.org, user_id=user, governed=("collection:" + verb, subject)
        )["success"]


class DefaultsTests(Case):
    def test_a_new_app_comes_with_a_team_a_grant_and_a_policy(self):
        self.assertEqual(self.auth.access_model(self.app), "policy")
        self.assertEqual(self.auth._team_member_ids(self.team), [OWNER])
        grants = self.auth.list_grants(self.app, self.team, user_id=OWNER)["document"]
        self.assertEqual(grants, [{"team_id": self.team, "namespace": "_app", "org_id": "_all"}])
        attached = self.auth.list_policy_attachments(self.app, user_id=OWNER)["document"]
        self.assertEqual(attached, [{"team_id": self.team, "policy_id": self.policy, "org_id": "_all"}])
        self.assertTrue(self.can(OWNER))
        self.assertTrue(self.can(OWNER, self.new_org("Later")))

    def test_a_failed_setup_leaves_no_app(self):
        with patch.object(self.auth, "create_policy", return_value={"success": False, "status": 500}):
            made = self.auth.create_governed_portfolio("Broken", "someone")
        self.assertFalse(made["success"])
        app = self.store.rels["irn:rel:user:portfolio:someone:*"][0]["rel"]
        self.assertFalse(self.auth.get_entity("portfolio", portfolio_id=app)["success"])

    def test_enforcement_cannot_be_turned_off(self):
        for mode in ("off", "shadow"):
            self.assertEqual(self.auth.set_policy_mode(self.app, mode, user_id=OWNER)["status"], 409)
        self.auth.update_entity("portfolio", portfolio_id=self.app, user_id=OWNER,
                                payload={"access_model": "legacy", "policy_mode": "off", "_id": "x"})
        self.assertEqual(self.auth.access_model(self.app), "policy")
        self.store.entities[("irn:entity:portfolio:*", self.app)]["policy_mode"] = "off"
        self.auth.trees.note("portfolio", self.app)
        self.assertEqual(self.auth.get_policy_mode(self.app, user_id=OWNER)["document"]["mode"], "enforce")
        self.new_team()
        self.assertFalse(self.can(OTHER))

    def test_what_cannot_be_decided_is_denied(self):
        self.assertFalse(self.auth.authorize(self.app, self.org, user_id=OWNER)["success"])
        self.assertFalse(self.can(OWNER, "_all"))
        self.assertFalse(self.can(OWNER, "missing"))
        self.assertFalse(self.can(OWNER, " " + self.org))
        self.assertFalse(self.can(OWNER, subject="collection:_app/*"))
        self.assertFalse(self.can("stranger"))
        self.assertFalse(self.auth.authorize(
            self.app, self.org, user_id=OWNER, action="document:get", subject="document:_app/notes/1")["success"])
        self.assertFalse(self.auth.authorize(
            self.app, self.org, user_id=OWNER, governed=("collection:get", lambda: None))["success"])


class GrantTests(Case):
    def test_a_policy_needs_the_grant(self):
        team, policy = self.new_team(), self.new_policy()
        self.assertEqual(self.auth.attach_policy(self.app, team, policy, self.org, user_id=OWNER)["status"], 409)
        self.assertTrue(self.auth.grant_namespace(self.app, team, "_app", self.org, user_id=OWNER)["success"])
        self.assertFalse(self.can(OTHER))
        self.assertTrue(self.auth.attach_policy(self.app, team, policy, "_all", user_id=OWNER)["success"])
        self.assertTrue(self.can(OTHER))
        self.assertFalse(self.can(OTHER, verb="post"))
        self.assertFalse(self.can(OTHER, self.new_org("Two")))
        self.assertTrue(self.auth.revoke_namespace(self.app, team, "_app", self.org, user_id=OWNER)["success"])
        self.assertFalse(self.can(OTHER))
        self.assertEqual(self.auth.revoke_namespace(self.app, team, "_app", self.org, user_id=OWNER)["status"], 404)

    def test_all_instances_does_not_reach_other_namespaces(self):
        team = self.new_team()
        policy = self.new_policy([{"effect": "allow", "subject": "collection:*", "actions": ["collection:*"]}])
        self.auth.grant_namespace(self.app, team, "_app", "_all", user_id=OWNER)
        self.auth.attach_policy(self.app, team, policy, "_all", user_id=OWNER)
        self.assertTrue(self.can(OTHER))
        self.assertFalse(self.can(OTHER, subject="collection:schd/notes"))

    def test_revoking_a_grant_keeps_a_deny(self):
        team = self.new_team(OWNER)
        deny = self.new_policy([{"effect": "deny", "subject": "collection:_app/notes", "actions": ["collection:get"]}])
        self.auth.grant_namespace(self.app, team, "_app", self.org, user_id=OWNER)
        self.auth.attach_policy(self.app, team, deny, self.org, user_id=OWNER)
        self.assertFalse(self.can(OWNER))
        self.auth.revoke_namespace(self.app, team, "_app", self.org, user_id=OWNER)
        self.assertFalse(self.can(OWNER))

    def test_refusals_and_cleanup(self):
        team = self.new_team()
        self.assertEqual(self.auth.grant_namespace(self.app, team, "_app", self.org, user_id=OTHER)["status"], 403)
        self.assertEqual(self.auth.grant_namespace(self.app, team, "schd", self.org, user_id=OWNER)["status"], 404)
        self.assertEqual(self.auth.grant_namespace(self.app, team, "_app", "nope", user_id=OWNER)["status"], 404)
        self.auth.grant_namespace(self.app, team, "_app", self.org, user_id=OWNER)
        self.assertTrue(self.auth.delete_team(self.app, team, user_id=OWNER)["success"])
        self.assertEqual(self.store.rels[f"irn:rel:team/grant:org:{team}/_app:*"], [])


class DocumentTests(Case):
    def test_the_whole_crud_flow(self):
        where = (self.app, self.org, "notes")
        made, status = self.data.post_a_b(*where, {"title": "Hello"})
        self.assertEqual(status, 200, made)
        self.assertTrue(made["search"]["skipped"])
        doc = made["item"]["_id"]
        self.assertEqual(made["item"]["index_a"], "Hello")
        self.assertEqual(self.data.get_a_b_c(*where, doc)["title"], "Hello")
        self.assertEqual(len(self.data.get_a_b(*where)["items"]), 1)
        self.assertEqual(len(self.data.get_a_b_query(query(*where))["items"]), 1)
        self.assertEqual(self.data.put_a_b_c(*where, doc, {"title": "Bye"})[1], 200)
        self.assertEqual(self.data.put_a_b_c(*where, "missing", {"title": "x"})[1], 404)
        self.assertEqual(self.data.delete_a_b_c(*where, doc)[1], 200)
        self.assertEqual(self.data.BPC.legacy, [])

    def test_each_verb_stands_alone(self):
        where = (self.app, self.org, "notes")
        doc = self.data.post_a_b(*where, {"title": "Hello"})[0]["item"]["_id"]
        team = self.new_team()
        policy = self.new_policy([{"effect": "allow", "subject": "collection:_app/notes", "actions": ["collection:delete"]}])
        self.auth.grant_namespace(self.app, team, "_app", self.org, user_id=OWNER)
        self.auth.attach_policy(self.app, team, policy, self.org, user_id=OWNER)
        self.auth.set_invocation_user(OTHER)
        self.assertEqual(self.data.get_a_b_query(query(*where))["status"], 403)
        self.assertEqual(self.data.get_a_b(*where)["status"], 403)
        self.assertEqual(self.data.post_a_b(*where, {})[1], 403)
        self.assertEqual(self.data.delete_a_b_c(*where, doc)[1], 200)

    def test_a_query_returns_only_its_own_collection(self):
        self.data.BPC.add(self.app, {**SCHEMA, "name": "notes_private"})
        self.data.post_a_b(self.app, self.org, "notes_private", {"title": "secret"})
        self.assertEqual(self.data.get_a_b_query(query(self.app, self.org))["items"], [])

    def test_extension_data_is_not_app_data(self):
        with patch("renglo.blueprint.extension_blueprints.blueprint_extensions", return_value={"schd"}):
            self.assertEqual(self.data.get_a_b(self.app, self.org, "schd_jobs")["status"], 403)
            self.assertTrue(self.data.get_a_b(self.app, self.org, "notes")["success"])

    def test_documents_follow_the_published_version(self):
        draft = {"version": "0.0.0+draft.10", "status": "draft"}
        older = {"version": "0.0.0+draft.9", "status": "draft"}
        self.assertEqual(effective_version([draft, older]), draft)
        final = {"version": "1.10.0", "status": "final"}
        self.assertEqual(effective_version([final, {"version": "1.9.0"}, {"version": "1.10.0+draft.1"}]), final)


class LegacyTests(unittest.TestCase):
    def setUp(self):
        self.store, self.auth = build()
        self.data = data_controller(self.auth)
        self.auth.set_invocation_user(MEMBER)

    def test_a_query_is_authorized(self):
        self.assertEqual(self.data.get_a_b_query(query(PORTFOLIO, "org-1"))["status"], 403)
        grant_extension(self.auth)
        self.data.BPC.add("irma", SCHEMA)
        self.assertTrue(self.data.get_a_b_query(query(PORTFOLIO, "org-1"))["success"])
        self.auth.set_invocation_user(None)
        self.assertEqual(self.data.get_a_b_query(query(PORTFOLIO, "org-1"))["status"], 401)

    def test_grants_never_open_the_legacy_check(self):
        self.assertEqual(self.auth.grant_namespace(PORTFOLIO, "t1", "_app", "org-1", user_id=OWNER)["status"], 409)
        self.auth.create_rel("team:grant", team_id="t1", namespace="_app")
        self.auth.create_rel("team/grant:org", team_id="t1", namespace="_app", org_id="org-1")
        self.assertFalse(self.auth.authorize(PORTFOLIO, "org-1", user_id=MEMBER)["success"])

    def test_legacy_writes_keep_irma(self):
        grant_extension(self.auth)
        self.data.BPC.add("irma", SCHEMA)
        self.assertEqual(self.data.post_a_b(PORTFOLIO, "org-1", "notes", {"title": "a"})[1], 200)
        self.assertEqual(self.data.BPC.legacy, ["irma"])

    def test_migration_is_owner_only_and_one_way(self):
        grant_extension(self.auth)
        self.assertEqual(self.auth.migrate_to_policy_access(PORTFOLIO, user_id=MEMBER)["status"], 403)
        moved = self.auth.migrate_to_policy_access(PORTFOLIO, user_id=OWNER)
        self.assertTrue(moved["success"], moved)
        self.assertEqual(self.auth.migrate_to_policy_access(PORTFOLIO, user_id=OWNER)["status"], 409)
        self.assertEqual(self.data.get_a_b(PORTFOLIO, "org-1", "notes")["status"], 403)
        self.auth.set_invocation_user(OWNER)
        self.assertTrue(self.data.get_a_b(PORTFOLIO, "org-1", "notes")["success"])


if __name__ == "__main__":
    unittest.main()
