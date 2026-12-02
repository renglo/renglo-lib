"""Portfolio ownership is a user:portfolio rel, not an entity."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from renglo.auth.auth_controller import AuthController  # noqa: E402
from renglo.auth.auth_trees import MemoryTreeS3  # noqa: E402


class MemoryAuth:
    def __init__(self):
        self.entities = {}
        self.rels = []
        self.fail_exclusive_after = None
        self.exclusive_calls = 0

    def get_entity(self, index, entity_id):
        document = self.entities.get((index, entity_id))
        if not document:
            return {"success": False, "message": "Entity not found", "status": 404}
        return {
            "success": True,
            "message": "Entity found",
            "document": document,
            "status": 200,
        }

    def list_entity(self, index, limit=50, lastkey=None):
        items = [
            document
            for (stored_index, _entity_id), document in self.entities.items()
            if stored_index == index
        ]
        return {
            "success": True,
            "document": {"items": items, "lastkey": None},
            "status": 200,
        }

    def create_entity(self, data):
        self.entities[(data["index"], data["_id"])] = data
        return {"success": True, "message": "Entity created", "document": data, "status": 200}

    def update_entity(self, data):
        self.entities[(data["index"], data["_id"])] = data
        return {"success": True, "message": "Entity updated", "document": data, "status": 200}

    def list_rel(self, index, limit=50, lastkey=None):
        items = [dict(row) for row in self.rels if row["index"] == index]
        return {
            "success": True,
            "document": {"items": items, "lastkey": None},
            "status": 200,
        }

    def get_rel(self, index, rel):
        for row in self.rels:
            if row["index"] == index and row["rel"] == rel:
                return {"success": True, "document": dict(row), "status": 200}
        return {"success": False, "message": "Entity not found", "status": 404}

    def create_rel(self, **document):
        row = {"index": document["index"], "rel": document["rel"]}
        if not any(item == row for item in self.rels):
            self.rels.append(row)
        return {"success": True, "document": row, "status": 200}

    def create_rel_exclusive(self, **document):
        self.exclusive_calls += 1
        if (
            self.fail_exclusive_after is not None
            and self.exclusive_calls > self.fail_exclusive_after
        ):
            return {"success": False, "message": "Rel write failed", "status": 500}
        return self.create_rel(**document)

    def delete_rel(self, **document):
        self.rels = [
            row for row in self.rels
            if not (row["index"] == document["index"] and row["rel"] == document["rel"])
        ]
        return {"success": True, "document": document, "status": 200}


def _controller(store=None):
    store = store or MemoryAuth()
    with patch("renglo.auth.auth_controller.AuthModel", return_value=store):
        controller = AuthController(config={"S3_BUCKET_NAME": "bucket"})
    controller.AUM = store
    controller.trees._client = MemoryTreeS3()
    return controller, store


def _has(store, index, rel):
    return any(row["index"] == index and row["rel"] == rel for row in store.rels)


class OwnershipRelTests(unittest.TestCase):
    def test_general_writer_rejects_ownership_kinds(self):
        controller, store = _controller()
        created = controller.create_rel(
            "user:portfolio", user_id="user-1", portfolio_id="port-1"
        )
        deleted = controller.delete_rel(
            "user:portfolio", user_id="user-1", portfolio_id="port-1"
        )
        self.assertEqual(created["status"], 400)
        self.assertEqual(deleted["status"], 400)
        self.assertEqual(store.rels, [])

    def test_another_rel_write_cannot_land_on_the_ownership_key(self):
        controller, store = _controller()
        written = controller.create_rel(
            "user:team",
            user_id="portfolio:user-1",
            team_id="team-1",
        )
        self.assertTrue(written["success"])
        self.assertTrue(_has(store, "irn:rel:user:team:portfolio:user-1:*", "team-1"))
        self.assertFalse(
            any(row["index"].startswith("irn:rel:user:portfolio:") for row in store.rels)
        )

    def test_reverse_ownership_failure_removes_the_forward_row(self):
        controller, store = _controller()
        store.fail_exclusive_after = 1
        recorded = controller._write_ownership("user-1", "port-1")
        refused = controller.write_ownership("user-2", "port-1")
        self.assertEqual(refused["status"], 400)
        self.assertFalse(_has(store, "irn:rel:user:portfolio:user-2:*", "port-1"))
        self.assertFalse(recorded["success"])
        self.assertFalse(_has(store, "irn:rel:user:portfolio:user-1:*", "port-1"))
        self.assertFalse(_has(store, "irn:rel:portfolio:user:port-1:*", "user-1"))

    def test_org_create_requires_ownership_and_writes_both_directions(self):
        controller, store = _controller()
        denied = controller.create_org_funnel(
            name="Shoot", portfolio_id="port-1", user_id="user-1"
        )
        self.assertEqual(denied["status"], 403)

        controller._write_ownership("user-1", "port-1")
        created = controller.create_org_funnel(
            name="Shoot", portfolio_id="port-1", user_id="user-1"
        )
        self.assertTrue(created["success"])
        org_id = next(
            step["document"]["_id"]
            for step in created["document"]
            if isinstance(step.get("document"), dict)
            and step["document"].get("type") == "org"
        )
        self.assertTrue(_has(store, "irn:rel:portfolio:org:port-1:*", org_id))
        self.assertTrue(_has(store, "irn:rel:org:portfolio:" + org_id + ":*", "port-1"))

    def test_edits_follow_the_ownership_rel(self):
        controller, store = _controller()
        controller._write_ownership("user-1", "port-1")
        denied = controller.update_entity(
            "portfolio",
            portfolio_id="port-1",
            user_id="user-2",
            payload={"name": "Taken"},
        )
        self.assertEqual(denied["status"], 403)

        store.entities[("irn:entity:portfolio:*", "port-1")] = {
            "_id": "port-1",
            "index": "irn:entity:portfolio:*",
            "type": "portfolio",
            "name": "Northstar",
            "status": "active",
        }
        updated = controller.update_entity(
            "portfolio",
            portfolio_id="port-1",
            user_id="user-1",
            payload={"name": "Renamed"},
        )
        self.assertTrue(updated["success"])
        self.assertEqual(updated["document"]["name"], "Renamed")

        extension = controller.create_entity(
            "extension",
            portfolio_id="port-1",
            name="Data",
            handle="data",
            user_id="user-2",
        )
        self.assertEqual(extension["status"], 403)
        installed = controller.create_entity(
            "extension",
            portfolio_id="port-1",
            name="Data",
            handle="data",
            user_id="user-1",
        )
        self.assertTrue(installed["success"])
        self.assertEqual(installed["document"]["type"], "extension")

    def test_a_member_who_is_not_an_owner_can_create_a_team_and_invite(self):
        controller, store = _controller()
        controller._write_ownership("user-1", "port-1")
        store.entities[("irn:entity:portfolio:*", "port-1")] = {
            "_id": "port-1",
            "index": "irn:entity:portfolio:*",
            "type": "portfolio",
            "name": "Northstar",
            "status": "active",
        }
        store.entities[("irn:entity:user:*", "user-2")] = {
            "_id": "user-2",
            "index": "irn:entity:user:*",
            "type": "user",
            "name": "Member",
            "email": "member@example.com",
            "status": "active",
        }
        self.assertEqual(
            controller.require_portfolio_owner("user-2", "port-1")["status"],
            403,
        )
        created = controller.create_team_funnel(
            name="Camera", portfolio_id="port-1", user_id="user-2"
        )
        self.assertTrue(created["success"])
        team_id = next(
            step["document"]["_id"]
            for step in created["document"]
            if isinstance(step.get("document"), dict)
            and step["document"].get("type") == "team"
        )
        invited = controller.invite_user(
            "guest@example.com", team_id, "port-1", "user-2"
        )
        self.assertTrue(invited["success"])
        self.assertTrue(
            any(row["index"] == "irn:rel:team:invite:" + team_id + ":*" for row in store.rels)
        )

    def test_backfill_does_not_mint_an_owner_from_owner_id(self):
        controller, store = _controller()
        store.entities[("irn:entity:portfolio:*", "unset")] = {
            "_id": "unset",
            "index": "irn:entity:portfolio:*",
            "type": "portfolio",
            "name": "Unset",
            "owner_id": "user-2",
            "status": "active",
        }
        store.entities[("irn:entity:portfolio:*", "blank")] = {
            "_id": "blank",
            "index": "irn:entity:portfolio:*",
            "type": "portfolio",
            "name": "Blank",
            "owner_id": "",
            "status": "active",
        }
        store.entities[("irn:entity:portfolio:*", "half")] = {
            "_id": "half",
            "index": "irn:entity:portfolio:*",
            "type": "portfolio",
            "name": "Half",
            "owner_id": "user-1",
            "status": "active",
        }
        store.entities[("irn:entity:portfolio:*", "stolen")] = {
            "_id": "stolen",
            "index": "irn:entity:portfolio:*",
            "type": "portfolio",
            "name": "Stolen",
            "owner_id": "user-2",
            "status": "active",
        }
        store.rels.append(
            {"index": "irn:rel:user:portfolio:user-1:*", "rel": "half"}
        )
        store.rels.append(
            {"index": "irn:rel:portfolio:user:stolen:*", "rel": "user-1"}
        )
        store.entities[("irn:entity:portfolio/org:half/*", "org-1")] = {
            "_id": "org-1",
            "index": "irn:entity:portfolio/org:half/*",
            "type": "org",
            "name": "Shoot",
            "status": "active",
        }
        store.entities[("irn:entity:portfolio/org:unset/*", "org-2")] = {
            "_id": "org-2",
            "index": "irn:entity:portfolio/org:unset/*",
            "type": "org",
            "name": "Other",
            "status": "active",
        }
        result = controller.backfill_ownership()
        self.assertTrue(result["success"])
        self.assertCountEqual(result["document"]["written"], ["half", "stolen"])
        self.assertCountEqual(result["document"]["skipped"], ["unset", "blank"])
        self.assertEqual(result["document"]["orgs"], ["org-1"])
        self.assertTrue(_has(store, "irn:rel:user:portfolio:user-1:*", "half"))
        self.assertTrue(_has(store, "irn:rel:portfolio:user:half:*", "user-1"))
        self.assertTrue(_has(store, "irn:rel:user:portfolio:user-1:*", "stolen"))
        self.assertFalse(_has(store, "irn:rel:user:portfolio:user-2:*", "unset"))
        self.assertFalse(_has(store, "irn:rel:user:portfolio:user-2:*", "half"))
        self.assertFalse(_has(store, "irn:rel:user:portfolio:user-2:*", "stolen"))
        self.assertFalse(
            any(row["rel"] == "org-2" or "org-2" in row["index"] for row in store.rels)
        )
        with patch("flask.has_request_context", return_value=True):
            refused = controller.backfill_ownership()
        self.assertEqual(refused["status"], 403)
        self.assertFalse(_has(store, "irn:rel:user:portfolio:user-2:*", "unset"))

    def test_maintainer_runs_the_portfolio_and_only_the_owner_appoints_one(self):
        controller, store = _controller()
        controller._write_ownership("user-1", "port-1")
        store.entities[("irn:entity:portfolio:*", "port-1")] = {
            "_id": "port-1",
            "index": "irn:entity:portfolio:*",
            "type": "portfolio",
            "name": "Northstar",
            "status": "active",
        }
        store.entities[("irn:entity:user:*", "user-2")] = {
            "_id": "user-2",
            "index": "irn:entity:user:*",
            "type": "user",
            "name": "Ada",
            "email": "ada@example.com",
            "status": "active",
        }
        store.entities[("irn:entity:user:*", "user-3")] = {
            "_id": "user-3",
            "index": "irn:entity:user:*",
            "type": "user",
            "name": "Member",
            "email": "member@example.com",
            "status": "active",
        }
        refused = controller.create_rel(
            "user:maintainer", user_id="user-2", portfolio_id="port-1"
        )
        self.assertEqual(refused["status"], 400)
        self.assertEqual(
            controller.delete_rel(
                "portfolio:maintainer", user_id="user-2", portfolio_id="port-1"
            )["status"],
            400,
        )
        lateral = controller.create_rel(
            "user:team", user_id="maintainer:user-2", team_id="team-1"
        )
        self.assertTrue(lateral["success"])
        self.assertFalse(
            any(row["index"].startswith("irn:rel:user:maintainer:") for row in store.rels)
        )

        denied = controller.assign_portfolio_maintainer(
            "port-1", email="ada@example.com", user_id="user-2"
        )
        self.assertEqual(denied["status"], 403)

        assigned = controller.assign_portfolio_maintainer(
            "port-1", email="ada@example.com", user_id="user-1"
        )
        self.assertTrue(assigned["success"])
        self.assertEqual(assigned["document"]["user_id"], "user-2")
        self.assertTrue(_has(store, "irn:rel:user:maintainer:user-2:*", "port-1"))
        self.assertTrue(_has(store, "irn:rel:portfolio:maintainer:port-1:*", "user-2"))

        listed = controller.list_portfolio_maintainers("port-1", user_id="user-1")
        self.assertEqual(listed["document"], [{
            "user_id": "user-2",
            "email": "ada@example.com",
            "name": "Ada",
        }])
        self.assertEqual(
            controller.list_portfolio_maintainers("port-1", user_id="user-2")["status"],
            403,
        )

        updated = controller.update_entity(
            "portfolio",
            portfolio_id="port-1",
            user_id="user-2",
            payload={"name": "Renamed"},
        )
        self.assertTrue(updated["success"])
        self.assertEqual(
            controller.update_entity(
                "org",
                portfolio_id="port-1",
                org_id="org-1",
                user_id="user-3",
                payload={"name": "Nope"},
            )["status"],
            403,
        )
        self.assertEqual(
            controller.remove_portfolio_funnel(
                portfolio_id="port-1", user_id="user-2"
            )["status"],
            403,
        )
        self.assertEqual(
            controller.assign_portfolio_maintainer(
                "port-1", maintainer_id="user-3", user_id="user-2"
            )["status"],
            403,
        )
        self.assertFalse(_has(store, "irn:rel:user:maintainer:user-3:*", "port-1"))

        removed = controller.remove_portfolio_maintainer(
            "port-1", maintainer_id="user-2", user_id="user-1"
        )
        self.assertTrue(removed["success"])
        self.assertFalse(_has(store, "irn:rel:user:maintainer:user-2:*", "port-1"))
        self.assertFalse(_has(store, "irn:rel:portfolio:maintainer:port-1:*", "user-2"))
        self.assertEqual(
            controller.update_entity(
                "portfolio",
                portfolio_id="port-1",
                user_id="user-2",
                payload={"name": "Again"},
            )["status"],
            403,
        )

    def test_maintainer_reverse_failure_removes_the_forward_row(self):
        controller, store = _controller()
        store.fail_exclusive_after = 1
        recorded = controller._write_maintainer("user-2", "port-1")
        self.assertFalse(recorded["success"])
        self.assertFalse(_has(store, "irn:rel:user:maintainer:user-2:*", "port-1"))
        self.assertFalse(_has(store, "irn:rel:portfolio:maintainer:port-1:*", "user-2"))

    def test_portfolio_role_reports_owner_maintainer_and_member(self):
        controller, _store = _controller()
        controller._write_ownership("user-1", "port-1")
        controller._write_maintainer("user-2", "port-1")
        owner = controller.portfolio_role("port-1", user_id="user-1")
        maintainer = controller.portfolio_role("port-1", user_id="user-2")
        member = controller.portfolio_role("port-1", user_id="user-3")
        self.assertEqual(owner["document"]["role"], "owner")
        self.assertTrue(owner["document"]["can_own"])
        self.assertTrue(owner["document"]["can_administer"])
        self.assertEqual(maintainer["document"]["role"], "maintainer")
        self.assertFalse(maintainer["document"]["can_own"])
        self.assertTrue(maintainer["document"]["can_administer"])
        self.assertEqual(member["document"]["role"], "member")
        self.assertFalse(member["document"]["can_administer"])

if __name__ == "__main__":
    unittest.main()
