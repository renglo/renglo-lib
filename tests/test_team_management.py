"""Owners and maintainers manage teams without being members of any team."""

from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path

TESTS = Path(__file__).resolve().parent
sys.path.insert(0, str(TESTS))
sys.path.insert(0, str(TESTS.parent))

from renglo.auth.auth_trees import AuthTreeStore, MemoryTreeS3  # noqa: E402
from test_auth_tree_membership import FakeAuth, _controller, _doc  # noqa: E402


class Store(FakeAuth):
    """FakeAuth plus the writes a team lifecycle needs."""

    def create_entity(self, data):
        self.entities[(data["index"], data["_id"])] = dict(data)
        return {"success": True, "message": "Created", "document": dict(data), "status": 200}

    def update_entity(self, document):
        self.entities[(document["index"], document["_id"])] = dict(document)
        return {"success": True, "message": "Updated", "document": dict(document), "status": 200}

    def delete_entity(self, **document):
        self.entities.pop((document["index"], document["_id"]), None)
        return {"success": True, "message": "Deleted", "status": 200}

    def get_rel(self, index, rel):
        if any(item.get("rel") == rel for item in self.rels.get(index, [])):
            return {"success": True, "document": {"index": index, "rel": rel}, "status": 200}
        return {"success": False, "message": "Rel not found", "status": 404}


def _user(store, user_id, name, email):
    index = "irn:entity:user:*"
    document = _doc(index, user_id, "user", name)
    document["email"] = email
    store.entities[(index, user_id)] = document


def _seed():
    """App p1 with an owner, a maintainer, two other people, and no team."""
    store = Store()
    store.entities[("irn:entity:portfolio:*", "p1")] = _doc(
        "irn:entity:portfolio:*", "p1", "portfolio", "Family"
    )
    store.entities[("irn:entity:portfolio:*", "p2")] = _doc(
        "irn:entity:portfolio:*", "p2", "portfolio", "Other"
    )
    store.entities[("irn:entity:portfolio/org:p1/*", "org-1")] = _doc(
        "irn:entity:portfolio/org:p1/*", "org-1", "org", "Home"
    )
    store.entities[("irn:entity:portfolio/tool:p1/*", "tool-1")] = _doc(
        "irn:entity:portfolio/tool:p1/*", "tool-1", "tool", "Calendar"
    )
    store.entities[("irn:entity:portfolio/team:p2/*", "t-other")] = _doc(
        "irn:entity:portfolio/team:p2/*", "t-other", "team", "Elsewhere"
    )
    store.rels["irn:rel:team:portfolio:t-other:*"] = [{"rel": "p2"}]
    store.rels["irn:rel:user:portfolio:owner:*"] = [{"rel": "p1"}]
    store.rels["irn:rel:user:maintainer:maint:*"] = [{"rel": "p1"}]
    for user_id, name, email in (
        ("owner", "Olga", "olga@example.com"),
        ("maint", "Marco", "marco@example.com"),
        ("alice", "Alice", "alice@example.com"),
        ("bob", "Bob", "bob@example.com"),
    ):
        _user(store, user_id, name, email)
    return store


def _setup():
    store = _seed()
    s3 = MemoryTreeS3()
    return store, s3, _controller(store, s3)


def _user_teams(s3, user_id):
    stored = json.loads(s3.objects[AuthTreeStore.key("user", user_id)])
    return [item["team_id"] for item in stored["teams"]]


class CreatingTeamsTests(unittest.TestCase):
    def test_the_owner_creates_a_team_without_joining_it(self):
        store, s3, controller = _setup()
        made = controller.create_team("p1", "Parents", user_id="owner")
        self.assertTrue(made["success"])
        self.assertEqual(made["status"], 201)
        team_id = made["document"]["team_id"]
        self.assertEqual(made["document"]["name"], "Parents")
        self.assertEqual(made["document"]["member_count"], 0)
        self.assertEqual(store.rels["irn:rel:team:portfolio:" + team_id + ":*"], [{"rel": "p1"}])
        self.assertEqual(store.rels.get("irn:rel:user:team:owner:*", []), [])
        self.assertEqual(store.rels.get("irn:rel:team:user:" + team_id + ":*", []), [])

    def test_creating_an_app_group_creates_no_default_team(self):
        _store, _s3, controller = _setup()
        listed = controller.list_teams("p1", user_id="owner")
        self.assertTrue(listed["success"])
        self.assertEqual(listed["document"], [])

    def test_a_maintainer_can_create_and_list_teams(self):
        _store, _s3, controller = _setup()
        self.assertTrue(controller.create_team("p1", "Children", user_id="maint")["success"])
        names = [team["name"] for team in controller.list_teams("p1", user_id="maint")["document"]]
        self.assertEqual(names, ["Children"])

    def test_someone_who_is_neither_is_refused_everywhere(self):
        store, _s3, controller = _setup()
        made = controller.create_team("p1", "Parents", user_id="owner")["document"]["team_id"]
        refused = [
            controller.create_team("p1", "Sneaky", user_id="bob"),
            controller.list_teams("p1", user_id="bob"),
            controller.get_team("p1", made, user_id="bob"),
            controller.update_team("p1", made, {"name": "X"}, user_id="bob"),
            controller.delete_team("p1", made, user_id="bob"),
            controller.list_team_members("p1", made, user_id="bob"),
            controller.add_team_member("p1", made, member_id="bob", user_id="bob"),
            controller.remove_team_member("p1", made, "bob", user_id="bob"),
        ]
        for result in refused:
            self.assertFalse(result["success"])
            self.assertEqual(result["status"], 403)
        self.assertEqual(len(controller.list_teams("p1", user_id="owner")["document"]), 1)
        self.assertEqual(store.rels.get("irn:rel:user:team:bob:*", []), [])

    def test_a_team_member_who_is_not_a_manager_cannot_manage_teams(self):
        _store, _s3, controller = _setup()
        team_id = controller.create_team("p1", "Parents", user_id="owner")["document"]["team_id"]
        controller.add_team_member("p1", team_id, member_id="alice", user_id="owner")
        denied = controller.create_team("p1", "Another", user_id="alice")
        self.assertEqual(denied["status"], 403)

    def test_names_are_unique_per_app_ignoring_case(self):
        _store, _s3, controller = _setup()
        controller.create_team("p1", "Parents", user_id="owner")
        duplicate = controller.create_team("p1", "  parents ", user_id="owner")
        self.assertEqual(duplicate["status"], 409)
        self.assertTrue(controller.create_team("p2", "Parents", user_id="owner") is not None)

    def test_a_blank_name_is_refused(self):
        _store, _s3, controller = _setup()
        self.assertEqual(controller.create_team("p1", "   ", user_id="owner")["status"], 400)


class EditingTeamsTests(unittest.TestCase):
    def test_rename_and_profile_changes(self):
        _store, _s3, controller = _setup()
        team_id = controller.create_team("p1", "Parents", user_id="owner")["document"]["team_id"]
        updated = controller.update_team(
            "p1", team_id,
            {"name": "Grown-ups", "about": "The adults", "tags": {"kind": ["adult"]}},
            user_id="owner",
        )
        self.assertTrue(updated["success"])
        self.assertEqual(updated["document"]["name"], "Grown-ups")
        self.assertEqual(updated["document"]["about"], "The adults")
        found = controller.get_team("p1", team_id, user_id="owner")["document"]
        self.assertEqual(found["name"], "Grown-ups")
        self.assertEqual(found["tags"], {"kind": ["adult"]})

    def test_renaming_onto_another_team_is_a_conflict_but_recasing_your_own_is_not(self):
        _store, _s3, controller = _setup()
        parents = controller.create_team("p1", "Parents", user_id="owner")["document"]["team_id"]
        controller.create_team("p1", "Children", user_id="owner")
        self.assertEqual(
            controller.update_team("p1", parents, {"name": "children"}, user_id="owner")["status"],
            409,
        )
        self.assertTrue(
            controller.update_team("p1", parents, {"name": "PARENTS"}, user_id="owner")["success"]
        )

    def test_unknown_keys_are_ignored_and_an_empty_change_is_refused(self):
        _store, _s3, controller = _setup()
        team_id = controller.create_team("p1", "Parents", user_id="owner")["document"]["team_id"]
        refused = controller.update_team("p1", team_id, {"status": "deleted"}, user_id="owner")
        self.assertEqual(refused["status"], 400)


class MembershipTests(unittest.TestCase):
    def test_add_by_id_and_by_email_and_adding_twice_changes_nothing(self):
        store, s3, controller = _setup()
        team_id = controller.create_team("p1", "Parents", user_id="owner")["document"]["team_id"]
        first = controller.add_team_member("p1", team_id, member_id="alice", user_id="owner")
        self.assertTrue(first["success"])
        self.assertEqual(first["document"]["email"], "alice@example.com")
        again = controller.add_team_member("p1", team_id, member_id="alice", user_id="owner")
        self.assertTrue(again["success"])
        by_email = controller.add_team_member("p1", team_id, email="BOB@example.com", user_id="owner")
        self.assertTrue(by_email["success"])
        self.assertEqual(by_email["document"]["user_id"], "bob")
        members = controller.list_team_members("p1", team_id, user_id="owner")["document"]
        self.assertEqual(sorted(item["user_id"] for item in members), ["alice", "bob"])
        self.assertEqual(
            controller.get_team("p1", team_id, user_id="owner")["document"]["member_count"], 2
        )
        self.assertEqual(_user_teams(s3, "alice"), [team_id])

    def test_an_unknown_user_is_not_added_and_an_ambiguous_request_is_refused(self):
        _store, _s3, controller = _setup()
        team_id = controller.create_team("p1", "Parents", user_id="owner")["document"]["team_id"]
        self.assertEqual(
            controller.add_team_member("p1", team_id, member_id="ghost", user_id="owner")["status"], 404
        )
        self.assertEqual(
            controller.add_team_member("p1", team_id, email="nobody@example.com", user_id="owner")["status"], 404
        )
        self.assertEqual(
            controller.add_team_member(
                "p1", team_id, member_id="alice", email="alice@example.com", user_id="owner"
            )["status"],
            400,
        )

    def test_one_person_can_belong_to_two_teams(self):
        _store, s3, controller = _setup()
        parents = controller.create_team("p1", "Parents", user_id="owner")["document"]["team_id"]
        watchers = controller.create_team("p1", "Watchers", user_id="owner")["document"]["team_id"]
        controller.add_team_member("p1", parents, member_id="alice", user_id="owner")
        controller.add_team_member("p1", watchers, member_id="alice", user_id="owner")
        self.assertEqual(sorted(_user_teams(s3, "alice")), sorted([parents, watchers]))

    def test_removing_a_member_updates_their_tree_and_a_stranger_is_not_found(self):
        _store, s3, controller = _setup()
        team_id = controller.create_team("p1", "Parents", user_id="owner")["document"]["team_id"]
        controller.add_team_member("p1", team_id, member_id="alice", user_id="owner")
        removed = controller.remove_team_member("p1", team_id, "alice", user_id="owner")
        self.assertTrue(removed["success"])
        self.assertEqual(_user_teams(s3, "alice"), [])
        again = controller.remove_team_member("p1", team_id, "alice", user_id="owner")
        self.assertEqual(again["status"], 404)

    def test_a_team_from_another_app_is_not_reachable(self):
        store, _s3, controller = _setup()
        for result in (
            controller.get_team("p1", "t-other", user_id="owner"),
            controller.update_team("p1", "t-other", {"name": "Mine"}, user_id="owner"),
            controller.delete_team("p1", "t-other", user_id="owner"),
            controller.list_team_members("p1", "t-other", user_id="owner"),
            controller.add_team_member("p1", "t-other", member_id="alice", user_id="owner"),
        ):
            self.assertEqual(result["status"], 404)
        self.assertIn(("irn:entity:portfolio/team:p2/*", "t-other"), store.entities)
        self.assertEqual(store.rels["irn:rel:team:portfolio:t-other:*"], [{"rel": "p2"}])


class DeletingTeamsTests(unittest.TestCase):
    def test_deleting_a_team_removes_members_grants_and_codes(self):
        store, s3, controller = _setup()
        team_id = controller.create_team("p1", "Parents", user_id="owner")["document"]["team_id"]
        controller.add_team_member("p1", team_id, member_id="alice", user_id="owner")
        controller.create_rel("team:tool", team_id=team_id, tool_id="tool-1")
        controller.create_rel("team/tool:role", team_id=team_id, tool_id="tool-1", role_id="edit")
        controller.create_rel("team/tool:org", team_id=team_id, tool_id="tool-1", org_id="org-1")
        controller.create_rel("team:join", team_id=team_id, code="FRM-AAAA-BBBB")
        controller.create_rel("join:team", code="FRM-AAAA-BBBB", team_id=team_id)
        controller.create_rel("team:access", team_id=team_id, user_id="bob")

        before = controller.authorize("p1", "org-1", resource="org", user_id="alice")
        self.assertTrue(before["success"])

        deleted = controller.delete_team("p1", team_id, user_id="owner")
        self.assertTrue(deleted["success"])
        self.assertEqual(deleted["document"], {"team_id": team_id, "deleted": True})

        left = {
            index: items for index, items in store.rels.items()
            if items and (team_id in index or index == "irn:rel:join:team:FRM-AAAA-BBBB:*")
        }
        self.assertEqual(left, {})
        self.assertNotIn(("irn:entity:portfolio/team:p1/*", team_id), store.entities)
        self.assertEqual(_user_teams(s3, "alice"), [])
        self.assertEqual(controller.list_teams("p1", user_id="owner")["document"], [])
        after = controller.authorize("p1", "org-1", resource="org", user_id="alice")
        self.assertFalse(after["success"])
        self.assertEqual(after["status"], 403)
        again = controller.delete_team("p1", team_id, user_id="owner")
        self.assertEqual(again["status"], 404)

    def test_deleting_one_team_leaves_the_other_teams_and_people_alone(self):
        _store, s3, controller = _setup()
        parents = controller.create_team("p1", "Parents", user_id="owner")["document"]["team_id"]
        children = controller.create_team("p1", "Children", user_id="owner")["document"]["team_id"]
        controller.add_team_member("p1", parents, member_id="alice", user_id="owner")
        controller.add_team_member("p1", children, member_id="alice", user_id="owner")
        controller.delete_team("p1", parents, user_id="owner")
        self.assertEqual(_user_teams(s3, "alice"), [children])
        names = [team["name"] for team in controller.list_teams("p1", user_id="owner")["document"]]
        self.assertEqual(names, ["Children"])

    def test_remove_team_funnel_clears_grants_and_org_links(self):
        store, _s3, controller = _setup()
        team_id = controller.create_team("p1", "Parents", user_id="owner")["document"]["team_id"]
        controller.create_rel("team:tool", team_id=team_id, tool_id="tool-1")
        controller.create_rel("team/tool:org", team_id=team_id, tool_id="tool-1", org_id="org-1")
        controller.create_rel("team:org", team_id=team_id, org_id="org-1")
        removed = controller.remove_team_funnel(portfolio_id="p1", team_id=team_id)
        self.assertTrue(removed["success"])
        leftover = [index for index, items in store.rels.items() if items and team_id in index]
        self.assertEqual(leftover, [])


if __name__ == "__main__":
    unittest.main()
