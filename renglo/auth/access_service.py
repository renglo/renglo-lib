"""The policy access model on the auth controller.

A portfolio whose ``access_model`` is ``policy`` has one check: the policy
engine. ``authorize`` hands such a request to ``authorize_by_policy`` and the
legacy extension check never runs for it. The model is one way. Nothing turns
it back into ``legacy``.

Grants say which namespace a team may reach in which org. ``_app`` is the
namespace every portfolio comes with. Grants are stored apart from the legacy
extension grants, so they can never satisfy the legacy check:

* ``team:grant`` (team to namespace)
* ``team/grant:org`` (the orgs, or ``_all``, where the grant holds)
"""

from __future__ import annotations

import copy
from typing import Any, Dict, Optional

from renglo.auth import policies as policy_lib
from renglo.auth.actions import APP_COORDINATE
from renglo.auth.auth_trees import coalesced_trees
from renglo.auth.policy_engine import PORTFOLIO_SCOPE_ORG, REASON_UNDECLARED

GRANT_REL_TYPES = frozenset({"team:grant", "team/grant:org"})
PORTFOLIO_INDEX = "irn:entity:portfolio:*"


def _fail(message: str, status: int, **extra: Any) -> Dict[str, Any]:
    out = {"success": False, "message": message, "status": status}
    out.update(extra)
    return out


def grant_rel(reltype: str, data: Dict[str, Any]):
    if reltype == "team:grant":
        return "irn:rel:team:grant:" + data["team_id"] + ":*", data.get("namespace", "")
    return (
        "irn:rel:team/grant:org:" + data["team_id"] + "/" + data["namespace"] + ":*",
        data.get("org_id", ""),
    )


class AccessServiceMixin:
    supports_policy_access = True

    # ---- access model ------------------------------------------------------

    def access_model(self, portfolio_id: str) -> str:
        """The stored access model. Raises when storage cannot answer."""
        if not portfolio_id:
            return policy_lib.ACCESS_LEGACY
        found = self.AUM.get_entity(PORTFOLIO_INDEX, str(portfolio_id))
        if found and found.get("success"):
            return policy_lib.access_model_of(found.get("document"))
        if found and found.get("status") == 404:
            return policy_lib.ACCESS_LEGACY
        raise RuntimeError((found or {}).get("message") or "Could not read the portfolio")

    def is_policy_governed(self, portfolio_id: str) -> bool:
        return self.access_model(portfolio_id) == policy_lib.ACCESS_POLICY

    def team_is_policy_governed(self, team_id: str) -> bool:
        if not team_id:
            return False
        listed = self.AUM.list_rel("irn:rel:team:portfolio:" + str(team_id) + ":*")
        if not listed or not listed.get("success"):
            raise RuntimeError("Could not read the team")
        for item in (listed.get("document") or {}).get("items") or []:
            if self.is_policy_governed(item.get("rel")):
                return True
        return False

    def get_access_model(self, portfolio_id: str, user_id: Optional[str] = None) -> Dict[str, Any]:
        denied = self._maintainer_guard(portfolio_id, user_id)
        if denied:
            return denied
        found = self.get_entity("portfolio", portfolio_id=portfolio_id)
        if not found or not found.get("success"):
            return _fail("Portfolio not found", 404)
        return {
            "success": True,
            "message": "Access model found",
            "status": 200,
            "document": {"access_model": policy_lib.access_model_of(found.get("document"))},
        }

    def _mark_policy_governed(self, portfolio_id: str) -> Optional[Dict[str, Any]]:
        setter = getattr(self.AUM, "set_entity_attributes", None)
        if setter is None:
            return _fail("Attribute update is unavailable", 500)
        written = setter(PORTFOLIO_INDEX, portfolio_id, {
            policy_lib.ACCESS_MODEL_FIELD: policy_lib.ACCESS_POLICY,
            "policy_mode": policy_lib.MODE_ENFORCE,
        })
        if not written or not written.get("success"):
            return written or _fail("Could not set the access model", 500)
        synced = self.trees.note("portfolio", portfolio_id)
        return None if synced.get("success") else synced

    @coalesced_trees
    def create_governed_portfolio(self, name: str, user_id: str) -> Dict[str, Any]:
        """Create a portfolio under the policy access model, with its defaults."""
        owner = self._acting_user_id(user_id)
        if not self._rel_key_ok(owner):
            return _fail("Unauthorized", 403)
        response, owned = self._open_portfolio(name=name, user_id=owner, _governed=True)
        if owned is None:
            return response
        document = response["document"]
        portfolio_id = document["_id"]
        defaults, failed = self._seed_defaults(portfolio_id, owner)
        if failed:
            self.remove_portfolio_funnel(portfolio_id=portfolio_id, user_id=owner)
            return _fail("Could not set up the default access", 500)
        return {
            "success": True,
            "message": "Portfolio created",
            "status": 200,
            "document": document,
            "defaults": defaults,
        }

    @coalesced_trees
    def migrate_to_policy_access(self, portfolio_id: str, user_id: Optional[str] = None) -> Dict[str, Any]:
        """Move a legacy portfolio to the policy access model for good. Owner only.

        The default team and policy are added so the owner keeps access.
        """
        denied = self._owner_guard(portfolio_id, user_id)
        if denied:
            return denied
        found = self.get_entity("portfolio", portfolio_id=portfolio_id)
        if not found or not found.get("success"):
            return _fail("Portfolio not found", 404)
        if policy_lib.is_policy_governed(found.get("document")):
            return _fail("Access model is already 'policy'", 409, code="already_migrated")
        owner = self._acting_user_id(user_id)
        defaults, failed = self._seed_defaults(portfolio_id, owner)
        if failed:
            return failed
        failed = self._mark_policy_governed(portfolio_id)
        if failed:
            # The flag may be stored even when the tree refresh failed.
            if not self.is_policy_governed(portfolio_id):
                self._discard_defaults(portfolio_id, owner, defaults)
            return failed
        return {
            "success": True,
            "message": "Access model changed",
            "status": 200,
            "document": {"access_model": policy_lib.ACCESS_POLICY},
            "defaults": defaults,
        }

    # ---- defaults ------------------------------------------------------------

    def _seed_defaults(self, portfolio_id: str, owner: str):
        """``(defaults, failure)``. Writes the rels directly so it also works before migration."""
        made: Dict[str, str] = {}
        failed = self._write_defaults(portfolio_id, owner, made)
        if failed:
            self._discard_defaults(portfolio_id, owner, made)
            return None, failed
        return made, None

    def _write_defaults(self, portfolio_id: str, owner: str, made: Dict[str, str]):
        label = policy_lib.DEFAULT_TEAM_NAME
        suffix = 1
        while self._team_name_taken(portfolio_id, label):
            suffix += 1
            label = f"{policy_lib.DEFAULT_TEAM_NAME} {suffix}"
        team = self.create_team(portfolio_id, label, about=policy_lib.DEFAULT_TEAM_ABOUT, user_id=owner)
        if not team or not team.get("success"):
            return team or _fail("Could not create the default team", 500)
        team_id = made["team_id"] = team["document"]["team_id"]

        joined = self.add_user_to_team_funnel(user_id=owner, team_id=team_id)
        if not joined or not joined.get("success"):
            return joined or _fail("Could not add the owner to the default team", 500)

        policy = self.create_policy(
            portfolio_id,
            policy_lib.DEFAULT_POLICY_NAME,
            copy.deepcopy(policy_lib.DEFAULT_STATEMENTS),
            description=policy_lib.DEFAULT_POLICY_DESCRIPTION,
            user_id=owner,
        )
        if not policy or not policy.get("success"):
            return policy or _fail("Could not create the default policy", 500)
        policy_id = made["policy_id"] = policy["document"]["policy_id"]

        for reltype in ("team:grant", "team/grant:org", "team:policy", "team/policy:org"):
            written = self.create_rel(
                reltype, team_id=team_id, namespace=APP_COORDINATE,
                policy_id=policy_id, org_id=PORTFOLIO_SCOPE_ORG,
            )
            if not written or not written.get("success"):
                return written or _fail("Could not grant the default access", 500)
        return None

    def _discard_defaults(self, portfolio_id: str, owner: str, made: Dict[str, str]) -> None:
        if made.get("team_id"):
            self.delete_team(portfolio_id, made["team_id"], user_id=owner)
        if made.get("policy_id"):
            self.delete_policy(portfolio_id, made["policy_id"], user_id=owner)

    # ---- grants ----------------------------------------------------------------

    def _remove_team_grants(self, team_id: str, transaction: list) -> Optional[Dict[str, Any]]:
        for namespace in self._rel_values("team:grant", team_id=team_id):
            for org_id in self._rel_values("team/grant:org", team_id=team_id, namespace=namespace):
                failed = self._drop_rel(
                    "team/grant:org", "Team-Grant-Org relationship", transaction,
                    team_id=team_id, namespace=namespace, org_id=org_id,
                )
                if failed:
                    return failed
            failed = self._drop_rel(
                "team:grant", "Team-Grant relationship", transaction,
                team_id=team_id, namespace=namespace,
            )
            if failed:
                return failed
        return None

    def _team_holds_grant(self, team_id: str, org_id: str, namespace: Optional[str] = None) -> bool:
        """Whether the team has a grant covering ``org_id``. For ``_all``: in any org."""
        held = self._rel_values("team:grant", team_id=team_id)
        for name in held:
            if namespace and name != namespace:
                continue
            orgs = self._rel_values("team/grant:org", team_id=team_id, namespace=name)
            if org_id == PORTFOLIO_SCOPE_ORG and orgs:
                return True
            if org_id in orgs or PORTFOLIO_SCOPE_ORG in orgs:
                return True
        return False

    @coalesced_trees
    def grant_namespace(
        self,
        portfolio_id: str,
        team_id: str,
        namespace: str,
        org_id: str,
        user_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Grant a team a namespace in one org, or in every org with ``_all``."""
        denied = self._maintainer_guard(portfolio_id, user_id)
        if denied:
            return denied
        if self._team_document(portfolio_id, team_id) is None:
            return self._team_not_found()
        if not self.is_policy_governed(portfolio_id):
            return _fail(
                "Access model is 'legacy'. Move to the 'policy' access model first",
                409, code="legacy_access_model",
            )
        namespace = str(namespace or "").strip()
        if namespace not in policy_lib.GRANTABLE_NAMESPACES:
            return _fail(f"Extension '{namespace}' cannot be granted", 404)
        org_id = str(org_id or "").strip()
        if not self._org_choice_ok(portfolio_id, org_id):
            return _fail("Org not found", 404)
        for reltype in ("team:grant", "team/grant:org"):
            written = self.create_rel(reltype, team_id=team_id, namespace=namespace, org_id=org_id)
            if not written or not written.get("success"):
                return written or _fail("Could not save the grant", 500)
        return {
            "success": True,
            "message": "Granted",
            "status": 200,
            "document": {"team_id": team_id, "namespace": namespace, "org_id": org_id},
        }

    @coalesced_trees
    def revoke_namespace(
        self,
        portfolio_id: str,
        team_id: str,
        namespace: str,
        org_id: str,
        user_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Take a grant back. Attachments stay, and their allows stop applying."""
        denied = self._maintainer_guard(portfolio_id, user_id)
        if denied:
            return denied
        if self._team_document(portfolio_id, team_id) is None:
            return self._team_not_found()
        if not self._rel_key_ok(namespace) or not self._rel_key_ok(org_id):
            return _fail("Invalid id", 400)
        orgs = self._rel_values("team/grant:org", team_id=team_id, namespace=namespace)
        if org_id not in orgs:
            return _fail("Grant not found", 404)
        removed = self.delete_rel("team/grant:org", team_id=team_id, namespace=namespace, org_id=org_id)
        if not removed or not removed.get("success"):
            return removed or _fail("Could not remove the grant", 500)
        if len(orgs) == 1:
            removed = self.delete_rel("team:grant", team_id=team_id, namespace=namespace)
            if not removed or not removed.get("success"):
                return removed or _fail("Could not remove the grant", 500)
        return {"success": True, "message": "Grant removed", "status": 200}

    def list_grants(self, portfolio_id: str, team_id: str, user_id: Optional[str] = None) -> Dict[str, Any]:
        denied = self._maintainer_guard(portfolio_id, user_id)
        if denied:
            return denied
        if self._team_document(portfolio_id, team_id) is None:
            return self._team_not_found()
        found = [
            {"team_id": team_id, "namespace": namespace, "org_id": org_id}
            for namespace in self._rel_values("team:grant", team_id=team_id)
            for org_id in self._rel_values("team/grant:org", team_id=team_id, namespace=namespace)
        ]
        return {"success": True, "message": "Grants listed", "status": 200, "document": found}

    # ---- the check ---------------------------------------------------------------

    def authorize_by_policy(
        self,
        scope: Dict[str, Any],
        user_id: str,
        portfolio: str,
        org: Any,
        *,
        resource: str,
        action: str,
        tool_id: Any,
        subject: Any,
        checks: Any,
        governed: Any,
    ) -> Dict[str, Any]:
        """Decide with the engine alone. Whatever cannot be decided is denied."""
        denied = _fail("Access denied", 403, user_id=user_id, roles=[])
        node = (scope or {}).get("portfolio") or {}
        org_key = org if isinstance(org, str) else ""
        if not org_key or org_key == PORTFOLIO_SCOPE_ORG or org_key not in (node.get("orgs") or {}):
            return {**denied, "message": "Access denied to organization"}
        if resource != "org" or tool_id:
            return {**denied, "message": "Access denied to tool"}
        try:
            entries = self.policy_entries(action, subject, checks)
            if governed is not None:
                governed_action, resolve = governed
                built = resolve() if callable(resolve) else resolve
                entries.extend(self.policy_entries(governed_action, "" if built is None else built, None))
        except Exception as exc:
            self.logger.error("Could not resolve the subject for %s/%s: %s", portfolio, org_key, exc)
            return denied
        if not entries:
            return {**denied, "policy": {"allowed": False, "reason": REASON_UNDECLARED}}
        refused = self.policy_gate(scope, user_id, portfolio, org_key, entries)
        if refused:
            return refused
        return {
            "success": True,
            "message": "Authorized",
            "status": 200,
            "user_id": user_id,
            "roles": [],
            "tool_id": None,
            "access_model": policy_lib.ACCESS_POLICY,
        }
