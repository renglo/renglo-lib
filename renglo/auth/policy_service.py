"""Policies on the auth controller: storage, attachments, the gate in ``authorize``.

``PolicyServiceMixin`` is mixed into ``AuthController``. It adds:

* policy documents at the portfolio, edited by owners and maintainers
* instances of an extension's templates
* attachments: a team has a policy in an org (or ``_all``)
* the enforcement mode of a portfolio: ``off``, ``shadow`` or ``enforce``
* ``policy_gate``, which ``authorize`` calls once the legacy checks pass
* ``explain_access``, the decision with every reason

Storage:

* the policy is the entity ``irn:entity:portfolio/policy:{portfolio}/{id}``
* the attachment is two rels, shaped like the extension grant:
  ``team:policy`` (team to policy) and ``team/policy:org`` (the orgs where it
  is attached). Both are in ``TEAM_GRANT_REL_TYPES``, so a change refreshes
  the team's tree.
* the portfolio tree holds every policy once. A team tree holds only the
  attachments, so editing a policy rewrites one tree.

Handlers never call any of this. Controllers do, through ``@authorize``.
"""

from __future__ import annotations

import json
import uuid
from typing import Any, Dict, List, Optional, Tuple

from renglo.auth import policies as policy_lib
from renglo.auth.access_service import GRANT_REL_TYPES, AccessServiceMixin, grant_rel
from renglo.auth.auth_trees import coalesced_trees
from renglo.auth.policies import MODE_ENFORCE, MODE_OFF, MODE_SHADOW
from renglo.auth.policy_document import Problem, errors_in
from renglo.auth.policy_engine import (
    PORTFOLIO_SCOPE_ORG,
    REASON_BAD_REQUEST,
    Decision,
    Request,
    attachments_from_trees,
    decide,
    grants_from_trees,
    policies_from_tree,
)
from renglo.auth.subjects import Subject, SubjectError, parse_subject
from renglo.common import create_md5_hash
from renglo.config_names import setting

POLICY_REL_TYPES = frozenset({"team:policy", "team/policy:org"}) | GRANT_REL_TYPES
SHADOW_LOG_PREFIX = "AUTH_POLICY_SHADOW"


def _fail(message: str, status: int, **extra: Any) -> Dict[str, Any]:
    out = {"success": False, "message": message, "status": status}
    out.update(extra)
    return out


def _problems_response(problems: List[Problem]) -> Dict[str, Any]:
    return _fail(
        "Policy is not valid",
        400,
        problems=[{"path": item.path, "message": item.message, "level": item.level} for item in problems],
    )


class PolicyServiceMixin(AccessServiceMixin):
    # ---- rels ----------------------------------------------------------

    @staticmethod
    def _policy_rel(reltype: str, data: Dict[str, Any]) -> Tuple[str, str]:
        """``(index, rel)`` for the attachment and grant rels."""
        if reltype in GRANT_REL_TYPES:
            return grant_rel(reltype, data)
        if reltype == "team:policy":
            return "irn:rel:team:policy:" + data["team_id"] + ":*", data.get("policy_id", "")
        return (
            "irn:rel:team/policy:org:" + data["team_id"] + "/" + data["policy_id"] + ":*",
            data.get("org_id", ""),
        )

    def _remove_team_policy_links(self, team_id: str, transaction: list) -> Optional[Dict[str, Any]]:
        """Drop a team's attachments and grants. Called when the team is removed."""
        failed = self._remove_team_grants(team_id, transaction)
        if failed:
            return failed
        for policy_id in self._rel_values("team:policy", team_id=team_id):
            for org_id in self._rel_values("team/policy:org", team_id=team_id, policy_id=policy_id):
                failed = self._drop_rel(
                    "team/policy:org", "Team-Policy-Org relationship", transaction,
                    team_id=team_id, policy_id=policy_id, org_id=org_id,
                )
                if failed:
                    return failed
            failed = self._drop_rel(
                "team:policy", "Team-Policy relationship", transaction,
                team_id=team_id, policy_id=policy_id,
            )
            if failed:
                return failed
        return None

    # ---- policy documents ------------------------------------------------

    def _load_policy(self, portfolio_id: str, policy_id: str) -> Optional[Dict[str, Any]]:
        if not self._rel_key_ok(portfolio_id) or not self._rel_key_ok(policy_id):
            return None
        found = self.AUM.get_entity(policy_lib.policy_index(portfolio_id), policy_id)
        document = (found or {}).get("document") if (found or {}).get("success") else None
        return document if isinstance(document, dict) else None

    def _portfolio_policies(self, portfolio_id: str) -> List[Dict[str, Any]]:
        listed = self.AUM.list_entity(policy_lib.policy_index(portfolio_id))
        items = ((listed or {}).get("document") or {}).get("items") or []
        return [item for item in items if item.get("_id")]

    def _portfolio_extension_handles(self, portfolio_id: str) -> List[str]:
        handles = []
        for kind in self.INSTALLABLE_TYPES:
            listed = self.list_entity(kind, portfolio_id=portfolio_id)
            for item in ((listed or {}).get("document") or {}).get("items") or []:
                handle = str((item or {}).get("handle") or "").strip()
                if handle:
                    handles.append(handle)
        return handles

    def _catalog_for_portfolio(self, portfolio_id: str):
        return policy_lib.catalog_for_extensions(self._portfolio_extension_handles(portfolio_id))

    def list_policies(self, portfolio_id: str, user_id: Optional[str] = None) -> Dict[str, Any]:
        denied = self._maintainer_guard(portfolio_id, user_id)
        if denied:
            return denied
        documents = sorted(
            self._portfolio_policies(portfolio_id),
            key=lambda item: (str(item.get("name") or "").casefold(), item["_id"]),
        )
        return {
            "success": True,
            "message": "Policies listed",
            "status": 200,
            "document": [policy_lib.public_view(item) for item in documents],
        }

    def get_policy(self, portfolio_id: str, policy_id: str, user_id: Optional[str] = None) -> Dict[str, Any]:
        denied = self._maintainer_guard(portfolio_id, user_id)
        if denied:
            return denied
        document = self._load_policy(portfolio_id, policy_id)
        if document is None:
            return _fail("Policy not found", 404)
        return {
            "success": True,
            "message": "Policy found",
            "status": 200,
            "document": policy_lib.public_view(document),
        }

    @coalesced_trees
    def create_policy(
        self,
        portfolio_id: str,
        name: str,
        statements: Any,
        description: str = "",
        user_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Write a policy of your own. Statements may reach any extension."""
        denied = self._maintainer_guard(portfolio_id, user_id)
        if denied:
            return denied
        if not self._rel_key_ok(portfolio_id):
            return _fail("Invalid portfolio id", 400)
        catalog = self._catalog_for_portfolio(portfolio_id)
        problems = errors_in(policy_lib.check_authored(name, description, statements, catalog))
        if problems:
            return _problems_response(problems)
        return self._store_new_policy(
            portfolio_id,
            name,
            description,
            statements,
            policy_lib.author_origin(self._acting_user_id(user_id)),
        )

    def list_policy_templates(self, portfolio_id: str, user_id: Optional[str] = None) -> Dict[str, Any]:
        """The templates of every extension installed in this portfolio."""
        denied = self._maintainer_guard(portfolio_id, user_id)
        if denied:
            return denied
        from renglo.auth.extension_policies import load_extension

        found = []
        for handle in sorted(set(self._portfolio_extension_handles(portfolio_id))):
            try:
                loaded = load_extension(handle)
            except Exception as exc:
                self.logger.warning("Could not read policy templates of %s: %s", handle, exc)
                continue
            if loaded is None:
                continue
            for template_name in loaded.template_names():
                template = loaded.template(template_name) or {}
                found.append({
                    "extension": handle,
                    "template": template_name,
                    "description": template.get("description") or "",
                    "statements": template.get("statements") or [],
                })
        return {"success": True, "message": "Templates listed", "status": 200, "document": found}

    @coalesced_trees
    def instantiate_policy_template(
        self,
        portfolio_id: str,
        extension: str,
        template: str,
        name: Optional[str] = None,
        user_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Copy an extension's template into the portfolio as a policy.

        The extension must be installed in this portfolio. The template is
        checked again here, against the extension's domain, even though it was
        checked when the extension was published.
        """
        denied = self._maintainer_guard(portfolio_id, user_id)
        if denied:
            return denied
        if not self._rel_key_ok(portfolio_id):
            return _fail("Invalid portfolio id", 400)
        handle = str(extension or "").strip()
        if handle not in self._portfolio_extension_handles(portfolio_id):
            return _fail("Extension is not installed in this portfolio", 404)

        from renglo.auth.extension_policies import (
            DomainError,
            ManifestError,
            load_extension,
            template_digest,
            validate_template,
        )

        try:
            loaded = load_extension(handle)
        except (ManifestError, DomainError) as exc:
            return _fail(f"Extension policies could not be read: {exc}", 500)
        found = loaded.template(str(template or "")) if loaded else None
        if loaded is None or found is None:
            return _fail("Template not found", 404)
        problems = errors_in(validate_template(str(template), found, loaded.domain, loaded.catalog))
        if problems:
            return _problems_response(problems)
        label = name if name is not None else f"{handle}: {template}"
        return self._store_new_policy(
            portfolio_id,
            label,
            found.get("description") or "",
            found["statements"],
            policy_lib.template_origin(handle, str(template), template_digest(found)),
        )

    def _store_new_policy(
        self,
        portfolio_id: str,
        name: str,
        description: str,
        statements: List[Dict[str, Any]],
        origin: Dict[str, Any],
    ) -> Dict[str, Any]:
        text_problems = errors_in(policy_lib.check_text(name, description))
        if text_problems:
            return _problems_response(text_problems)
        policy_id = create_md5_hash(str(uuid.uuid4()), 12)
        document = policy_lib.new_policy_document(
            portfolio_id, policy_id, name, description, statements, origin
        )
        created = self.AUM.create_entity(document)
        if not created or not created.get("success"):
            return created or _fail("Could not create policy", 500)
        synced = self.trees.note_entity(
            policy_lib.POLICY_ENTITY, document, {"portfolio_id": portfolio_id}
        )
        if not synced.get("success"):
            return synced
        return {
            "success": True,
            "message": "Policy created",
            "status": 200,
            "document": policy_lib.public_view(document),
        }

    @coalesced_trees
    def update_policy(
        self,
        portfolio_id: str,
        policy_id: str,
        name: Optional[str] = None,
        description: Optional[str] = None,
        statements: Any = None,
        user_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        denied = self._maintainer_guard(portfolio_id, user_id)
        if denied:
            return denied
        document = self._load_policy(portfolio_id, policy_id)
        if document is None:
            return _fail("Policy not found", 404)

        new_name = document.get("name") if name is None else name
        new_description = document.get("description") if description is None else description
        problems = list(policy_lib.check_text(new_name, new_description))
        if statements is not None:
            problems.extend(self._statement_problems(portfolio_id, document, statements))
        if errors_in(problems):
            return _problems_response(errors_in(problems))

        updated = policy_lib.edited_document(
            document, name=name, description=description, statements=statements
        )
        written = self.AUM.update_entity(updated)
        if not written or not written.get("success"):
            return written or _fail("Could not update policy", 500)
        synced = self.trees.note_entity(
            policy_lib.POLICY_ENTITY, updated, {"portfolio_id": portfolio_id}
        )
        if not synced.get("success"):
            return synced
        return {
            "success": True,
            "message": "Policy updated",
            "status": 200,
            "document": policy_lib.public_view(updated),
        }

    def _statement_problems(self, portfolio_id: str, document: Dict[str, Any], statements: Any) -> List[Problem]:
        """Edited statements keep the rules of where the policy came from."""
        catalog = self._catalog_for_portfolio(portfolio_id)
        handle = policy_lib.origin_extension(document)
        if not handle:
            return policy_lib.check_authored("kept", None, statements, catalog)
        from renglo.auth.extension_policies import DomainError, ManifestError, load_extension

        try:
            loaded = load_extension(handle)
        except (ManifestError, DomainError) as exc:
            return [Problem("origin", f"extension '{handle}' could not be read: {exc}")]
        if loaded is None:
            return [Problem("origin", f"extension '{handle}' is not installed, so its policy cannot be edited")]
        return policy_lib.check_template_copy(statements, loaded.domain, loaded.catalog)

    @coalesced_trees
    def delete_policy(self, portfolio_id: str, policy_id: str, user_id: Optional[str] = None) -> Dict[str, Any]:
        """Delete a policy that no team has. Detach it first."""
        denied = self._maintainer_guard(portfolio_id, user_id)
        if denied:
            return denied
        document = self._load_policy(portfolio_id, policy_id)
        if document is None:
            return _fail("Policy not found", 404)
        holders = self._policy_holders(portfolio_id, policy_id)
        if holders:
            return _fail("Policy is attached to a team. Detach it first", 409, teams=holders)
        removed = self.AUM.delete_entity(**document)
        if not removed or not removed.get("success"):
            return removed or _fail("Could not delete policy", 500)
        synced = self.trees.note_entity(
            policy_lib.POLICY_ENTITY, document, {"portfolio_id": portfolio_id}, deleted=True
        )
        if not synced.get("success"):
            return synced
        return {"success": True, "message": "Policy deleted", "status": 200}

    def _policy_holders(self, portfolio_id: str, policy_id: str) -> List[str]:
        holders = []
        for team in self._portfolio_team_documents(portfolio_id):
            team_id = team.get("_id")
            if team_id and policy_id in self._rel_values("team:policy", team_id=team_id):
                holders.append(team_id)
        return holders

    # ---- attachments -----------------------------------------------------

    def _org_choice_ok(self, portfolio_id: str, org_id: str) -> bool:
        if org_id == PORTFOLIO_SCOPE_ORG:
            return True
        if not self._rel_key_ok(org_id):
            return False
        found = self.get_entity("org", portfolio_id=portfolio_id, org_id=org_id)
        return bool(found and found.get("success"))

    def _team_holds_extension(self, portfolio_id: str, team_id: str, handle: str, org_id: str) -> bool:
        """The team holds the extension in ``org_id``. For ``_all``: in at least one org."""
        installed = self.find_installable_by_handle(portfolio_id, handle)
        if not installed:
            return False
        entity_id = installed["document"].get("_id")
        return self._team_holds_installable(installed["kind"], team_id, entity_id, org_id)

    def _team_holds_installable(self, kind: str, team_id: str, entity_id: str, org_id: str) -> bool:
        rels = self._installable_rel_types(kind)
        ident = {"tool_id": entity_id, "extension_id": entity_id}
        if org_id == PORTFOLIO_SCOPE_ORG:
            return bool(self._rel_values(rels["org"], team_id=team_id, **ident))
        found = self.get_rel(rels["org"], team_id=team_id, org_id=org_id, **ident)
        return bool(found and found.get("success"))

    def _team_holds_any_extension(self, team_id: str, org_id: str) -> bool:
        for kind in self.INSTALLABLE_TYPES:
            rels = self._installable_rel_types(kind)
            for entity_id in self._rel_values(rels["assign"], team_id=team_id):
                if self._team_holds_installable(kind, team_id, entity_id, org_id):
                    return True
        return False

    @coalesced_trees
    def attach_policy(
        self,
        portfolio_id: str,
        team_id: str,
        policy_id: str,
        org_id: str,
        user_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Give a team a policy in one org, or in every org with ``_all``.

        The policy only takes effect while the team holds the policy's
        extension in the org of the request, so ``_all`` means every org where
        the team holds it. An extension's policy cannot be attached to a team
        that does not hold the extension in that org (for ``_all``: anywhere).
        """
        denied = self._maintainer_guard(portfolio_id, user_id)
        if denied:
            return denied
        if self._team_document(portfolio_id, team_id) is None:
            return self._team_not_found()
        document = self._load_policy(portfolio_id, policy_id)
        if document is None:
            return _fail("Policy not found", 404)
        org_id = str(org_id or "").strip()
        if not self._org_choice_ok(portfolio_id, org_id):
            return _fail("Org not found", 404)

        handle = policy_lib.origin_extension(document)
        if self.is_policy_governed(portfolio_id):
            if not self._team_holds_grant(team_id, org_id, handle):
                missing = f"'{handle}'" if handle else "any extension, such as '_app',"
                return _fail(f"The team is not granted {missing} in this org", 409)
        elif handle:
            if not self._team_holds_extension(portfolio_id, team_id, handle, org_id):
                return _fail(f"The team does not hold extension '{handle}' in this org", 409)
        elif not self._team_holds_any_extension(team_id, org_id):
            return _fail("The team holds no extension in this org", 409)

        for reltype in ("team:policy", "team/policy:org"):
            written = self.create_rel(reltype, team_id=team_id, policy_id=policy_id, org_id=org_id)
            if not written or not written.get("success"):
                return written or _fail("Could not attach policy", 500)
        return {
            "success": True,
            "message": "Policy attached",
            "status": 200,
            "document": {"team_id": team_id, "policy_id": policy_id, "org_id": org_id},
        }

    @coalesced_trees
    def detach_policy(
        self,
        portfolio_id: str,
        team_id: str,
        policy_id: str,
        org_id: str,
        user_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        denied = self._maintainer_guard(portfolio_id, user_id)
        if denied:
            return denied
        if self._team_document(portfolio_id, team_id) is None:
            return self._team_not_found()
        if not self._rel_key_ok(policy_id) or not self._rel_key_ok(org_id):
            return _fail("Invalid id", 400)
        attached = self._rel_values("team/policy:org", team_id=team_id, policy_id=policy_id)
        if org_id not in attached:
            return _fail("Policy is not attached in this org", 404)
        removed = self.delete_rel("team/policy:org", team_id=team_id, policy_id=policy_id, org_id=org_id)
        if not removed or not removed.get("success"):
            return removed or _fail("Could not detach policy", 500)
        if len(attached) == 1:
            removed = self.delete_rel("team:policy", team_id=team_id, policy_id=policy_id)
            if not removed or not removed.get("success"):
                return removed or _fail("Could not detach policy", 500)
        return {"success": True, "message": "Policy detached", "status": 200}

    def list_policy_attachments(
        self,
        portfolio_id: str,
        policy_id: Optional[str] = None,
        team_id: Optional[str] = None,
        user_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        denied = self._maintainer_guard(portfolio_id, user_id)
        if denied:
            return denied
        if team_id:
            team_ids = [team_id] if self._team_document(portfolio_id, team_id) else []
        else:
            team_ids = [t.get("_id") for t in self._portfolio_team_documents(portfolio_id) if t.get("_id")]
        found = []
        for current in team_ids:
            for attached in self._rel_values("team:policy", team_id=current):
                if policy_id and attached != policy_id:
                    continue
                for org_id in self._rel_values("team/policy:org", team_id=current, policy_id=attached):
                    found.append({"team_id": current, "policy_id": attached, "org_id": org_id})
        return {"success": True, "message": "Attachments listed", "status": 200, "document": found}

    # ---- mode --------------------------------------------------------------

    def policy_mode_of(self, portfolio_node: Optional[Dict[str, Any]]) -> str:
        """The portfolio's mode, else the deployment default, else ``off``."""
        if policy_lib.is_policy_governed(portfolio_node):
            return MODE_ENFORCE
        stored = policy_lib.normalize_mode((portfolio_node or {}).get("policy_mode"), "")
        if stored:
            return stored
        return policy_lib.normalize_mode(setting(self.config, "AUTH_POLICY_MODE"), MODE_OFF)

    def get_policy_mode(self, portfolio_id: str, user_id: Optional[str] = None) -> Dict[str, Any]:
        denied = self._maintainer_guard(portfolio_id, user_id)
        if denied:
            return denied
        found = self.get_entity("portfolio", portfolio_id=portfolio_id)
        if not found or not found.get("success"):
            return _fail("Portfolio not found", 404)
        mode = self.policy_mode_of(found.get("document"))
        return {"success": True, "message": "Mode found", "status": 200, "document": {"mode": mode}}

    def set_policy_mode(self, portfolio_id: str, mode: str, user_id: Optional[str] = None) -> Dict[str, Any]:
        """Switch a portfolio between off, shadow and enforce. Owner only."""
        denied = self._owner_guard(portfolio_id, user_id)
        if denied:
            return denied
        chosen = str(mode or "").strip().lower()
        if chosen not in policy_lib.MODES:
            return _fail(f"mode must be one of {', '.join(policy_lib.MODES)}", 400)
        if chosen != MODE_ENFORCE and self.is_policy_governed(portfolio_id):
            return _fail(
                "This portfolio always enforces policies", 409, code="mode_locked"
            )
        index = "irn:entity:portfolio:*"
        setter = getattr(self.AUM, "set_entity_attributes", None)
        if setter is None:
            return _fail("Attribute update is unavailable", 500)
        written = setter(index, portfolio_id, {"policy_mode": chosen})
        if not written or not written.get("success"):
            return written or _fail("Could not set the mode", 500)
        synced = self.trees.note("portfolio", portfolio_id)
        if not synced.get("success"):
            return synced
        return {"success": True, "message": "Policy mode set", "status": 200, "document": {"mode": chosen}}

    # ---- evaluation ---------------------------------------------------------

    @staticmethod
    def _concrete_subject(raw: Any, portfolio: str, org: str) -> Subject:
        subject = raw if isinstance(raw, Subject) else parse_subject(str(raw))
        if subject.is_instance:
            return subject
        return Subject(subject.type, subject.path, str(portfolio), str(org))

    def _engine_inputs(self, scope: Dict[str, Any]):
        teams = (scope or {}).get("teams") or {}
        node = (scope or {}).get("portfolio") or {}
        handles = [
            str((item or {}).get("handle") or "")
            for bag in ("extensions", "tools")
            for item in (node.get(bag) or {}).values()
        ]
        return (
            attachments_from_trees(teams),
            policies_from_tree(node),
            grants_from_trees(teams, node),
            policy_lib.catalog_for_extensions(handles),
        )

    def evaluate(
        self,
        scope: Dict[str, Any],
        portfolio: str,
        org: str,
        entries: List[Tuple[str, Any]],
    ) -> List[Decision]:
        """Decide each ``(action, subject)`` for the user whose trees are ``scope``.

        A subject that cannot be parsed comes back as a ``bad_request`` decision
        on a placeholder subject, so one bad entry never hides the rest.
        """
        attachments, policies, grants, catalog = self._engine_inputs(scope)
        decisions: List[Decision] = []
        for action, raw in entries:
            try:
                subject = self._concrete_subject(raw, portfolio, org)
            except SubjectError as exc:
                self.logger.warning("Policy request has a bad subject %r: %s", raw, exc)
                placeholder = Subject("invalid", (str(raw),), str(portfolio), str(org))
                decisions.append(Decision(False, REASON_BAD_REQUEST, Request(portfolio, org, placeholder, action)))
                continue
            decisions.append(decide(Request(portfolio, org, subject, action), attachments, policies, grants, catalog))
        return decisions

    @staticmethod
    def policy_entries(action: Any, subject: Any, checks: Any) -> List[Tuple[str, Any]]:
        """The ``(action, subject)`` pairs one ``authorize`` call asks about."""
        entries: List[Tuple[str, Any]] = []
        if subject is not None:
            subjects = list(subject) if isinstance(subject, (list, tuple)) else [subject]
            entries.extend((str(action), item) for item in subjects)
        for pair in checks or []:
            entries.append((str(pair[0]), pair[1]))
        return entries

    def policy_gate(
        self,
        scope: Dict[str, Any],
        user_id: str,
        portfolio: str,
        org: str,
        entries: List[Tuple[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        """Apply the portfolio's mode. None means carry on, else a deny response.

        ``off``: nothing runs. ``shadow``: the engine runs, each denial is
        logged as a disagreement with the legacy checks that just allowed the
        call, and nothing is enforced. ``enforce``: a denial is a 403.
        """
        if not entries:
            return None
        mode = self.policy_mode_of((scope or {}).get("portfolio"))
        if mode == MODE_OFF:
            return None
        try:
            decisions = self.evaluate(scope, portfolio, org, entries)
        except Exception as exc:
            self.logger.error("Policy engine failed for %s/%s: %s", portfolio, org, exc)
            if mode == MODE_ENFORCE:
                return _fail("Access denied", 403, user_id=user_id, roles=[])
            return None
        refused = [item for item in decisions if not item.allowed]
        if not refused:
            return None
        if mode == MODE_SHADOW:
            for item in refused:
                self.logger.warning("%s %s", SHADOW_LOG_PREFIX, json.dumps({
                    "user": user_id,
                    "portfolio": portfolio,
                    "org": org,
                    "subject": str(item.request.subject),
                    "action": item.request.action,
                    "reason": item.reason,
                    "legacy": "allow",
                    "engine": "deny",
                }, sort_keys=True))
            return None
        first = refused[0]
        return _fail(
            "Access denied",
            403,
            user_id=user_id,
            roles=[],
            policy=first.summary(),
        )

    def explain_access(
        self,
        portfolio_id: str,
        org_id: str,
        subject: Any,
        action: str,
        target_user_id: Optional[str] = None,
        user_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Why a user can or cannot do ``action`` on ``subject``. Owner or maintainer.

        Works in every mode, including ``off``: it asks the engine, not the gate.
        """
        denied = self._maintainer_guard(portfolio_id, user_id)
        if denied:
            return denied
        target = target_user_id or self._acting_user_id(user_id)
        if not target:
            return _fail("A user is required", 400)
        scope, err = self.trees.scope(target, portfolio_id)
        if err:
            return _fail(err.get("message", "Failed to load auth tree"), err.get("status", 500))
        if not (scope or {}).get("teams"):
            return _fail("The user is not on this portfolio", 404)
        decision = self.evaluate(scope, portfolio_id, org_id, [(action, subject)])[0]
        out = decision.explain()
        out["mode"] = self.policy_mode_of(scope.get("portfolio"))
        out["user_id"] = target
        return {"success": True, "message": "Explained", "status": 200, "document": out}
