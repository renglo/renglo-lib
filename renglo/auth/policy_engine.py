"""The policy engine: one request in, one decision out, with the reasons.

The rule is the one in ``docs/authorization-policies.md`` section 5:

1. Take the request: portfolio, org, subject, action.
2. Take the attachments of the user's teams whose org is the request org, or
   ``_all``, and whose backing extension grant is in place.
3. Keep the statements of the attached policies where the subject and the
   action match.
4. A statement from an extension's policy only counts when the request subject
   is inside that extension's domain. Otherwise it is dropped.
5. Any kept deny wins. Else any kept allow. Else deny.

Under the policy access model (``Grants.strict``) the engine decides alone:

* An allow statement counts only when its team holds the grant for the
  namespace of the request subject in the request org, or in ``_all``.
* A deny statement counts with or without that grant, so removing a grant
  never lifts a deny.
* A type the engine does not evaluate is denied.

Nothing here reads storage. ``attachments_from_trees`` and
``grants_from_trees`` turn the cached auth trees into the inputs, and
``decide`` does the rest, so the same code answers a request, explains a
decision, and runs in shadow mode.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Mapping, Optional, Set, Tuple

from renglo.auth.actions import (
    WILDCARD,
    ActionCatalog,
    ActionError,
    action_matches,
    core_catalog,
    parse_action,
)
from renglo.auth.domain import DomainError, ExtensionDomain
from renglo.auth.policies import is_policy_governed
from renglo.auth.subjects import Subject, SubjectError, check_shape, parse_subject, subject_matches

PORTFOLIO_SCOPE_ORG = "_all"

ALLOW = "allow"
DENY = "deny"

# Reasons. Stable strings: logs and the console read them.
REASON_DENY_STATEMENT = "deny_statement"
REASON_ALLOW_STATEMENT = "allow_statement"
REASON_NO_STATEMENT = "no_matching_statement"
REASON_NOT_ENFORCED = "type_not_enforced"
REASON_BAD_REQUEST = "bad_request"
REASON_UNDECLARED = "no_declared_subject"

SKIP_ORG = "other_org"
SKIP_POLICY_MISSING = "policy_missing"
SKIP_NO_GRANT = "no_backing_grant"


@dataclass(frozen=True)
class Request:
    """What is being asked. ``subject`` is concrete: it carries portfolio and org."""

    portfolio: str
    org: str
    subject: Subject
    action: str


@dataclass(frozen=True)
class Attachment:
    """A team has a policy in effect in one org (or ``_all``)."""

    team_id: str
    org: str
    policy_id: str


@dataclass
class Decision:
    allowed: bool
    reason: str
    request: Request
    matched: List[Dict[str, Any]] = field(default_factory=list)
    skipped: List[Dict[str, Any]] = field(default_factory=list)
    dropped: List[Dict[str, Any]] = field(default_factory=list)

    @property
    def effect(self) -> str:
        return ALLOW if self.allowed else DENY

    def summary(self) -> Dict[str, Any]:
        """The short form: what a response or a log line carries."""
        return {
            "allowed": self.allowed,
            "reason": self.reason,
            "subject": str(self.request.subject),
            "action": self.request.action,
        }

    def explain(self) -> Dict[str, Any]:
        """Everything that went into the decision."""
        out = self.summary()
        out["request"] = {
            "portfolio": self.request.portfolio,
            "org": self.request.org,
            "subject": str(self.request.subject),
            "action": self.request.action,
        }
        out["matched"] = list(self.matched)
        out["skipped"] = list(self.skipped)
        out["dropped"] = list(self.dropped)
        return out


def decide(
    request: Request,
    attachments: Iterable[Attachment],
    policies: Mapping[str, Mapping[str, Any]],
    grants: "Grants",
    catalog: Optional[ActionCatalog] = None,
) -> Decision:
    """Decide one request. ``policies`` maps policy id to the stored document."""
    catalog = catalog or core_catalog()
    decision = Decision(False, REASON_NO_STATEMENT, request)

    problem = _request_problem(request, catalog)
    if problem:
        decision.reason = REASON_BAD_REQUEST
        decision.skipped.append({"reason": problem})
        return decision

    object_type = catalog.get(request.subject.type)
    if grants.strict:
        problem = _strict_problem(request, catalog)
        if problem:
            decision.reason = REASON_BAD_REQUEST
            decision.skipped.append({"reason": problem})
            return decision
        if object_type is not None and not object_type.evaluated:
            decision.reason = REASON_NOT_ENFORCED
            return decision
    if object_type is not None and not object_type.evaluated:
        decision.allowed = True
        decision.reason = REASON_NOT_ENFORCED
        return decision

    for attachment in attachments:
        where = {
            "team_id": attachment.team_id,
            "policy_id": attachment.policy_id,
            "attachment_org": attachment.org,
        }
        if attachment.org not in (request.org, PORTFOLIO_SCOPE_ORG):
            decision.skipped.append({**where, "reason": SKIP_ORG})
            continue
        policy = policies.get(attachment.policy_id)
        if not policy:
            decision.skipped.append({**where, "reason": SKIP_POLICY_MISSING})
            continue
        origin_extension = _origin_extension(policy)
        statements = policy.get("statements") or []
        if grants.strict:
            backed = grants.holds(attachment.team_id, request.org, request.subject.path[0])
            if not backed:
                decision.skipped.append({**where, "reason": SKIP_NO_GRANT})
                statements = [
                    item if isinstance(item, Mapping) and item.get("effect") == DENY else None
                    for item in statements
                ]
        elif not grants.backs(attachment.team_id, request.org, origin_extension):
            decision.skipped.append({**where, "reason": SKIP_NO_GRANT})
            continue
        for index, statement in enumerate(statements):
            _consider(decision, statement, index, policy, where, origin_extension, catalog)

    return _conclude(decision)


def decide_all(
    requests: Iterable[Request],
    attachments: Iterable[Attachment],
    policies: Mapping[str, Mapping[str, Any]],
    grants: "Grants",
    catalog: Optional[ActionCatalog] = None,
) -> List[Decision]:
    """Decide several requests that must all pass. Returns every decision.

    A graph traversal over many edge types, or running a job (which needs the
    job and its handler), is one call with several requests.
    """
    attachments = list(attachments)
    return [decide(request, attachments, policies, grants, catalog) for request in requests]


@dataclass(frozen=True)
class Grants:
    """Which teams hold which extension in which org. The coarse door.

    ``entries`` holds ``(team_id, org, extension_handle)``.
    """

    entries: frozenset = frozenset()
    strict: bool = False

    def holds(self, team_id: str, org: str, namespace: str) -> bool:
        """True when the team is granted ``namespace`` in ``org`` or in every org."""
        return (team_id, org, namespace) in self.entries or (
            team_id, PORTFOLIO_SCOPE_ORG, namespace
        ) in self.entries

    def backs(self, team_id: str, org: str, extension: Optional[str]) -> bool:
        """True when the team holds ``extension`` in ``org``.

        A policy that an owner wrote has no extension. It needs the team to
        hold any extension in that org, the same bar as using the org at all.
        """
        if extension:
            return (team_id, org, extension) in self.entries
        return any(entry[0] == team_id and entry[1] == org for entry in self.entries)


def _consider(
    decision: Decision,
    statement: Any,
    index: int,
    policy: Mapping[str, Any],
    where: Dict[str, Any],
    origin_extension: Optional[str],
    catalog: ActionCatalog,
) -> None:
    if not isinstance(statement, Mapping):
        return
    request = decision.request
    try:
        pattern = parse_subject(str(statement.get("subject") or ""))
    except SubjectError:
        return
    if pattern.type != request.subject.type:
        return
    if not subject_matches(pattern, request.subject):
        return
    actions = [a for a in (statement.get("actions") or []) if isinstance(a, str)]
    if not any(action_matches(action, request.action) for action in actions):
        return

    base = {
        **where,
        "policy_name": policy.get("name") or "",
        "sid": statement.get("sid") or "",
        "statement_index": index,
    }
    if origin_extension:
        try:
            domain = ExtensionDomain(origin_extension, blueprints=None)
            inside = domain.contains(request.subject, catalog)
        except DomainError:
            inside = False
        if not inside:
            decision.dropped.append(
                {
                    **base,
                    "reason": f"subject is outside extension '{origin_extension}'",
                }
            )
            return
    decision.matched.append(
        {
            **base,
            "effect": statement.get("effect"),
            "subject": str(statement.get("subject")),
            "actions": actions,
        }
    )


def _conclude(decision: Decision) -> Decision:
    if any(item.get("effect") == DENY for item in decision.matched):
        decision.allowed = False
        decision.reason = REASON_DENY_STATEMENT
    elif any(item.get("effect") == ALLOW for item in decision.matched):
        decision.allowed = True
        decision.reason = REASON_ALLOW_STATEMENT
    else:
        decision.allowed = False
        decision.reason = REASON_NO_STATEMENT
    return decision


def _request_problem(request: Request, catalog: ActionCatalog) -> Optional[str]:
    subject = request.subject
    if not subject.is_instance:
        return "the request subject must carry a portfolio and an org"
    if subject.portfolio != request.portfolio or subject.org != request.org:
        return "the request subject names a different portfolio or org"
    if any(WILDCARD in segment and segment != WILDCARD for segment in subject.path):
        return "the request subject must be concrete"
    object_type = catalog.get(subject.type)
    if object_type is None:
        return f"unknown object type '{subject.type}'"
    try:
        action_type, verb = parse_action(request.action)
    except ActionError as exc:
        return str(exc)
    if WILDCARD in (action_type, verb):
        return "a request names one action"
    if action_type != subject.type:
        return f"action '{request.action}' does not belong to subject type '{subject.type}'"
    problem = catalog.check_action(request.action)
    if problem:
        return problem
    return None


def _strict_problem(request: Request, catalog: ActionCatalog) -> Optional[str]:
    if request.org == PORTFOLIO_SCOPE_ORG:
        return "a request names one org"
    if request.subject.is_wildcard:
        return "the request subject must be concrete"
    return check_shape(request.subject, catalog)


def _origin_extension(policy: Mapping[str, Any]) -> Optional[str]:
    origin = policy.get("origin")
    if isinstance(origin, Mapping):
        extension = origin.get("extension")
        if isinstance(extension, str) and extension:
            return extension
    return None


def attachments_from_trees(teams: Mapping[str, Mapping[str, Any]]) -> List[Attachment]:
    """Read attachments from the team trees. ``teams`` maps team id to tree."""
    found: List[Attachment] = []
    for team_id, tree in sorted((teams or {}).items()):
        for policy_id, node in sorted(((tree or {}).get("policies") or {}).items()):
            for org in (node or {}).get("orgs") or []:
                found.append(Attachment(str(team_id), str(org), str(policy_id)))
    return found


def policies_from_tree(portfolio: Optional[Mapping[str, Any]]) -> Dict[str, Mapping[str, Any]]:
    """Read the policy documents from the portfolio tree."""
    return dict((portfolio or {}).get("policies") or {})


def grants_from_trees(
    teams: Mapping[str, Mapping[str, Any]],
    portfolio: Optional[Mapping[str, Any]],
) -> Grants:
    """Read the extension-in-org grants of every team into ``Grants``.

    Each access model reads only its own grants.
    """
    entries: Set[Tuple[str, str, str]] = set()
    if is_policy_governed(dict(portfolio or {})):
        for team_id, tree in (teams or {}).items():
            for namespace, node in ((tree or {}).get("grants") or {}).items():
                for org in (node or {}).get("orgs") or []:
                    entries.add((str(team_id), str(org), str(namespace)))
        return Grants(frozenset(entries), strict=True)
    for team_id, tree in (teams or {}).items():
        for bag in ("extensions", "tools"):
            for entity_id, access in ((tree or {}).get(bag) or {}).items():
                handle = _handle_of(portfolio, entity_id)
                if not handle:
                    continue
                for org in (access or {}).get("orgs") or []:
                    entries.add((str(team_id), str(org), handle))
    return Grants(frozenset(entries))


def _handle_of(portfolio: Optional[Mapping[str, Any]], entity_id: str) -> str:
    for bag in ("extensions", "tools"):
        node = ((portfolio or {}).get(bag) or {}).get(entity_id)
        if node:
            return str((node or {}).get("handle") or "").strip()
    return ""
