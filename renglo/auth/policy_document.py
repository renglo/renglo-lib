"""Checks for the statements of a policy.

A statement is ``sid`` (optional), ``effect``, ``subject`` and ``actions``.
Two kinds of author write them, and the rules differ a little.

Template statements come from an extension. Pass the extension's ``domain``.

* The subject is org-free. A template never names a portfolio or an org.
* The subject is inside the extension's domain.
* ``*`` is not allowed as an action. Name the type, such as ``handler:*``.

Authored statements come from an owner or maintainer. Pass no domain.

* The subject may be an instance IRN that names one org-bound object, such as
  a document: ``irn:res:document:{portfolio}:{org}:{extension}/{collection}/{idx}``.
* The subject may be on any type and any extension.
* ``*`` is allowed as an action.

Both kinds share the rest:

* Only the four keys above are allowed.
* ``effect`` is ``allow`` or ``deny``.
* The subject type exists and its path fits the type.
* Every action exists and belongs to the subject's type.

A statement about a type the engine does not enforce yet, such as
``document``, is accepted and returns a warning. The policy holds it. The
engine ignores it. That is how document grants are kept ready for the release
that enforces them.

Nothing here reads storage.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, List, Optional

from renglo.auth.actions import (
    WILDCARD,
    ActionCatalog,
    ActionError,
    parse_action,
)
from renglo.auth.domain import ExtensionDomain
from renglo.auth.subjects import Subject, SubjectError, check_shape, parse_subject

EFFECTS = ("allow", "deny")
STATEMENT_KEYS = frozenset({"sid", "effect", "subject", "actions"})

ERROR = "error"
WARNING = "warning"


@dataclass(frozen=True)
class Problem:
    path: str
    message: str
    level: str = ERROR

    def __str__(self) -> str:
        return f"[{self.level}] {self.path}: {self.message}"


def errors_in(problems: Iterable[Problem]) -> List[Problem]:
    return [problem for problem in problems if problem.level == ERROR]


def validate_statement(
    statement: Any,
    where: str,
    catalog: ActionCatalog,
    domain: Optional[ExtensionDomain] = None,
) -> List[Problem]:
    """Check one statement. With a ``domain`` the template rules apply."""
    if not isinstance(statement, dict):
        return [Problem(where, "must be an object")]
    is_template = domain is not None
    problems: List[Problem] = []

    for key in statement:
        if key not in STATEMENT_KEYS:
            hint = ". Templates have no org or portfolio" if is_template else ""
            problems.append(Problem(where, f"unknown key '{key}'{hint}"))
    sid = statement.get("sid")
    if sid is not None and not isinstance(sid, str):
        problems.append(Problem(where, "'sid' must be text"))

    if statement.get("effect") not in EFFECTS:
        problems.append(Problem(where, f"'effect' must be one of {', '.join(EFFECTS)}"))

    subject = _check_subject(statement, where, catalog, domain, problems)

    actions = statement.get("actions")
    if not isinstance(actions, list) or not actions or not all(isinstance(a, str) for a in actions):
        problems.append(Problem(where, "'actions' must be a non-empty list of text"))
    else:
        for action in actions:
            problems.extend(_action_problems(action, subject, where, catalog, is_template))
    return problems


def _check_subject(
    statement: dict,
    where: str,
    catalog: ActionCatalog,
    domain: Optional[ExtensionDomain],
    problems: List[Problem],
) -> Optional[Subject]:
    subject_text = statement.get("subject")
    if not isinstance(subject_text, str) or not subject_text.strip():
        problems.append(Problem(where, "'subject' is required"))
        return None
    try:
        subject = parse_subject(subject_text)
    except SubjectError as exc:
        problems.append(Problem(where, str(exc)))
        return None

    if domain is not None and subject.is_instance:
        problems.append(
            Problem(where, f"'{subject_text}' names a portfolio or an org. Templates must be org-free")
        )
    shape = check_shape(subject, catalog)
    if shape:
        problems.append(Problem(where, shape))
        return subject

    if domain is not None and not subject.is_instance:
        reach = domain.pattern_problem(subject, catalog)
        if reach:
            problems.append(Problem(where, reach))

    object_type = catalog.get(subject.type)
    if object_type is not None and not object_type.evaluated:
        problems.append(
            Problem(
                where,
                f"'{subject.type}' is not enforced yet. The statement is stored and has no effect",
                WARNING,
            )
        )
    return subject


def _action_problems(
    action: str,
    subject: Optional[Subject],
    where: str,
    catalog: ActionCatalog,
    is_template: bool,
) -> List[Problem]:
    if action.strip() == WILDCARD:
        if is_template:
            return [
                Problem(where, "action '*' is not allowed in a template. Name the type, such as 'handler:*'")
            ]
        return []
    unknown = catalog.check_action(action)
    if unknown:
        return [Problem(where, unknown)]
    if subject is not None:
        try:
            type_name, _ = parse_action(action)
        except ActionError as exc:
            return [Problem(where, str(exc))]
        if type_name != subject.type:
            return [
                Problem(
                    where,
                    f"action '{action}' does not belong to subject type '{subject.type}'",
                )
            ]
    return []


def validate_statements(
    statements: Any,
    where: str,
    catalog: ActionCatalog,
    domain: Optional[ExtensionDomain] = None,
) -> List[Problem]:
    """Check a list of statements, including that each ``sid`` is unique."""
    if not isinstance(statements, list) or not statements:
        return [Problem(where, "'statements' must be a non-empty list")]
    problems: List[Problem] = []
    seen = set()
    for index, statement in enumerate(statements):
        spot = f"{where}.statements[{index}]"
        problems.extend(validate_statement(statement, spot, catalog, domain))
        sid = statement.get("sid") if isinstance(statement, dict) else None
        if isinstance(sid, str):
            if sid in seen:
                problems.append(Problem(spot, f"duplicate sid '{sid}'"))
            seen.add(sid)
    return problems
