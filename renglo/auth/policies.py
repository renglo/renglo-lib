"""Policy documents: building, checking, and the enforcement mode.

A policy lives once at the portfolio. It is org-free. A team gets it through an
attachment in an org (or ``_all``), see ``policy_service``.

Where a policy comes from is recorded in ``origin``:

* ``{"extension": "schd", "template": "staff", "template_version": "ab12..."}``
  for a copy of a template the extension ships. Its statements are held to the
  extension's domain at attach time and again, as a clamp, in the engine.
* ``{"author": "<user_id>"}`` for a policy an owner or maintainer wrote.

``diverged`` is True once someone edits the statements of a template copy. It
is only a flag for the console. The statements stay whatever they are now.

Nothing here reads storage.
"""

from __future__ import annotations

import copy
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional

from renglo.auth.actions import APP_COORDINATE, ActionCatalog, core_catalog
from renglo.auth.domain import ExtensionDomain
from renglo.auth.policy_document import Problem, validate_statements

MODE_OFF = "off"
MODE_SHADOW = "shadow"
MODE_ENFORCE = "enforce"
MODES = (MODE_OFF, MODE_SHADOW, MODE_ENFORCE)

NAME_MAX = 120
DESCRIPTION_MAX = 500
STATEMENTS_MAX = 200

POLICY_ENTITY = "policy"

# Which check decides access in a portfolio. ``legacy`` is the extension grant
# check, with policies layered on per mode. ``policy`` lets the engine decide
# alone, and it always enforces.
ACCESS_LEGACY = "legacy"
ACCESS_POLICY = "policy"
ACCESS_MODEL_FIELD = "access_model"

# Entity attributes that the generic update path never writes.
PROTECTED_ENTITY_FIELDS = frozenset({ACCESS_MODEL_FIELD, "policy_mode", "index", "_id", "irn"})

# Namespaces a team can be granted under the policy access model.
GRANTABLE_NAMESPACES = (APP_COORDINATE,)

DEFAULT_TEAM_NAME = "Editors"
DEFAULT_TEAM_ABOUT = "Members can read and write the app's documents in every instance."
DEFAULT_POLICY_NAME = "Document access"
DEFAULT_POLICY_DESCRIPTION = "Read, create, change and delete documents in every collection the app owns."
DEFAULT_STATEMENTS = [
    {
        "sid": "AppDocuments",
        "effect": "allow",
        "subject": f"collection:{APP_COORDINATE}/*",
        "actions": [
            "collection:query",
            "collection:get",
            "collection:post",
            "collection:put",
            "collection:delete",
        ],
    }
]


def access_model_of(portfolio: Any) -> str:
    """The access model of a portfolio document or tree.

    Only an absent value or ``legacy`` is legacy. Anything else is held to
    the policy model, so an unexpected value cannot loosen access.
    """
    stored = (portfolio or {}).get(ACCESS_MODEL_FIELD) if isinstance(portfolio, dict) else None
    if stored in (None, "", ACCESS_LEGACY):
        return ACCESS_LEGACY
    return ACCESS_POLICY


def is_policy_governed(portfolio: Any) -> bool:
    return access_model_of(portfolio) == ACCESS_POLICY


def normalize_mode(value: Any, default: str = MODE_OFF) -> str:
    text = str(value or "").strip().lower()
    return text if text in MODES else default


def policy_index(portfolio_id: str) -> str:
    return f"irn:entity:portfolio/{POLICY_ENTITY}:{portfolio_id}/*"


def policy_irn(portfolio_id: str, policy_id: str) -> str:
    return f"irn:entity:portfolio/{POLICY_ENTITY}:{portfolio_id}/{policy_id}"


def author_origin(user_id: str) -> Dict[str, Any]:
    return {"author": str(user_id or "")}


def template_origin(extension: str, template: str, digest: str) -> Dict[str, Any]:
    return {"extension": extension, "template": template, "template_version": digest}


def origin_extension(document: Optional[Dict[str, Any]]) -> Optional[str]:
    origin = (document or {}).get("origin")
    if isinstance(origin, dict):
        handle = origin.get("extension")
        return str(handle) if handle else None
    return None


def check_text(name: Any, description: Any) -> List[Problem]:
    problems: List[Problem] = []
    label = str(name or "").strip()
    if not label:
        problems.append(Problem("name", "is required"))
    elif len(label) > NAME_MAX:
        problems.append(Problem("name", f"must be at most {NAME_MAX} characters"))
    if description is not None and not isinstance(description, str):
        problems.append(Problem("description", "must be text"))
    elif len(description or "") > DESCRIPTION_MAX:
        problems.append(Problem("description", f"must be at most {DESCRIPTION_MAX} characters"))
    return problems


def check_authored(
    name: Any,
    description: Any,
    statements: Any,
    catalog: Optional[ActionCatalog] = None,
) -> List[Problem]:
    """Problems with a policy an owner or maintainer wrote."""
    problems = check_text(name, description)
    if isinstance(statements, list) and len(statements) > STATEMENTS_MAX:
        problems.append(Problem("statements", f"at most {STATEMENTS_MAX} statements"))
        return problems
    problems.extend(validate_statements(statements, "policy", catalog or core_catalog()))
    return problems


def check_template_copy(
    statements: Any,
    domain: ExtensionDomain,
    catalog: Optional[ActionCatalog] = None,
) -> List[Problem]:
    """Problems with statements that claim to come from an extension's template."""
    return validate_statements(statements, "policy", catalog or core_catalog(), domain)


def clean_statements(statements: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """A detached copy with only the statement keys, so later edits cannot alias."""
    cleaned = []
    for statement in statements:
        item: Dict[str, Any] = {}
        sid = statement.get("sid")
        if isinstance(sid, str) and sid.strip():
            item["sid"] = sid.strip()
        item["effect"] = statement["effect"]
        item["subject"] = statement["subject"].strip()
        item["actions"] = [str(action).strip() for action in statement["actions"]]
        cleaned.append(item)
    return cleaned


def new_policy_document(
    portfolio_id: str,
    policy_id: str,
    name: str,
    description: str,
    statements: List[Dict[str, Any]],
    origin: Dict[str, Any],
    now: Optional[str] = None,
) -> Dict[str, Any]:
    stamp = now or datetime.now().isoformat()
    return {
        "_id": policy_id,
        "type": POLICY_ENTITY,
        "index": policy_index(portfolio_id),
        "irn": policy_irn(portfolio_id, policy_id),
        "name": str(name).strip(),
        "description": str(description or "").strip(),
        "version": 1,
        "origin": origin,
        "statements": clean_statements(statements),
        "diverged": False,
        "status": "active",
        "added": stamp,
        "modified": stamp,
    }


def edited_document(
    document: Dict[str, Any],
    name: Optional[str] = None,
    description: Optional[str] = None,
    statements: Optional[List[Dict[str, Any]]] = None,
    now: Optional[str] = None,
) -> Dict[str, Any]:
    """The document after an edit: version one higher, and ``diverged`` when a template copy changed."""
    updated = copy.deepcopy(document)
    if name is not None:
        updated["name"] = str(name).strip()
    if description is not None:
        updated["description"] = str(description).strip()
    if statements is not None:
        cleaned = clean_statements(statements)
        if cleaned != (document.get("statements") or []) and origin_extension(document):
            updated["diverged"] = True
        updated["statements"] = cleaned
    updated["version"] = int(document.get("version") or 1) + 1
    updated["modified"] = now or datetime.now().isoformat()
    return updated


def public_view(document: Dict[str, Any]) -> Dict[str, Any]:
    """What a route returns. The storage keys stay inside."""
    return {
        "policy_id": document.get("_id"),
        "name": document.get("name") or "",
        "description": document.get("description") or "",
        "version": document.get("version") or 1,
        "origin": document.get("origin") or {},
        "diverged": bool(document.get("diverged")),
        "statements": copy.deepcopy(document.get("statements") or []),
        "added": document.get("added"),
        "modified": document.get("modified"),
    }


_EXTENSION_CATALOGS: Dict[str, Any] = {}


def catalog_for_extensions(handles: Iterable[str]) -> ActionCatalog:
    """The core catalog plus every type the named extensions declare.

    An extension that is not installed here, or whose manifest cannot be read,
    adds nothing. The result is only as wide as what is installed.
    """
    from renglo.auth.extension_policies import build_catalog, load_extension

    catalog = core_catalog()
    for handle in sorted({str(item) for item in handles if item}):
        if handle not in _EXTENSION_CATALOGS:
            try:
                loaded = load_extension(handle)
            except Exception:
                loaded = None
            _EXTENSION_CATALOGS[handle] = loaded
        loaded = _EXTENSION_CATALOGS[handle]
        if loaded is None or not loaded.manifest:
            continue
        merged, _problems = build_catalog(handle, loaded.manifest, catalog)
        catalog = merged
    return catalog


def clear_extension_cache() -> None:
    _EXTENSION_CATALOGS.clear()
