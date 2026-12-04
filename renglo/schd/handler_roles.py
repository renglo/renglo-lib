"""Compare a handler's declared roles with the roles already on the call.

Role names are opaque strings. This module does not know which product
defined them and it does not treat one role as implying another. It does
not look the caller up.
"""

from __future__ import annotations

from typing import Any, Optional


def normalize_roles(raw: Any) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, str):
        raw = [raw]
    if not isinstance(raw, (list, tuple)):
        return []
    out: list[str] = []
    seen = set()
    for item in raw:
        role = str(item).strip()
        if role and role not in seen:
            seen.add(role)
            out.append(role)
    return out


def roles_allow(handler_roles: Any, caller_roles: Any) -> bool:
    """Allow when the handler lists no roles, or the caller has one of them."""
    allowed = normalize_roles(handler_roles)
    if not allowed:
        return True
    return bool(set(allowed).intersection(normalize_roles(caller_roles)))


def roles_from_describe(instance: Any) -> list[str]:
    """Read output.roles from describe(None). Missing describe means no list."""
    method = getattr(instance, "describe", None)
    if not callable(method):
        return []
    try:
        result = method(None)
    except TypeError:
        result = method()
    if not isinstance(result, dict):
        return []
    output = result.get("output")
    body = output if isinstance(output, dict) else result
    return normalize_roles(body.get("roles"))


def role_denial(instance: Any, caller_roles: Any) -> Optional[dict]:
    """None when the caller may run. A denial dict when they may not."""
    try:
        allowed = roles_from_describe(instance)
    except Exception:
        return {
            "success": False,
            "error": "Could not read handler roles",
            "status": 403,
        }
    if roles_allow(allowed, caller_roles):
        return None
    return {
        "success": False,
        "error": "Role does not allow this handler",
        "status": 403,
    }
