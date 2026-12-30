"""
Declarative authorization decorator for renglo controllers.

Usage:
    @authorize()                              # org access (default)
    @authorize(resource="extension", extension_id_param="extension")
    @authorize(resource="tool", tool_id_param="extension")   # legacy name
    @authorize(resource="org", action="delete")
    @authorize(action="handler:run", subject="handler:{extension}/{handler}")
    @authorize(action="file:get", subject="file:{extension}/{blueprint}/{path:path}")
    @authorize(return_status=True)            # deny as (dict, status) for tuple APIs

``subject`` names what the call acts on. It is a format string over the bound
arguments, a ``Subject``, a callable ``(self, arguments) -> str | Subject | list``,
or a list of those. A substituted value is one path segment and may not hold
``/``, ``:``, ``*`` or whitespace, so a caller cannot widen a subject by what
it sends. The ``:path`` format spec (``{path:path}``) allows ``/`` between
non-empty segments and nothing else. A value that breaks the rule makes the
subject invalid, which is a deny wherever policies are enforced.

Decision logic lives in AuthController.authorize; this decorator only binds
arguments and short-circuits on deny. On success it stores the auth result on
``self._auth_context`` and stamps resolved roles onto a ``payload`` kwarg when
present (``_auth_roles``).
"""

from __future__ import annotations

import functools
import inspect
import string
from typing import Any, Callable

from renglo.auth.subjects import Subject, SubjectError
from renglo.runtime import attach_auth_roles_to_payload

_UNSAFE = frozenset("/:*")
_INVALID_SUBJECT = ""


class _SegmentFormatter(string.Formatter):
    """Substitute values into a subject template, one safe segment at a time."""

    def format_field(self, value: Any, format_spec: str) -> str:
        if value is None:
            raise SubjectError("missing value")
        text = str(value)
        if format_spec == "path":
            parts = text.split("/")
            if any(part in ("", ".", "..") or self._unsafe(part, allow_slash=True) for part in parts):
                raise SubjectError(f"unsafe path value {text!r}")
            return text
        if format_spec:
            raise SubjectError(f"unknown format spec {format_spec!r}")
        if not text or text in (".", "..") or self._unsafe(text):
            raise SubjectError(f"unsafe segment value {text!r}")
        return text

    @staticmethod
    def _unsafe(text: str, allow_slash: bool = False) -> bool:
        bad = _UNSAFE - {"/"} if allow_slash else _UNSAFE
        return any(char in bad or char.isspace() for char in text)


_FORMATTER = _SegmentFormatter()


def _build_subject(template: Any, owner: Any, arguments: dict) -> Any:
    """One subject for one call. An unsafe or unresolvable one becomes invalid."""
    if template is None or isinstance(template, Subject):
        return template
    if isinstance(template, (list, tuple)):
        return [_build_subject(item, owner, arguments) for item in template]
    try:
        if callable(template):
            built = template(owner, arguments)
            if isinstance(built, (list, tuple)):
                return list(built)
            return built
        return _FORMATTER.vformat(str(template), (), arguments)
    except (SubjectError, KeyError, IndexError, ValueError, AttributeError):
        return _INVALID_SUBJECT


def authorize(
    resource: str = "org",
    action: str = "access",
    *,
    portfolio_param: str = "portfolio",
    org_param: str = "org",
    tool_id_param: str = "tool_id",
    extension_id_param: str | None = None,
    subject: Any = None,
    return_status: bool = False,
    governed: Any = None,
    scope_param: str | None = None,
) -> Callable:
    """
    Authorize the current user before entering a controller method.

    Resolves portfolio/org/(extension id) from the bound method arguments and
    delegates to ``self.AUC.authorize(...)``. On deny, returns the auth
    response dict (or ``(dict, status)`` when ``return_status=True``).

    ``governed`` is ``(action, subject)`` for portfolios under the policy
    access model. Legacy portfolios ignore it. The subject is built only
    when that model applies.

    ``scope_param`` names a dict argument that carries portfolio and org.
    """

    def decorator(fn: Callable) -> Callable:
        sig = inspect.signature(fn)

        @functools.wraps(fn)
        def wrapper(self, *args: Any, **kwargs: Any):
            try:
                bound = sig.bind(self, *args, **kwargs)
                bound.apply_defaults()
            except TypeError:
                # Let the original method raise its own TypeError for bad calls.
                return fn(self, *args, **kwargs)

            arguments = bound.arguments
            source = arguments
            if scope_param is not None:
                source = arguments.get(scope_param)
                if not isinstance(source, dict):
                    source = {}
            portfolio = source.get(portfolio_param)
            org = source.get(org_param)
            tool_id = arguments.get(extension_id_param or tool_id_param)
            subjects = _build_subject(subject, self, arguments)

            auc = getattr(self, "AUC", None)
            if auc is None or not hasattr(auc, "authorize"):
                denied = {
                    "success": False,
                    "message": "Authorization controller not configured",
                    "status": 500,
                    "roles": [],
                }
                if return_status:
                    return denied, 500
                return denied

            extra = {} if subjects is None else {"subject": subjects}
            if governed is not None and getattr(auc, "supports_policy_access", False) is True:
                extra["governed"] = (
                    governed[0],
                    lambda: _build_subject(governed[1], self, arguments),
                )
            result = auc.authorize(
                portfolio,
                org,
                resource=resource,
                action=action,
                tool_id=tool_id,
                **extra,
            )
            if not result.get("success"):
                self._auth_context = result
                if return_status:
                    return result, result.get("status", 403)
                return result

            self._auth_context = result
            payload = arguments.get("payload")
            if isinstance(payload, dict):
                attach_auth_roles_to_payload(payload, result.get("roles") or [])

            return fn(self, *args, **kwargs)

        return wrapper

    return decorator
