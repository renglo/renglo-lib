"""Subjects: what a policy statement is about.

A subject names one object, or a pattern of objects, of one type. There are
two spellings.

The first segment of a subject is the extension the object belongs to. A
blueprint is addressed by two coordinates, ``{extension}/{name}``.

Org-free (what a policy document stores)::

    handler:schd/run_job
    handler:schd/*
    collection:schd/schd_jobs
    file:schd/schd_jobs/report.pdf

The portfolio and the org are not in the text. They come from the request and
from the attachment that made the policy effective in that org.

Instance IRN (what the engine builds for a request, and what a statement may
use for one specific org-bound object, such as a document)::

    irn:res:collection:{portfolio}:{org}:schd/schd_jobs
    irn:res:document:{portfolio}:{org}:schd/schd_jobs/{idx}

In an IRN pattern, ``*`` is allowed for the portfolio or the org.

Matching rules, in one place:

* The types must be equal.
* An org-free pattern matches any portfolio and org.
* An instance pattern matches only a target in that portfolio and org.
* Segments are compared one by one. ``*`` inside a segment matches any run of
  characters within that segment.
* A final segment that is exactly ``*`` matches one or more remaining
  segments. ``handler:schd/*`` matches ``handler:schd/run_job`` and
  ``handler:schd/run_job/step``, but not ``handler:schd``.
* Without a trailing ``*`` the number of segments must be equal.

Nothing here reads storage.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Optional, Tuple

from renglo.auth.actions import (
    CORE_TYPE_PATTERN,
    EXTENSION_TYPE_PATTERN,
    WILDCARD,
    ActionCatalog,
)

IRN_PREFIX = "irn:res:"
SEGMENT_PATTERN = re.compile(r"^[^\s/:]+$")


class SubjectError(ValueError):
    """A subject string is malformed."""


@dataclass(frozen=True)
class Subject:
    type: str
    path: Tuple[str, ...]
    portfolio: Optional[str] = None
    org: Optional[str] = None

    @property
    def is_instance(self) -> bool:
        return self.portfolio is not None or self.org is not None

    @property
    def is_wildcard(self) -> bool:
        return any(WILDCARD in segment for segment in self.path)

    def __str__(self) -> str:
        path = "/".join(self.path)
        if self.is_instance:
            return f"{IRN_PREFIX}{self.type}:{self.portfolio}:{self.org}:{path}"
        return f"{self.type}:{path}"

    def without_instance(self) -> "Subject":
        return Subject(self.type, self.path)


def build_subject(
    type_name: str,
    *path: str,
    portfolio: Optional[str] = None,
    org: Optional[str] = None,
) -> Subject:
    """Build a subject, checking each part. Portfolio and org go together."""
    if (portfolio is None) != (org is None):
        raise SubjectError("portfolio and org must be given together")
    _check_type_name(type_name)
    if not path:
        raise SubjectError(f"Subject of type '{type_name}' needs a path")
    segments = tuple(str(segment) for segment in path)
    for segment in segments:
        _check_segment(segment)
    if portfolio is not None:
        _check_segment(str(portfolio))
        _check_segment(str(org))
    return Subject(type_name, segments, portfolio, org)


def parse_subject(text: str) -> Subject:
    """Parse either spelling into a ``Subject``."""
    value = str(text or "").strip()
    if not value:
        raise SubjectError("Subject is empty")
    if value.startswith(IRN_PREFIX):
        return _parse_instance(value)
    if ":" not in value:
        raise SubjectError(f"Subject '{value}' must look like type:path")
    type_name, _, path_text = value.partition(":")
    return _from_parts(value, type_name, path_text, None, None)


def _parse_instance(value: str) -> Subject:
    body = value[len(IRN_PREFIX):]
    pieces = body.split(":", 3)
    if len(pieces) != 4:
        raise SubjectError(f"Subject '{value}' must look like {IRN_PREFIX}type:portfolio:org:path")
    type_name, portfolio, org, path_text = pieces
    return _from_parts(value, type_name, path_text, portfolio, org)


def _from_parts(
    value: str,
    type_name: str,
    path_text: str,
    portfolio: Optional[str],
    org: Optional[str],
) -> Subject:
    try:
        return build_subject(
            type_name,
            *path_text.split("/"),
            portfolio=portfolio,
            org=org,
        )
    except SubjectError as exc:
        raise SubjectError(f"Subject '{value}' is invalid: {exc}") from None


def _check_type_name(type_name: str) -> None:
    if not (CORE_TYPE_PATTERN.match(type_name) or EXTENSION_TYPE_PATTERN.match(type_name)):
        raise SubjectError(f"invalid type '{type_name}'")


def _check_segment(segment: str) -> None:
    if not SEGMENT_PATTERN.match(segment):
        raise SubjectError(f"invalid path segment '{segment}'")


def check_shape(subject: Subject, catalog: ActionCatalog) -> Optional[str]:
    """Return a problem when the path does not fit the type, or None.

    A pattern ending in ``*`` may stop short of the full path. A concrete
    subject must have exactly the declared segments, or more when the type is
    open ended.
    """
    object_type = catalog.get(subject.type)
    if object_type is None:
        return f"Unknown object type '{subject.type}'"
    wanted = len(object_type.path)
    have = len(subject.path)
    trailing_star = subject.path[-1] == WILDCARD
    if trailing_star:
        if have > wanted and not object_type.open_ended:
            return _shape_message(subject, object_type.path)
        return None
    if have < wanted:
        return _shape_message(subject, object_type.path)
    if have > wanted and not object_type.open_ended:
        return _shape_message(subject, object_type.path)
    return None


def _shape_message(subject: Subject, path: Tuple[str, ...]) -> str:
    expected = "/".join("{" + name + "}" for name in path)
    return f"Subject '{subject}' should look like {subject.type}:{expected}"


def segment_matches(pattern: str, value: str) -> bool:
    if WILDCARD not in pattern:
        return pattern == value
    regex = "^" + ".*".join(re.escape(piece) for piece in pattern.split(WILDCARD)) + "$"
    return re.match(regex, value) is not None


def _scope_matches(pattern: Optional[str], value: Optional[str]) -> bool:
    if pattern == WILDCARD:
        return value is not None
    return pattern == value


def subject_matches(pattern: Subject, target: Subject) -> bool:
    """True when the granted ``pattern`` covers the requested ``target``."""
    if pattern.type != target.type:
        return False
    if pattern.is_instance:
        if not target.is_instance:
            return False
        if not _scope_matches(pattern.portfolio, target.portfolio):
            return False
        if not _scope_matches(pattern.org, target.org):
            return False

    pattern_path = pattern.path
    target_path = target.path
    last = len(pattern_path) - 1
    for index, segment in enumerate(pattern_path):
        if index == last and segment == WILDCARD:
            return len(target_path) > index
        if index >= len(target_path):
            return False
        if not segment_matches(segment, target_path[index]):
            return False
    return len(target_path) == len(pattern_path)
