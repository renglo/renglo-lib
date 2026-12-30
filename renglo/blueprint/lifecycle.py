"""Drafts and published versions, shared by schemas, ontologies, and dictionaries.

The first write is ``0.0.0+draft.0``. Each later edit is a new snapshot,
``{base}+draft.N``, and the earlier snapshot stays. Publishing assigns the
next semantic version and does not open another draft. The next edit starts
at ``{version}+draft.1``.

A document still stamped ``x.y.z`` is the neutral unpublished version from an
older release: the next edit is ``0.0.0+draft.1``. If that row was changed
after a release, it is the open draft and the next edit is
``{release}+draft.1``.

Every function here takes the list of stored versions of one document and
returns plain data. Reading and writing stays with the caller.
"""

from __future__ import annotations

import copy

from renglo.blueprint.semver import next_version, parse_version


UNPUBLISHED = "0.0.0"
DRAFT_MARK = "+draft."
PLACEHOLDER = "x.y.z"

LOCKED = {"version", "status", "origin", "handle", "irn", "name", "_id", "added", "modified"}


def draft_version(base, number):
    return f"{base}{DRAFT_MARK}{number}"


def first_version():
    """The version of a document that was just created."""
    return draft_version(UNPUBLISHED, 0)


def parse_draft(version, base):
    prefix = f"{base}{DRAFT_MARK}"
    text = str(version or "")
    if not text.startswith(prefix):
        return None
    tail = text[len(prefix):]
    if not tail.isdigit():
        return None
    return int(tail)


def published(versions):
    """The highest published semantic version, or None."""
    ranked = []
    for item in versions:
        number = parse_version(item.get("version"))
        if number is None:
            continue
        ranked.append((number, item))
    if not ranked:
        return None
    ranked.sort(key=lambda pair: pair[0])
    return ranked[-1][1]


def draft_base(versions):
    release = published(versions)
    if release is None:
        return UNPUBLISHED
    return str(release.get("version") or UNPUBLISHED)


def _placeholder(versions):
    """An ``x.y.z`` draft. With no release, it is the neutral ``0.0.0`` document."""
    found = [
        item for item in versions
        if str(item.get("version") or "") == PLACEHOLDER
        and (item.get("status") or "draft") == "draft"
    ]
    if not found:
        return None
    return found[-1]


def _snapshot_drafts(versions):
    return [
        item for item in versions
        if DRAFT_MARK in str(item.get("version") or "")
    ]


def _edited_after(item, other):
    """True when ``item`` was saved after ``other``. Missing stamps are not newer."""
    left = str((item or {}).get("modified") or (item or {}).get("added") or "")
    right = str((other or {}).get("modified") or (other or {}).get("added") or "")
    return bool(left) and bool(right) and left > right


def _placeholder_is_current(versions, placeholder):
    """The placeholder is the open draft until a snapshot replaces it.

    Once a release exists, it stays open only when it was saved after that
    release and no ``+draft`` snapshot has been written yet.
    """
    if _snapshot_drafts(versions):
        return False
    release = published(versions)
    if release is None:
        return True
    return _edited_after(placeholder, release)


def draft(versions):
    """The latest snapshot of the current generation. Older generations stay stored."""
    base = draft_base(versions)
    ranked = []
    for item in versions:
        if (item.get("status") or "draft") != "draft":
            continue
        number = parse_draft(item.get("version"), base)
        if number is None:
            continue
        ranked.append((number, item))
    if ranked:
        ranked.sort(key=lambda pair: pair[0])
        return ranked[-1][1]
    placeholder = _placeholder(versions)
    if placeholder is not None and _placeholder_is_current(versions, placeholder):
        return placeholder
    return None


def current(versions):
    """The open draft, or the latest published version when no draft is open."""
    return draft(versions) or published(versions)


def placeholder_generation(versions):
    """Sort position of ``x.y.z``: the start of ``0.0.0``, or the open draft of a release."""
    release_item = published(versions)
    release = parse_version((release_item or {}).get("version")) if release_item else None
    for item in versions:
        text = str(item.get("version") or "")
        if DRAFT_MARK not in text:
            continue
        base_text, _, _tail = text.partition(DRAFT_MARK)
        parsed = parse_version(base_text) or (0, 0, 0)
        if release is None or parsed < release:
            return (0, 0, 0)
    return release or (0, 0, 0)


def next_draft_version(versions):
    """The first edit of a generation is draft.1. A created document is draft.0.

    ``x.y.z`` is not a numbered draft. The next snapshot is draft.1 of the
    neutral ``0.0.0`` base, or of the latest release when one exists.
    """
    base = draft_base(versions)
    open_draft = draft(versions)
    if open_draft is None:
        return draft_version(base, 1)
    number = parse_draft(open_draft.get("version"), base)
    if number is None:
        return draft_version(base, 1)
    return draft_version(base, number + 1)


def version_order(version, placeholder_base=(0, 0, 0)):
    text = str(version or "")
    if text == PLACEHOLDER:
        # Before draft.1 of this generation, and after that generation's release.
        return (placeholder_base, 1, 0)
    if DRAFT_MARK in text:
        base, _, tail = text.partition(DRAFT_MARK)
        parsed = parse_version(base) or (0, 0, 0)
        try:
            number = int(tail)
        except ValueError:
            number = 0
        return (parsed, 1, number)
    parsed = parse_version(text)
    if parsed:
        return (parsed, 0, 0)
    return ((999, 999, 999), 1, 0)


def version_items(versions):
    """Version and status of every stored copy, oldest first."""
    generation = placeholder_generation(versions)
    items = [
        {"version": item.get("version"), "status": item.get("status") or "draft"}
        for item in versions
    ]
    items.sort(key=lambda item: version_order(item["version"], generation))
    return items


def working_copy(skeleton, release, locked=LOCKED):
    """A draft that starts from the last published version. The next edit stores its own version.

    ``skeleton`` is a fresh envelope of the document type. Keys the server owns
    (``locked``) are not copied from the release.
    """
    body = skeleton
    for key, value in (release or {}).items():
        if key in locked:
            continue
        body[key] = copy.deepcopy(value)
    body["version"] = draft_version(UNPUBLISHED, 0)
    body["status"] = "draft"
    body["origin"] = ""
    body["transformations"] = []
    body.pop("_id", None)
    return body


def assigned_version(previous, open_draft, classify):
    """The semantic version publish gives the draft: 1.0.0 first, then from the change."""
    if previous is None:
        return "1.0.0"
    return next_version(previous.get("version"), classify(previous, open_draft))


def edited_draft(versions, open_draft, edited, steps):
    """Stamp a copy that came out of ``steps`` as the next snapshot of the draft.

    The recorded steps are the ones already on the draft plus these.
    """
    edited["version"] = next_draft_version(versions)
    edited["status"] = "draft"
    edited["origin"] = ""
    edited["transformations"] = copy.deepcopy(
        list((open_draft or {}).get("transformations") or []) + list(steps)
    )
    edited.pop("_id", None)
    return edited


def published_document(open_draft, previous):
    """The ``final`` copy of the draft. The first release records no path."""
    final = dict(open_draft)
    final["status"] = "final"
    final["origin"] = ""
    if previous is None:
        final["transformations"] = []
    final.pop("_id", None)
    return final
