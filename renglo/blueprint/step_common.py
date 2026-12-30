"""How a list of steps is run against a document, for any document type.

Each document type declares its operations as a table:
``{op: (allowed keys, required keys, handler)}``. A handler edits the copy in
place and returns None, or a message when the step cannot be applied. The
steps run in order against a copy, and the result has to be a valid document.
The caller's document is left as it was.
"""

from __future__ import annotations

import copy


def run_steps(document, steps, operations, validate):
    """Return the edited copy, or ``(None, message)`` for the first problem."""
    if not isinstance(steps, list):
        return None, "steps must be a list"
    edited = copy.deepcopy(document or {})
    for index, step in enumerate(steps):
        message = _run_one(edited, step, index, operations)
        if message:
            return None, message
    invalid = validate(edited)
    if invalid:
        return None, invalid
    return edited, None


def _run_one(document, step, index, operations):
    where = f"steps[{index}]"
    if not isinstance(step, dict):
        return f"{where} must be an object"
    op = step.get("op")
    if op not in operations:
        shown = op if isinstance(op, str) else ""
        return f'{where} has unknown op "{shown}"' if shown else f"{where} needs an op"
    allowed, required, handler = operations[op]
    allowed = set(allowed) | {"op"}
    for key in step:
        if key not in allowed:
            return f'{where} has unknown property "{key}"'
    for key in required:
        if key not in step:
            return f"{where} needs {key}"
    return handler(document, step, where)


def find_by(items, key, value):
    """Position of the object whose ``key`` is ``value``, or None."""
    for index, item in enumerate(items):
        if isinstance(item, dict) and item.get(key) == value:
            return index
    return None


def list_at(document, key):
    """The list under ``key``. A missing or wrong value becomes a new empty list."""
    value = document.get(key)
    if not isinstance(value, list):
        value = []
        document[key] = value
    return value


def dict_at(document, key):
    value = document.get(key)
    if not isinstance(value, dict):
        value = {}
        document[key] = value
    return value


def text_id(where, label, value):
    """A message when ``value`` is not a non-blank string, else None."""
    if not isinstance(value, str) or not value.strip():
        return f"{where} {label} is required"
    return None
