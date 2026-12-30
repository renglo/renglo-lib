"""Steps that edit a dictionary and record how a document moves forward.

Each step names one change. Applying a list to a copy of the dictionary either
returns that copy or a message. The caller's dictionary is left as it was.

Terms are addressed by key, never by position. ``name``, ``id``, ``version``,
``status``, and ``origin`` belong to the server and are not steps. The result
is checked once after the last step, so two terms that reverse each other can
be set one after the other.
"""

from __future__ import annotations

import copy

from renglo.blueprint.dictionary_format import dictionary_errors
from renglo.blueprint.step_common import dict_at, list_at, run_steps


_ROOT = {"description"}

_TERM = {"label", "description", "status", "inverse"}


def apply_steps(dictionary, steps):
    """Return the edited dictionary, or a message when a step cannot be applied."""
    return run_steps(dictionary, steps, _OPERATIONS, dictionary_errors)


def _term(document, key, where):
    """The term stored under ``key``, or a message."""
    terms = dict_at(document, "terms")
    term = terms.get(key)
    if not isinstance(term, dict):
        return None, f'{where} term "{key}" was not found'
    return term, None


def _set(document, step, where):
    key = step.get("key")
    if key not in _ROOT:
        return f'{where} cannot set "{key}"'
    document[key] = copy.deepcopy(step.get("value"))
    return None


def _add_term(document, step, where):
    key = step.get("key")
    term = step.get("term")
    if not isinstance(key, str) or not key.strip():
        return f"{where}.key must be a term name"
    if not isinstance(term, dict):
        return f"{where}.term must be an object"
    terms = dict_at(document, "terms")
    if key in terms:
        return f'{where} term "{key}" already exists'
    body = copy.deepcopy(term)
    body.setdefault("id", f"{document.get('name')}.{key}")
    body.setdefault("external_mappings", [])
    body.setdefault("status", "active")
    terms[key] = body
    return None


def _remove_term(document, step, where):
    key = step.get("key")
    _term_found, message = _term(document, key, where)
    if message:
        return message
    del document["terms"][key]
    return None


def _rename_term(document, step, where):
    source = step.get("from")
    target = step.get("to")
    if source == target:
        return f'{where} renames "{source}" to the same name'
    term, message = _term(document, source, where)
    if message:
        return message
    terms = document["terms"]
    if target in terms:
        return f'{where} term "{target}" already exists'
    name = document.get("name")
    old_id = term.get("id")
    new_id = f"{name}.{target}"
    renamed = {}
    for key, item in terms.items():
        if key == source:
            body = dict(item)
            body["id"] = new_id
            renamed[target] = body
            continue
        if isinstance(item, dict) and old_id and item.get("inverse") == old_id:
            item = dict(item)
            item["inverse"] = new_id
        renamed[key] = item
    document["terms"] = renamed
    return None


def _set_term(document, step, where):
    key = step.get("key")
    field = step.get("field")
    if field not in _TERM:
        return f'{where} cannot set term "{field}"'
    term, message = _term(document, key, where)
    if message:
        return message
    term[field] = copy.deepcopy(step.get("value"))
    return None


def _add_mapping(document, step, where):
    value = step.get("value")
    if not isinstance(value, str) or not value.strip():
        return f"{where}.value must be a non-blank string"
    term, message = _term(document, step.get("term"), where)
    if message:
        return message
    mappings = list_at(term, "external_mappings")
    if value in mappings:
        return f'{where} term "{step.get("term")}" already maps "{value}"'
    mappings.append(value)
    return None


def _remove_mapping(document, step, where):
    value = step.get("value")
    term, message = _term(document, step.get("term"), where)
    if message:
        return message
    mappings = list_at(term, "external_mappings")
    if value not in mappings:
        return f'{where} term "{step.get("term")}" does not map "{value}"'
    mappings.remove(value)
    return None


_OPERATIONS = {
    "set": ({"key", "value"}, ("key", "value"), _set),
    "addTerm": ({"key", "term"}, ("key", "term"), _add_term),
    "removeTerm": ({"key"}, ("key",), _remove_term),
    "renameTerm": ({"from", "to"}, ("from", "to"), _rename_term),
    "setTerm": ({"key", "field", "value"}, ("key", "field", "value"), _set_term),
    "addMapping": ({"term", "value"}, ("term", "value"), _add_mapping),
    "removeMapping": ({"term", "value"}, ("term", "value"), _remove_mapping),
}
