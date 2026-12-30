"""Steps that edit a blueprint and record how a document moves forward.

Each step names one change. Applying a list to a copy of the schema either
returns that copy or a message. The caller's schema is left as it was.
"""

from __future__ import annotations

import copy

from renglo.blueprint.schema_format import schema_errors
from renglo.blueprint.step_common import run_steps


_ROOT = {
    "label",
    "description",
    "public",
    "singleton",
    "license",
    "blueprint_origin",
    "uri",
}

_FIELD = {
    "label",
    "type",
    "widget",
    "cardinality",
    "layer",
    "required",
    "default",
    "hint",
    "multilingual",
    "order",
    "semantic",
    "source",
    "search",
    "options",
    "index",
}

_INDEXES = {"path", "time", "geo"}


def apply_steps(schema, steps):
    """Return the edited schema, or a message when a step cannot be applied."""
    return run_steps(schema, steps, _OPERATIONS, schema_errors)


def _set(document, step, where):
    key = step.get("key")
    if key not in _ROOT:
        return f'{where} cannot set "{key}"'
    document[key] = copy.deepcopy(step.get("value"))
    return None


def _add_field(document, step, where):
    field = step.get("field")
    if not isinstance(field, dict):
        return f"{where}.field must be an object"
    name = field.get("name")
    fields = _fields(document)
    if _find(fields, name) is not None:
        return f'{where} field "{name}" already exists'
    after = step.get("after")
    if "after" in step:
        slot = _find(fields, after)
        if slot is None:
            return f'{where} field "{after}" was not found'
        fields.insert(slot + 1, copy.deepcopy(field))
        return None
    fields.append(copy.deepcopy(field))
    return None


def _remove_field(document, step, where):
    name = step.get("name")
    fields = _fields(document)
    slot = _find(fields, name)
    if slot is None:
        return f'{where} field "{name}" was not found'
    fields.pop(slot)
    _drop_index_name(document, name)
    return None


def _rename_field(document, step, where):
    source = step.get("from")
    target = step.get("to")
    if source == target:
        return f'{where} renames "{source}" to the same name'
    fields = _fields(document)
    slot = _find(fields, source)
    if slot is None:
        return f'{where} field "{source}" was not found'
    if _find(fields, target) is not None:
        return f'{where} field "{target}" already exists'
    fields[slot]["name"] = target
    _rewrite_index_name(document, source, target)
    return None


def _set_field(document, step, where):
    key = step.get("key")
    if key not in _FIELD:
        return f'{where} cannot set field "{key}"'
    name = step.get("name")
    fields = _fields(document)
    slot = _find(fields, name)
    if slot is None:
        return f'{where} field "{name}" was not found'
    value = copy.deepcopy(step.get("value"))
    if key == "index" and value in (None, ""):
        fields[slot].pop("index", None)
        return None
    fields[slot][key] = value
    return None


def _move_field(document, step, where):
    name = step.get("name")
    fields = _fields(document)
    slot = _find(fields, name)
    if slot is None:
        return f'{where} field "{name}" was not found'
    if "after" not in step:
        field = fields.pop(slot)
        fields.insert(0, field)
        return None
    after = step.get("after")
    if after == name:
        return f"{where} cannot place a field after itself"
    dest = _find(fields, after)
    if dest is None:
        return f'{where} field "{after}" was not found'
    field = fields.pop(slot)
    dest = _find(fields, after)
    fields.insert(dest + 1, field)
    return None


def _add_dictionary(document, step, where):
    dictionary_id = step.get("id")
    if not isinstance(dictionary_id, str) or not dictionary_id.strip():
        return f"{where} dictionary id is required"
    listed = document.get("dictionaries")
    if not isinstance(listed, list):
        listed = []
        document["dictionaries"] = listed
    listed.append(dictionary_id)
    return None


def _remove_dictionary(document, step, where):
    dictionary_id = step.get("id")
    if not isinstance(dictionary_id, str) or not dictionary_id.strip():
        return f"{where} dictionary id is required"
    listed = document.get("dictionaries")
    if not isinstance(listed, list) or dictionary_id not in listed:
        return f'{where} dictionary "{dictionary_id}" is not on this schema'
    listed.remove(dictionary_id)
    return None


def _set_index(document, step, where):
    kind = step.get("kind")
    if kind not in _INDEXES:
        return f'{where} index must be "path", "time", or "geo"'
    names = step.get("fields")
    if not isinstance(names, list) or not all(isinstance(item, str) for item in names):
        return f"{where}.fields must be a list of field names"
    indexes = document.get("indexes")
    if not isinstance(indexes, dict):
        indexes = {}
        document["indexes"] = indexes
    if names:
        indexes[kind] = list(names)
        return None
    indexes.pop(kind, None)
    if not indexes:
        document.pop("indexes", None)
    return None


def _fields(document):
    fields = document.get("fields")
    if not isinstance(fields, list):
        fields = []
        document["fields"] = fields
    return fields


def _find(fields, name):
    for index, field in enumerate(fields):
        if isinstance(field, dict) and field.get("name") == name:
            return index
    return None


def _rewrite_index_name(document, source, target):
    indexes = document.get("indexes")
    if not isinstance(indexes, dict):
        return
    for kind, names in indexes.items():
        if isinstance(names, list):
            indexes[kind] = [target if item == source else item for item in names]


def _drop_index_name(document, name):
    indexes = document.get("indexes")
    if not isinstance(indexes, dict):
        return
    for kind in list(indexes):
        names = indexes.get(kind)
        if not isinstance(names, list):
            continue
        indexes[kind] = [item for item in names if item != name]
        if not indexes[kind]:
            del indexes[kind]
    if not indexes:
        document.pop("indexes", None)


_OPERATIONS = {
    "set": ({"key", "value"}, ("key", "value"), _set),
    "addField": ({"field", "after"}, ("field",), _add_field),
    "removeField": ({"name"}, ("name",), _remove_field),
    "renameField": ({"from", "to"}, ("from", "to"), _rename_field),
    "setField": ({"name", "key", "value"}, ("name", "key", "value"), _set_field),
    "moveField": ({"name", "after"}, ("name",), _move_field),
    "addDictionary": ({"id"}, ("id",), _add_dictionary),
    "removeDictionary": ({"id"}, ("id",), _remove_dictionary),
    "setIndex": ({"kind", "fields"}, ("kind", "fields"), _set_index),
}
