"""Which field each index slot holds, and the key written for a document.

A schema assigns a field to a slot ``a`` to ``e``. The old ``indexes`` object
is read as that assignment: one path or geo field becomes slot ``a``, and a
time-only index stores the creation timestamp in slot ``a``.
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal


SLOTS = ("a", "b", "c", "d", "e")
SLOT_ATTRS = tuple(f"index_{slot}" for slot in SLOTS)
TIME_FIELD = ""
KEY_LIMIT = 1024


def slot_attr(slot):
    return f"index_{slot}"


def _names(value):
    if isinstance(value, str) and value.strip():
        return [value.strip()]
    if isinstance(value, list):
        return [str(item).strip() for item in value if str(item).strip()]
    return []


def _fields(blueprint):
    fields = (blueprint or {}).get("fields") or []
    return [field for field in fields if isinstance(field, dict) and field.get("name")]


def declared_slots(blueprint):
    """Field name to slot, from ``index`` on each field. Empty when none declare one."""
    found = {}
    for field in _fields(blueprint):
        slot = field.get("index")
        if isinstance(slot, str) and slot.strip():
            found[str(field["name"])] = slot.strip()
    return found


def slot_mapping(blueprint):
    """Return ``(mapping, error)``.

    ``mapping`` is slot to field name. A time-only legacy index maps slot ``a``
    to ``TIME_FIELD``. ``error`` is set when the old shape cannot be converted.
    """
    declared = declared_slots(blueprint)
    if declared:
        mapping = {}
        for name, slot in declared.items():
            mapping[slot] = name
        return mapping, None
    indexes = (blueprint or {}).get("indexes")
    if not isinstance(indexes, dict) or not indexes:
        return {}, None
    path = _names(indexes.get("path"))
    geo = _names(indexes.get("geo"))
    time_fields = _names(indexes.get("time"))
    if len(path) > 1:
        return {}, "path index lists more than one field"
    if len(geo) > 1 and not path:
        return {}, "geo index lists more than one field"
    if path:
        return {"a": path[0]}, None
    if geo:
        return {"a": geo[0]}, None
    if time_fields:
        return {"a": TIME_FIELD}, None
    return {}, None


def indexed_fields(blueprint):
    """``[{field, slot}]`` for the latest mapping. Time-only lists no field."""
    mapping, error = slot_mapping(blueprint)
    if error:
        return []
    listed = []
    for slot in SLOTS:
        name = mapping.get(slot)
        if name:
            listed.append({"field": name, "slot": slot})
    return listed


def mapping_signature(blueprint):
    mapping, error = slot_mapping(blueprint)
    if error:
        return (("!", error),)
    return tuple((slot, mapping[slot]) for slot in SLOTS if slot in mapping)


def field_for_slot(blueprint, slot):
    mapping, error = slot_mapping(blueprint)
    if error:
        return None
    return mapping.get(slot)


def slot_for_field(blueprint, name):
    mapping, error = slot_mapping(blueprint)
    if error or not name:
        return None
    for slot, field in mapping.items():
        if field == name:
            return slot
    return None


def _reference_id(value):
    if not isinstance(value, dict):
        return None
    for key in ("value", "_id", "id"):
        found = value.get(key)
        if found not in (None, ""):
            return found
    return None


def index_text(value):
    """The string stored in a slot, or None when the document stays out of it."""
    if value is None or value is False:
        if value is False:
            return "false"
        return None
    if value is True:
        return "true"
    if isinstance(value, dict):
        extracted = _reference_id(value)
        if extracted is None:
            return None
        value = extracted
    if isinstance(value, (list, tuple)):
        return None
    if isinstance(value, Decimal):
        text = format(value, "f")
    else:
        text = str(value).strip()
    if not text:
        return None
    if len(text.encode("utf-8")) > KEY_LIMIT:
        return None
    return text


def _creation_stamp(item):
    added = (item or {}).get("added")
    if isinstance(added, str) and added.strip():
        try:
            return str(int(datetime.fromisoformat(added).timestamp()))
        except ValueError:
            pass
    return str(int(datetime.now().timestamp()))


def slot_keys(blueprint, attributes, item=None, stored=None):
    """Slot attribute to key, or None when that slot should be absent.

    A time-only slot keeps the stored timestamp when one is already there.
    """
    mapping, error = slot_mapping(blueprint)
    keys = {slot_attr(slot): None for slot in SLOTS}
    if error:
        return keys
    attributes = attributes or {}
    stored = stored or {}
    for slot, name in mapping.items():
        attr = slot_attr(slot)
        if name == TIME_FIELD:
            previous = stored.get(attr) or stored.get("path_index")
            keys[attr] = str(previous) if previous else _creation_stamp(item)
            continue
        keys[attr] = index_text(attributes.get(name))
    return keys


def same_slot(previous, current, slot):
    """True when both versions assign the same field to this slot."""
    return field_for_slot(previous, slot) == field_for_slot(current, slot)
