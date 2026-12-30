"""Steps that edit an ontology and record how a document moves forward.

Each step names one change. Applying a list to a copy of the ontology either
returns that copy or a message. The caller's ontology is left as it was.

Everything is addressed by its own name, never by position: a node type by
``type``, a domain by ``id``, a relationship type by ``label``, a class or an
edge taxonomy by ``id``, and a rule by its source, relationship, and target.
``name``, ``version``, ``status``, and ``origin`` belong to the server and are
not steps.

A removal cascades only where nothing else is left to decide: a removed node
type leaves its domain. Any other reference that is left dangling is refused
when the result is checked after the last step.
"""

from __future__ import annotations

import copy

from renglo.blueprint.ontology_format import ontology_errors
from renglo.blueprint.step_common import dict_at, find_by, list_at, run_steps, text_id


_ROOT = {"description"}
_POLICY = {"description", "derivation"}
_NODE = {"semantic", "parent_type", "abstract", "description", "examples"}
_DOMAIN = {"label", "semantic", "root_type"}
_RELATIONSHIP = {
    "semantic",
    "reverse_label",
    "reverse_semantic",
    "description",
    "edge_taxonomy",
    "relationship_class",
}
_CLASS = {"description"}
_TAXONOMY = {"description", "default_weight"}


def apply_steps(ontology, steps):
    """Return the edited ontology, or a message when a step cannot be applied."""
    return run_steps(ontology, steps, _OPERATIONS, ontology_errors)


def _adder(section, id_key, param, noun):
    def add(document, step, where):
        item = step.get(param)
        if not isinstance(item, dict):
            return f"{where}.{param} must be an object"
        name = item.get(id_key)
        message = text_id(f"{where}.{param}", id_key, name)
        if message:
            return message
        items = list_at(document, section)
        if find_by(items, id_key, name) is not None:
            return f'{where} {noun} "{name}" already exists'
        items.append(copy.deepcopy(item))
        return None

    return add


def _remover(section, id_key, noun):
    def remove(document, step, where):
        name = step.get(id_key)
        items = list_at(document, section)
        slot = find_by(items, id_key, name)
        if slot is None:
            return f'{where} {noun} "{name}" was not found'
        items.pop(slot)
        return None

    return remove


def _setter(section, id_key, noun, allowed):
    def change(document, step, where):
        key = step.get("key")
        if key not in allowed:
            return f'{where} cannot set {noun} "{key}"'
        name = step.get(id_key)
        items = list_at(document, section)
        slot = find_by(items, id_key, name)
        if slot is None:
            return f'{where} {noun} "{name}" was not found'
        value = copy.deepcopy(step.get("value"))
        if key == "parent_type" and value is None:
            items[slot].pop(key, None)
        else:
            items[slot][key] = value
        return None

    return change


def _set(document, step, where):
    key = step.get("key")
    if key not in _ROOT:
        return f'{where} cannot set "{key}"'
    document[key] = copy.deepcopy(step.get("value"))
    return None


def _set_policy(document, step, where):
    key = step.get("key")
    if key not in _POLICY:
        return f'{where} cannot set policy "{key}"'
    dict_at(document, "classification_policy")[key] = copy.deepcopy(step.get("value"))
    return None


def _remove_node_type(document, step, where):
    name = step.get("type")
    nodes = list_at(document, "node_types")
    slot = find_by(nodes, "type", name)
    if slot is None:
        return f'{where} node type "{name}" was not found'
    nodes.pop(slot)
    for domain in list_at(document, "functional_domains"):
        if isinstance(domain, dict) and isinstance(domain.get("types"), list):
            domain["types"] = [item for item in domain["types"] if item != name]
    return None


def _rename_node_type(document, step, where):
    source = step.get("from")
    target = step.get("to")
    if source == target:
        return f'{where} renames "{source}" to the same name'
    nodes = list_at(document, "node_types")
    slot = find_by(nodes, "type", source)
    if slot is None:
        return f'{where} node type "{source}" was not found'
    if find_by(nodes, "type", target) is not None:
        return f'{where} node type "{target}" already exists'
    nodes[slot]["type"] = target
    for node in nodes:
        if isinstance(node, dict) and node.get("parent_type") == source:
            node["parent_type"] = target
    for domain in list_at(document, "functional_domains"):
        if not isinstance(domain, dict):
            continue
        if domain.get("root_type") == source:
            domain["root_type"] = target
        if isinstance(domain.get("types"), list):
            domain["types"] = [target if item == source else item for item in domain["types"]]
    for rule in list_at(document, "rules"):
        if not isinstance(rule, dict):
            continue
        if rule.get("source_type") == source:
            rule["source_type"] = target
        if rule.get("target_type") == source:
            rule["target_type"] = target
    return None


def _domain_types(document, step, where):
    """The ``types`` list of the domain named in ``domain``, or a message."""
    name = step.get("domain")
    domains = list_at(document, "functional_domains")
    slot = find_by(domains, "id", name)
    if slot is None:
        return None, f'{where} domain "{name}" was not found'
    return list_at(domains[slot], "types"), None


def _add_to_domain(document, step, where):
    types, message = _domain_types(document, step, where)
    if message:
        return message
    name = step.get("type")
    message = text_id(where, "type", name)
    if message:
        return message
    if name in types:
        return f'{where} domain "{step.get("domain")}" already lists "{name}"'
    types.append(name)
    return None


def _remove_from_domain(document, step, where):
    types, message = _domain_types(document, step, where)
    if message:
        return message
    name = step.get("type")
    if name not in types:
        return f'{where} domain "{step.get("domain")}" does not list "{name}"'
    types.remove(name)
    return None


def _rename_relationship_type(document, step, where):
    source = step.get("from")
    target = step.get("to")
    if source == target:
        return f'{where} renames "{source}" to the same name'
    relationships = list_at(document, "relationship_types")
    slot = find_by(relationships, "label", source)
    if slot is None:
        return f'{where} relationship type "{source}" was not found'
    if find_by(relationships, "label", target) is not None:
        return f'{where} relationship type "{target}" already exists'
    relationships[slot]["label"] = target
    for item in relationships:
        if isinstance(item, dict) and item.get("reverse_label") == source:
            item["reverse_label"] = target
    for rule in list_at(document, "rules"):
        if isinstance(rule, dict) and rule.get("relationship") == source:
            rule["relationship"] = target
    for item in list_at(document, "canonical_alignment"):
        if not isinstance(item, dict):
            continue
        if item.get("label") == source:
            item["label"] = target
        if item.get("canonical_label") == source:
            item["canonical_label"] = target
    return None


def _rule(step):
    return {
        "source_type": step.get("source_type"),
        "relationship": step.get("relationship"),
        "target_type": step.get("target_type"),
    }


def _add_rule(document, step, where):
    rule = _rule(step)
    for key, value in rule.items():
        message = text_id(where, key, value)
        if message:
            return message
    rules = list_at(document, "rules")
    if rule in rules:
        return f'{where} rule {rule["source_type"]} {rule["relationship"]} {rule["target_type"]} already exists'
    rules.append(rule)
    return None


def _remove_rule(document, step, where):
    rule = _rule(step)
    rules = list_at(document, "rules")
    if rule not in rules:
        return f'{where} rule {rule["source_type"]} {rule["relationship"]} {rule["target_type"]} was not found'
    rules.remove(rule)
    return None


def _set_alignment(document, step, where):
    item = {"label": step.get("label"), "canonical_label": step.get("canonical_label")}
    if "notes" in step:
        item["notes"] = step.get("notes")
    alignments = list_at(document, "canonical_alignment")
    slot = find_by(alignments, "label", item["label"])
    if slot is None:
        alignments.append(item)
    else:
        alignments[slot] = item
    return None


def _add_dictionary(document, step, where):
    dictionary_id = step.get("id")
    message = text_id(where, "dictionary id", dictionary_id)
    if message:
        return message
    listed = list_at(document, "dictionaries")
    if dictionary_id in listed:
        return f'{where} dictionary "{dictionary_id}" is already on this ontology'
    listed.append(dictionary_id)
    return None


def _remove_dictionary(document, step, where):
    dictionary_id = step.get("id")
    message = text_id(where, "dictionary id", dictionary_id)
    if message:
        return message
    listed = list_at(document, "dictionaries")
    if dictionary_id not in listed:
        return f'{where} dictionary "{dictionary_id}" is not on this ontology'
    listed.remove(dictionary_id)
    return None


_OPERATIONS = {
    "set": ({"key", "value"}, ("key", "value"), _set),
    "setPolicy": ({"key", "value"}, ("key", "value"), _set_policy),
    "addNodeType": ({"node"}, ("node",), _adder("node_types", "type", "node", "node type")),
    "removeNodeType": ({"type"}, ("type",), _remove_node_type),
    "renameNodeType": ({"from", "to"}, ("from", "to"), _rename_node_type),
    "setNodeType": (
        {"type", "key", "value"},
        ("type", "key", "value"),
        _setter("node_types", "type", "node type", _NODE),
    ),
    "addDomain": ({"domain"}, ("domain",), _adder("functional_domains", "id", "domain", "domain")),
    "removeDomain": ({"id"}, ("id",), _remover("functional_domains", "id", "domain")),
    "setDomain": (
        {"id", "key", "value"},
        ("id", "key", "value"),
        _setter("functional_domains", "id", "domain", _DOMAIN),
    ),
    "addToDomain": ({"domain", "type"}, ("domain", "type"), _add_to_domain),
    "removeFromDomain": ({"domain", "type"}, ("domain", "type"), _remove_from_domain),
    "addRelationshipType": (
        {"relationship"},
        ("relationship",),
        _adder("relationship_types", "label", "relationship", "relationship type"),
    ),
    "removeRelationshipType": (
        {"label"},
        ("label",),
        _remover("relationship_types", "label", "relationship type"),
    ),
    "renameRelationshipType": ({"from", "to"}, ("from", "to"), _rename_relationship_type),
    "setRelationshipType": (
        {"label", "key", "value"},
        ("label", "key", "value"),
        _setter("relationship_types", "label", "relationship type", _RELATIONSHIP),
    ),
    "addRelationshipClass": (
        {"class"},
        ("class",),
        _adder("relationship_classes", "id", "class", "relationship class"),
    ),
    "removeRelationshipClass": (
        {"id"},
        ("id",),
        _remover("relationship_classes", "id", "relationship class"),
    ),
    "setRelationshipClass": (
        {"id", "key", "value"},
        ("id", "key", "value"),
        _setter("relationship_classes", "id", "relationship class", _CLASS),
    ),
    "addEdgeTaxonomy": (
        {"taxonomy"},
        ("taxonomy",),
        _adder("edge_taxonomies", "id", "taxonomy", "edge taxonomy"),
    ),
    "removeEdgeTaxonomy": ({"id"}, ("id",), _remover("edge_taxonomies", "id", "edge taxonomy")),
    "setEdgeTaxonomy": (
        {"id", "key", "value"},
        ("id", "key", "value"),
        _setter("edge_taxonomies", "id", "edge taxonomy", _TAXONOMY),
    ),
    "addRule": (
        {"source_type", "relationship", "target_type"},
        ("source_type", "relationship", "target_type"),
        _add_rule,
    ),
    "removeRule": (
        {"source_type", "relationship", "target_type"},
        ("source_type", "relationship", "target_type"),
        _remove_rule,
    ),
    "setAlignment": (
        {"label", "canonical_label", "notes"},
        ("label", "canonical_label"),
        _set_alignment,
    ),
    "removeAlignment": ({"label"}, ("label",), _remover("canonical_alignment", "label", "alignment")),
    "addDictionary": ({"id"}, ("id",), _add_dictionary),
    "removeDictionary": ({"id"}, ("id",), _remove_dictionary),
}
