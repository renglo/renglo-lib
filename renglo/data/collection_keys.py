"""Keys of the data table.

Each collection in each instance is one partition:
``irn:data:{app}:{instance}:{schema}``. The sort key is the document id.
"""

from __future__ import annotations


def collection_key(portfolio, org, ring):
    return f"irn:data:{portfolio}:{org}:{ring}"


def document_key(idx):
    return str(idx)


def parse_collection_key(portfolio_index):
    """Return ``(app, instance, schema)`` or None."""
    if not isinstance(portfolio_index, str) or not portfolio_index.startswith("irn:data:"):
        return None
    parts = portfolio_index.split(":")
    if len(parts) != 5 or not all(parts[2:]):
        return None
    return parts[2], parts[3], parts[4]


def document_location(item):
    """Return ``(app, instance, schema, id)`` from a stored item, or None."""
    if not isinstance(item, dict):
        return None
    parsed = parse_collection_key(item.get("portfolio_index"))
    doc_id = item.get("_id") or item.get("doc_index")
    if parsed and doc_id:
        return parsed[0], parsed[1], parsed[2], str(doc_id)
    portfolio = item.get("portfolio")
    org = item.get("org")
    ring = item.get("ring")
    if portfolio and org and ring and doc_id:
        return str(portfolio), str(org), str(ring), str(doc_id)
    return None
