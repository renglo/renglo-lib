"""Find the schema that a portfolio's documents follow.

Under the policy access model a portfolio reads only the schemas stored under
its own id, and every one of them belongs to ``_app``. Legacy portfolios keep
reading the shared ``irma`` handle.
"""

from __future__ import annotations

from renglo.auth.actions import APP_COORDINATE
from renglo.blueprint import lifecycle

LEGACY_HANDLE = "irma"


def effective_version(versions):
    """The version documents are written against.

    The latest published version wins over an open draft. A schema that was
    never published uses its draft.
    """
    versions = [item for item in versions or [] if isinstance(item, dict)]
    chosen = lifecycle.published(versions) or lifecycle.draft(versions)
    if chosen is None and versions:
        chosen = max(versions, key=lambda item: lifecycle.version_order(item.get("version")))
    return chosen


def app_schema(blueprints, portfolio, name):
    """The schema stored under ``portfolio``, or None. Raises on a storage failure."""
    listed = blueprints.list_blueprint_versions(str(portfolio), str(name))
    if not isinstance(listed, dict) or listed.get("success") is False:
        raise RuntimeError((listed or {}).get("message") or "Schemas could not be listed")
    return effective_version(listed.get("items"))


def collection_namespace(blueprints, portfolio, name):
    """The namespace of a collection under the policy access model.

    A name that an installed extension ships, and that the portfolio has not
    defined itself, stays with that extension. This keeps data left from
    before a migration out of ``_app``.
    """
    from renglo.blueprint.extension_blueprints import blueprint_extensions

    owners = sorted(blueprint_extensions(name))
    if owners and app_schema(blueprints, portfolio, name) is None:
        return owners[0]
    return APP_COORDINATE
