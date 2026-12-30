"""The domain of an extension: the objects it is allowed to grant on.

An extension ships policy templates, but it may only grant on what it owns.
This module answers the one question the boundary rests on: *does this
subject belong to this extension?*

Every core object type is scoped to an extension. The first segment of its
subject is the extension the object belongs to::

    handler:schd/run_job             the handler run_job of schd
    collection:schd/schd_jobs        the blueprint schd_jobs, which lives in schd
    job:schd/j1                      a job that schd created
    rule:schd/nightly                a rule that schd created
    graph:schd/follows               an edge type that schd created

An object belongs to the extension that created it. A blueprint has two
coordinates: the extension it comes from (its ``extension`` field), and its
name. Its ``handle`` field is legacy and is never read here.

So an extension owns:

* every subject of a core type whose first segment is its handle. That is the
  platform's own functionality (handlers, collections, jobs, rules, graph,
  vectors and the rest), used on the extension's own objects only.
* its own object types: any type named ``{handle}.{name}``.

An extension owns nothing whose first segment is another handle, or the
reserved ``_platform`` coordinate, which stands for objects no extension owns.
Only an owner or maintainer can grant on those.

Two checks use the domain, and they are deliberately different:

``contains(subject)``
    Exact. For a concrete subject, as built from a request. The engine uses
    it to clamp a statement that came from an extension template, so a bad
    document in storage still cannot reach outside the extension. It looks at
    the first segment only. The namespace is what the extension owns, so a
    blueprint or handler removed later never becomes somebody else's.

``pattern_problem(pattern)``
    Lint. For a pattern written in a template, at publish and instantiation
    time. It applies the same rule, and in addition checks the blueprint
    position: a name must be one the extension ships, a wildcard must match at
    least one of them. This catches typos. The exact clamp above is what makes
    a pattern safe at run time.

Nothing here imports storage.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Optional

from renglo.auth.actions import (
    BLUEPRINT_SEGMENT,
    DOMAIN_EXTENSION,
    EXTENSION_TYPE_PATTERN,
    WILDCARD,
    ActionCatalog,
    ObjectType,
    core_catalog,
)
from renglo.auth.subjects import Subject, segment_matches

HANDLE_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")


class DomainError(ValueError):
    """The extension's files could not be read into a domain."""


@dataclass(frozen=True)
class ExtensionDomain:
    handle: str
    handlers: frozenset = frozenset()
    # None means the blueprints are not known, so the publish-time lint skips them.
    blueprints: Optional[frozenset] = frozenset()

    def __post_init__(self) -> None:
        if not HANDLE_PATTERN.match(self.handle or ""):
            raise DomainError(f"Extension handle '{self.handle}' is invalid")

    def owns_type(self, type_name: str) -> bool:
        return type_name.startswith(f"{self.handle}.") and bool(
            EXTENSION_TYPE_PATTERN.match(type_name)
        )

    def contains(self, subject: Subject, catalog: Optional[ActionCatalog] = None) -> bool:
        """True when a concrete subject belongs to this extension."""
        if self.owns_type(subject.type):
            return True
        catalog = catalog or core_catalog()
        object_type = catalog.get(subject.type)
        if object_type is None or object_type.domain != DOMAIN_EXTENSION:
            return False
        return subject.path[0] == self.handle

    def pattern_problem(
        self,
        pattern: Subject,
        catalog: Optional[ActionCatalog] = None,
    ) -> Optional[str]:
        """Return why a template pattern reaches outside this extension, or None."""
        catalog = catalog or core_catalog()
        if self.owns_type(pattern.type):
            return None
        object_type = catalog.get(pattern.type)
        if object_type is None:
            return f"Unknown object type '{pattern.type}'"
        if object_type.domain != DOMAIN_EXTENSION:
            return f"Type '{pattern.type}' belongs to another extension"
        if pattern.path[0] != self.handle:
            return (
                f"'{pattern}' is outside extension '{self.handle}'. "
                f"It must start with '{pattern.type}:{self.handle}'"
            )
        return self._blueprint_problem(pattern, object_type)

    def _blueprint_problem(self, pattern: Subject, object_type: ObjectType) -> Optional[str]:
        if self.blueprints is None or BLUEPRINT_SEGMENT not in object_type.path:
            return None
        position = object_type.path.index(BLUEPRINT_SEGMENT)
        if position >= len(pattern.path):
            return None
        name = pattern.path[position]
        if name == WILDCARD:
            if not self.blueprints:
                return f"Extension '{self.handle}' ships no collections, so '{pattern}' matches nothing"
            return None
        if WILDCARD in name:
            if not any(segment_matches(name, shipped) for shipped in self.blueprints):
                return f"'{pattern}' matches no collection that '{self.handle}' ships"
            return None
        if name not in self.blueprints:
            return f"Collection '{name}' is not shipped by extension '{self.handle}'"
        return None


def domain_from_parts(
    handle: str,
    handlers: Iterable[str] = (),
    blueprints: Optional[Iterable[str]] = (),
) -> ExtensionDomain:
    known = None if blueprints is None else frozenset(blueprints)
    return ExtensionDomain(handle, frozenset(handlers), known)


def domain_from_directories(
    handle: str,
    handlers_config: Optional[Path],
    blueprints_dir: Optional[Path],
) -> ExtensionDomain:
    """Read a domain from the files an extension ships.

    ``handlers_config`` is the extension's ``handlers_config.json``.
    ``blueprints_dir`` is its ``blueprints`` folder. Either may be missing, in
    which case that part of the domain is empty.
    """
    handlers = _read_handler_names(handlers_config) if handlers_config else frozenset()
    blueprints = _read_blueprint_names(blueprints_dir) if blueprints_dir else frozenset()
    return ExtensionDomain(handle, handlers, blueprints)


def domain_from_workspace(extension_root: Path) -> ExtensionDomain:
    """Read a domain from a checkout: ``extensions/{handle}``."""
    root = Path(extension_root)
    return domain_from_directories(
        root.name,
        root / "package" / "handlers_config.json",
        root / "blueprints",
    )


def _read_handler_names(path: Path) -> frozenset:
    try:
        with open(path, encoding="utf-8") as handle:
            document = json.load(handle)
    except FileNotFoundError:
        return frozenset()
    except (OSError, json.JSONDecodeError) as exc:
        raise DomainError(f"{path} could not be read: {exc}") from None
    handlers = (document or {}).get("handlers") if isinstance(document, dict) else None
    if not isinstance(handlers, dict):
        raise DomainError(f"{path} must contain a 'handlers' object")
    return frozenset(str(name) for name in handlers)


def _read_blueprint_names(directory: Path) -> frozenset:
    # Same naming rule the blueprint installer uses, so the two never disagree.
    from renglo.blueprint.extension_blueprints import _blueprint_name, load_blueprint_files

    path = Path(directory)
    if not path.is_dir():
        return frozenset()
    names = set()
    for json_file, document in load_blueprint_files(path):
        names.add(_blueprint_name(document, json_file))
    return frozenset(names)
