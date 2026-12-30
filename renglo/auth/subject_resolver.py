"""Turn what a controller knows into a concrete subject.

A controller knows a ring name. The engine needs the two coordinates of the
blueprint behind it: the extension where the blueprint lives, and its name.
The extension is the ``extension`` field of the blueprint. ``handle`` is
legacy and is never read.

Objects no extension owns resolve to ``_platform``. So does a blueprint that
no installed extension ships, and a blueprint name that two extensions ship
(the owner is unknown, so no extension's policy may claim it).

Both lookups are injected so a test, or a controller that can read the stored
ring, supplies its own. The defaults read the installed extensions and treat
the ring name as the blueprint name.
"""

from __future__ import annotations

from typing import Callable, Optional, Tuple

from renglo.auth.actions import PLATFORM_COORDINATE
from renglo.auth.subjects import Subject, build_subject

Lookup = Callable[[str], Optional[str]]


def _same_name(ring: str) -> Optional[str]:
    return ring


def _installed_extension(blueprint: str) -> Optional[str]:
    from renglo.blueprint.extension_blueprints import blueprint_extension

    return blueprint_extension(blueprint)


class SubjectResolver:
    def __init__(
        self,
        ring_blueprint: Optional[Lookup] = None,
        blueprint_extension: Optional[Lookup] = None,
    ) -> None:
        self._ring_blueprint = ring_blueprint or _same_name
        self._blueprint_extension = blueprint_extension or _installed_extension

    def blueprint_of(self, ring: str) -> str:
        """The blueprint name behind a ring. An unknown ring is its own blueprint."""
        found = self._ring_blueprint(ring)
        return str(found) if found else str(ring)

    def extension_of(self, blueprint: str) -> str:
        found = self._blueprint_extension(blueprint)
        return str(found) if found else PLATFORM_COORDINATE

    def coordinates(self, ring: str) -> Tuple[str, str]:
        """``(extension, blueprint)`` for a ring."""
        blueprint = self.blueprint_of(ring)
        return self.extension_of(blueprint), blueprint

    def collection(self, ring: str, portfolio: str, org: str) -> Subject:
        extension, blueprint = self.coordinates(ring)
        return build_subject("collection", extension, blueprint, portfolio=portfolio, org=org)

    def search(self, ring: str, portfolio: str, org: str) -> Subject:
        extension, blueprint = self.coordinates(ring)
        return build_subject("search", extension, blueprint, portfolio=portfolio, org=org)

    def document(self, ring: str, document_id: str, portfolio: str, org: str) -> Subject:
        extension, blueprint = self.coordinates(ring)
        return build_subject(
            "document", extension, blueprint, str(document_id), portfolio=portfolio, org=org
        )

    def file(self, ring: str, file_path: str, portfolio: str, org: str) -> Subject:
        extension, blueprint = self.coordinates(ring)
        parts = [part for part in str(file_path).split("/") if part]
        return build_subject("file", extension, blueprint, *parts, portfolio=portfolio, org=org)

    def handler(self, extension: str, handler: str, portfolio: str, org: str) -> Subject:
        return build_subject("handler", extension, handler, portfolio=portfolio, org=org)
