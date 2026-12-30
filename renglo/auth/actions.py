"""Action catalog for policy-based authorization.

Every kind of object that a policy can talk about is an *object type*. Each
type declares the verbs that can be granted on it, and how a subject of that
type is addressed. A policy may only name an action that exists here.

An action is written ``type:verb``, for example ``handler:run``. Two wildcard
forms exist: ``type:*`` (every verb of one type) and ``*`` (everything).

Core types are defined in this module and belong to the platform. An
extension may declare types of its own, but they must be named
``{extension}.{name}`` so that two extensions can never collide and so that
an extension can be recognised as the owner of its own types. An extension can
never add verbs to a core type.

Nothing in this module reads storage, so it is safe to import anywhere.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Dict, Iterable, Mapping, Optional, Tuple

WILDCARD = "*"

# Who is allowed to grant on a type from inside an extension template.
#
# Every core type is scoped to an extension: the first segment of its subject
# is the extension the object belongs to. An extension may grant on a subject
# whose first segment is its own handle, and on nothing else.
DOMAIN_EXTENSION = "extension"  # first path segment is the owning extension
DOMAIN_OWN = "own"              # the type itself is named {extension}.{name}

DOMAINS = (
    DOMAIN_EXTENSION,
    DOMAIN_OWN,
)

# Names of path segments that have a meaning of their own.
EXTENSION_SEGMENT = "extension"
BLUEPRINT_SEGMENT = "blueprint"

# The extension coordinate of an object that no extension owns: blueprints
# that live in the platform, the temporary file area, and so on. A handle
# starts with a letter, so no extension can ever be called this.
PLATFORM_COORDINATE = "_platform"

# The namespace every app comes with. It holds what the app itself owns, such
# as the schemas its owner writes. It follows the rules of an extension: a
# group is granted it in an org, and policies apply inside that grant. The
# leading underscore keeps it out of reach of extension handles.
APP_COORDINATE = "_app"

VERB_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")
CORE_TYPE_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")
EXTENSION_TYPE_PATTERN = re.compile(r"^[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*$")
PATH_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")


class ActionError(ValueError):
    """An action string or a catalog declaration is malformed."""


@dataclass(frozen=True)
class ObjectType:
    """One kind of object that policies can name.

    ``path`` names the segments of a subject of this type, in order. A
    subject ``handler:schd/run_job`` has the path ``("extension", "handler")``.
    ``open_ended`` allows extra trailing segments, for example the file name
    after a collection, or a handler sub-route.

    ``domain`` says how an extension's ownership of an object is decided. A
    core type is ``DOMAIN_EXTENSION`` and its path starts with ``extension``.
    A type an extension declares is ``DOMAIN_OWN``. See ``renglo.auth.domain``.

    A path segment named ``blueprint`` holds a blueprint name. A blueprint has
    two coordinates: the extension it lives in, and its name.

    ``evaluated`` is False for types that policies may declare but the engine
    does not enforce yet. Statements about them are stored and ignored.
    """

    name: str
    description: str
    path: Tuple[str, ...]
    actions: Mapping[str, str]
    domain: str = DOMAIN_EXTENSION
    open_ended: bool = False
    evaluated: bool = True

    def has_verb(self, verb: str) -> bool:
        return verb in self.actions


@dataclass
class ActionCatalog:
    """The set of object types known to the platform, plus any extension's own."""

    _types: Dict[str, ObjectType] = field(default_factory=dict)

    def register(self, object_type: ObjectType) -> ObjectType:
        problem = _type_problem(object_type)
        if problem:
            raise ActionError(problem)
        if object_type.name in self._types:
            raise ActionError(f"Object type '{object_type.name}' is already registered")
        self._types[object_type.name] = object_type
        return object_type

    def get(self, name: str) -> Optional[ObjectType]:
        return self._types.get(name)

    def __contains__(self, name: object) -> bool:
        return name in self._types

    def names(self) -> Tuple[str, ...]:
        return tuple(sorted(self._types))

    def types(self) -> Tuple[ObjectType, ...]:
        return tuple(self._types[name] for name in self.names())

    def copy(self) -> "ActionCatalog":
        return ActionCatalog(dict(self._types))

    def with_types(self, object_types: Iterable[ObjectType]) -> "ActionCatalog":
        """Return a new catalog that also holds ``object_types``."""
        merged = self.copy()
        for object_type in object_types:
            merged.register(object_type)
        return merged

    def action_names(self, type_name: Optional[str] = None) -> Tuple[str, ...]:
        """Every ``type:verb`` string, optionally for one type."""
        names = []
        for object_type in self.types():
            if type_name is not None and object_type.name != type_name:
                continue
            for verb in sorted(object_type.actions):
                names.append(f"{object_type.name}:{verb}")
        return tuple(names)

    def check_action(self, action: str) -> Optional[str]:
        """Return a problem description, or None when ``action`` is a real action.

        Wildcards are accepted when the type they refer to exists.
        """
        try:
            type_name, verb = parse_action(action)
        except ActionError as exc:
            return str(exc)
        if type_name == WILDCARD:
            return None
        object_type = self.get(type_name)
        if object_type is None:
            return f"Unknown object type '{type_name}' in action '{action}'"
        if verb == WILDCARD:
            return None
        if not object_type.has_verb(verb):
            known = ", ".join(sorted(object_type.actions)) or "none"
            return f"Type '{type_name}' has no action '{verb}' (known: {known})"
        return None


def parse_action(action: str) -> Tuple[str, str]:
    """Split ``type:verb`` into ``(type, verb)``.

    ``*`` returns ``("*", "*")`` and ``type:*`` returns ``(type, "*")``.
    """
    text = str(action or "").strip()
    if text == WILDCARD:
        return WILDCARD, WILDCARD
    if text.count(":") != 1:
        raise ActionError(f"Action '{text}' must look like type:verb")
    type_name, verb = text.split(":")
    if not (CORE_TYPE_PATTERN.match(type_name) or EXTENSION_TYPE_PATTERN.match(type_name)):
        raise ActionError(f"Action '{text}' has an invalid type '{type_name}'")
    if verb != WILDCARD and not VERB_PATTERN.match(verb):
        raise ActionError(f"Action '{text}' has an invalid verb '{verb}'")
    return type_name, verb


def action_matches(pattern: str, action: str) -> bool:
    """True when the granted ``pattern`` covers the requested ``action``.

    ``action`` is always a concrete ``type:verb``. ``pattern`` may be
    ``*``, ``type:*`` or an exact action. Malformed input never matches.
    """
    try:
        pattern_type, pattern_verb = parse_action(pattern)
        action_type, action_verb = parse_action(action)
    except ActionError:
        return False
    if WILDCARD in (action_type, action_verb):
        return False
    if pattern_type == WILDCARD:
        return True
    if pattern_type != action_type:
        return False
    return pattern_verb in (WILDCARD, action_verb)


def _type_problem(object_type: ObjectType) -> Optional[str]:
    name = object_type.name
    if not (CORE_TYPE_PATTERN.match(name) or EXTENSION_TYPE_PATTERN.match(name)):
        return f"Object type name '{name}' is invalid"
    if object_type.domain not in DOMAINS:
        return f"Object type '{name}' has an unknown domain '{object_type.domain}'"
    if not object_type.path:
        return f"Object type '{name}' needs at least one path segment"
    for segment in object_type.path:
        if not PATH_NAME_PATTERN.match(segment):
            return f"Object type '{name}' has an invalid path segment '{segment}'"
    if len(set(object_type.path)) != len(object_type.path):
        return f"Object type '{name}' repeats a path segment"
    if not object_type.actions:
        return f"Object type '{name}' declares no actions"
    for verb in object_type.actions:
        if not VERB_PATTERN.match(verb):
            return f"Object type '{name}' has an invalid action '{verb}'"
    if EXTENSION_TYPE_PATTERN.match(name) and object_type.domain != DOMAIN_OWN:
        return f"Extension type '{name}' must use the '{DOMAIN_OWN}' domain"
    if CORE_TYPE_PATTERN.match(name) and object_type.domain == DOMAIN_OWN:
        return f"Core type '{name}' cannot use the '{DOMAIN_OWN}' domain"
    if object_type.domain == DOMAIN_EXTENSION and object_type.path[0] != EXTENSION_SEGMENT:
        return (
            f"Object type '{name}' must start its path with '{EXTENSION_SEGMENT}', "
            "so that every object belongs to an extension"
        )
    return None


def _core_types() -> Tuple[ObjectType, ...]:
    return (
        ObjectType(
            name="extension",
            description="An installed extension, as a whole. Access is the door to everything it contains.",
            path=("extension",),
            actions={"access": "Open the extension in an org"},
        ),
        ObjectType(
            name="collection",
            description="A collection of documents that follow one blueprint.",
            path=("extension", "blueprint"),
            actions={
                "query": "List the documents of the collection",
                "get": "Read one document",
                "post": "Create a document",
                "put": "Change a document",
                "delete": "Delete a document",
                "refresh": "Rebuild the collection cache",
            },
        ),
        ObjectType(
            name="document",
            description="One document of a collection. Declared now, enforced in a later release.",
            path=("extension", "blueprint", "document"),
            actions={
                "get": "Read the document",
                "put": "Change the document",
                "delete": "Delete the document",
            },
            evaluated=False,
        ),
        ObjectType(
            name="file",
            description="A file stored under a collection.",
            path=("extension", "blueprint", "file"),
            actions={
                "read": "Download the file",
                "write": "Upload a file",
                "presign": "Create a temporary download link",
            },
            open_ended=True,
        ),
        ObjectType(
            name="handler",
            description="A function that an extension exposes. A route is extension/handler.",
            path=("extension", "handler"),
            actions={
                "run": "Run the handler",
                "check": "Check the handler without running it for real",
                "schedule": "Schedule the handler to run later or repeatedly",
                "result": "Read the result and progress of an earlier run",
            },
            open_ended=True,
        ),
        ObjectType(
            name="job",
            description="A scheduled job that already exists. It belongs to the extension that created it.",
            path=("extension", "job"),
            actions={
                "list": "List jobs",
                "get": "Read a job",
                "pause": "Pause a job",
                "resume": "Resume a job",
                "run_now": "Run a job right now",
                "delete": "Delete a job",
            },
        ),
        ObjectType(
            name="activity",
            description="The activity log that scheduled jobs write.",
            path=("extension", "event"),
            actions={"list": "List activity", "get": "Read one activity event"},
        ),
        ObjectType(
            name="heartbeat",
            description="A heartbeat that drives scheduled work.",
            path=("extension", "heartbeat"),
            actions={"list": "List heartbeats", "set_status": "Enable or disable a heartbeat"},
        ),
        ObjectType(
            name="rule",
            description="A timer rule. It belongs to the extension that created it.",
            path=("extension", "rule"),
            actions={"create": "Create a rule", "delete": "Delete a rule"},
        ),
        ObjectType(
            name="graph",
            description="Edges of one type in the relationship graph.",
            path=("extension", "edge_type"),
            actions={
                "read": "Read and traverse edges",
                "write": "Add or change edges",
                "delete": "Remove edges",
            },
        ),
        ObjectType(
            name="vector",
            description="Vectors stored for one entity type.",
            path=("extension", "entity_type"),
            actions={
                "read": "Query, read and list vectors, and read index status",
                "write": "Store vectors",
                "delete": "Delete vectors",
                "manage": "Create or purge the index",
            },
        ),
        ObjectType(
            name="search",
            description="The search index of a collection.",
            path=("extension", "blueprint"),
            actions={
                "query": "Search",
                "index": "Add or refresh a document in the index",
                "delete": "Remove a document from the index",
            },
        ),
        ObjectType(
            name="timeseries",
            description="One timeseries key.",
            path=("extension", "key"),
            actions={"read": "Read points and query ranges", "write": "Record points"},
            open_ended=True,
        ),
        ObjectType(
            name="thread",
            description="A conversation thread attached to an entity.",
            path=("extension", "entity_type", "entity_id"),
            actions={
                "list": "List threads",
                "query": "Search threads",
                "create": "Start a thread",
            },
        ),
        ObjectType(
            name="turn",
            description="One turn inside a thread.",
            path=("extension", "entity_type", "entity_id", "thread"),
            actions={
                "list": "List turns",
                "get": "Read a turn",
                "create": "Add a turn",
                "update": "Change a turn",
            },
        ),
        ObjectType(
            name="workspace",
            description="A workspace attached to a thread.",
            path=("extension", "entity_type", "entity_id", "thread"),
            actions={
                "list": "List workspaces",
                "get": "Read a workspace",
                "create": "Create a workspace",
                "update": "Change a workspace",
            },
        ),
    )


def core_catalog() -> ActionCatalog:
    """A fresh catalog with only the platform's own types."""
    catalog = ActionCatalog()
    for object_type in _core_types():
        catalog.register(object_type)
    return catalog
