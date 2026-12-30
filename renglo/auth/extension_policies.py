"""What an extension ships for authorization, and the checks it must pass.

An extension ships ``policies_config.json`` with its source, next to its
``handlers_config.json``::

    extensions/schd/package/policies_config.json

It is a JSON file::

    {
      "types": {
        "campaign": {
          "description": "A marketing campaign",
          "path": ["campaign"],
          "actions": {"launch": "Start the campaign", "stop": "Stop it"}
        }
      },
      "policy_templates": {
        "staff": {
          "description": "Day-to-day operators",
          "statements": [
            {
              "sid": "run",
              "effect": "allow",
              "subject": "handler:schd/*",
              "actions": ["handler:run", "handler:result"]
            }
          ]
        }
      }
    }

The platform instantiates the templates from the installed extension.

``types`` is optional. A type declared here is named ``{handle}.{name}`` in
policies, so ``campaign`` in the extension ``acme`` is ``acme.campaign``.

A template statement is a policy statement without an org. The statement rules
are in ``renglo.auth.policy_document``. This module adds the extension-specific
ones: the subject must be inside the extension's domain
(``renglo.auth.domain``), declared types must be well formed, and only
``types`` and ``policy_templates`` may appear at the top. The same checks run
when the extension is published and again when a template is instantiated into
a portfolio policy. The domain is checked a third time, exactly, when a request
is evaluated.
"""

from __future__ import annotations

import hashlib
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from renglo.auth.actions import (
    DOMAIN_OWN,
    PATH_NAME_PATTERN,
    VERB_PATTERN,
    ActionCatalog,
    ActionError,
    ObjectType,
    core_catalog,
)
from renglo.auth.domain import (
    DomainError,
    ExtensionDomain,
    domain_from_directories,
    domain_from_workspace,
)
from renglo.auth.policy_document import (  # noqa: F401  (re-exported for callers)
    ERROR,
    WARNING,
    Problem,
    errors_in,
    validate_statement,
    validate_statements,
)

MANIFEST_NAME = "policies_config.json"
TEMPLATE_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_-]*$")
TEMPLATE_KEYS = frozenset({"description", "statements"})
TYPE_KEYS = frozenset({"description", "path", "actions"})
MANIFEST_KEYS = frozenset({"types", "policy_templates"})


class ManifestError(ValueError):
    """``policies_config.json`` could not be read."""


def load_manifest(path: Path) -> Optional[Dict[str, Any]]:
    """Read a manifest. Returns None when the file does not exist."""
    try:
        with open(path, encoding="utf-8") as handle:
            document = json.load(handle)
    except FileNotFoundError:
        return None
    except (OSError, json.JSONDecodeError) as exc:
        raise ManifestError(f"{path} could not be read: {exc}") from None
    if not isinstance(document, dict):
        raise ManifestError(f"{path} must contain a JSON object")
    return document


def manifest_path_for_workspace(extension_root: Path) -> Path:
    return Path(extension_root) / "package" / MANIFEST_NAME


def declared_types(
    handle: str,
    manifest: Dict[str, Any],
) -> Tuple[List[ObjectType], List[Problem]]:
    """Turn the ``types`` block into object types named ``{handle}.{name}``."""
    problems: List[Problem] = []
    built: List[ObjectType] = []
    block = manifest.get("types", {})
    if not isinstance(block, dict):
        return built, [Problem("types", "must be an object")]
    for local, spec in block.items():
        where = f"types.{local}"
        if not PATH_NAME_PATTERN.match(str(local)):
            problems.append(Problem(where, "name must be lowercase letters, digits and underscores"))
            continue
        if not isinstance(spec, dict):
            problems.append(Problem(where, "must be an object"))
            continue
        for key in spec:
            if key not in TYPE_KEYS:
                problems.append(Problem(where, f"unknown key '{key}'"))
        path = spec.get("path")
        actions = spec.get("actions")
        if not isinstance(path, list) or not path or not all(isinstance(item, str) for item in path):
            problems.append(Problem(where, "'path' must be a list of segment names"))
            continue
        if not isinstance(actions, dict) or not actions:
            problems.append(Problem(where, "'actions' must be an object of verb to description"))
            continue
        bad_verbs = [verb for verb in actions if not VERB_PATTERN.match(str(verb))]
        if bad_verbs:
            problems.append(Problem(where, f"invalid action name(s): {', '.join(sorted(map(str, bad_verbs)))}"))
            continue
        try:
            built.append(
                ObjectType(
                    name=f"{handle}.{local}",
                    description=str(spec.get("description") or ""),
                    path=tuple(path),
                    actions={str(verb): str(text or "") for verb, text in actions.items()},
                    domain=DOMAIN_OWN,
                    open_ended=False,
                )
            )
        except ActionError as exc:
            problems.append(Problem(where, str(exc)))
    return built, problems


def build_catalog(
    handle: str,
    manifest: Optional[Dict[str, Any]],
    base: Optional[ActionCatalog] = None,
) -> Tuple[ActionCatalog, List[Problem]]:
    """The catalog this extension's statements are checked against."""
    catalog = (base or core_catalog()).copy()
    if not manifest:
        return catalog, []
    types, problems = declared_types(handle, manifest)
    for object_type in types:
        try:
            catalog.register(object_type)
        except ActionError as exc:
            problems.append(Problem(f"types.{object_type.name.split('.', 1)[1]}", str(exc)))
    return catalog, problems


def validate_template(
    name: str,
    template: Any,
    domain: ExtensionDomain,
    catalog: ActionCatalog,
) -> List[Problem]:
    where = f"policy_templates.{name}"
    if not TEMPLATE_NAME_PATTERN.match(str(name)):
        return [Problem(where, "name must be lowercase letters, digits, '-' and '_'")]
    if not isinstance(template, dict):
        return [Problem(where, "must be an object")]
    problems: List[Problem] = []
    for key in template:
        if key not in TEMPLATE_KEYS:
            problems.append(Problem(where, f"unknown key '{key}'"))
    problems.extend(validate_statements(template.get("statements"), where, catalog, domain))
    return problems


def validate_manifest(
    manifest: Optional[Dict[str, Any]],
    domain: ExtensionDomain,
    base: Optional[ActionCatalog] = None,
) -> List[Problem]:
    """Check a whole manifest. An absent manifest is valid: nothing to grant."""
    if manifest is None:
        return []
    problems: List[Problem] = []
    for key in manifest:
        if key not in MANIFEST_KEYS:
            problems.append(Problem(MANIFEST_NAME, f"unknown key '{key}'"))
    catalog, type_problems = build_catalog(domain.handle, manifest, base)
    problems.extend(type_problems)

    templates = manifest.get("policy_templates", {})
    if not isinstance(templates, dict):
        problems.append(Problem("policy_templates", "must be an object"))
        return problems
    for name, template in templates.items():
        problems.extend(validate_template(name, template, domain, catalog))
    return problems


def check_extension(extension_root: Path) -> List[Problem]:
    """Validate the manifest of a checkout ``extensions/{handle}``.

    A manifest that cannot be read, or an extension whose files cannot be read
    into a domain, comes back as an error and never raises.
    """
    root = Path(extension_root)
    try:
        manifest = load_manifest(manifest_path_for_workspace(root))
        domain = domain_from_workspace(root)
    except (ManifestError, DomainError) as exc:
        return [Problem(MANIFEST_NAME, str(exc))]
    return validate_manifest(manifest, domain)


@dataclass(frozen=True)
class Located:
    """Where an installed or checked-out extension keeps its policy manifest."""

    handle: str
    manifest_path: Path
    handlers_config: Path
    module_file: str


@dataclass(frozen=True)
class LoadedExtension:
    handle: str
    manifest: Optional[Dict[str, Any]]
    domain: ExtensionDomain
    catalog: ActionCatalog
    type_problems: Tuple[Problem, ...] = ()

    def template(self, name: str) -> Optional[Dict[str, Any]]:
        templates = (self.manifest or {}).get("policy_templates")
        found = templates.get(name) if isinstance(templates, dict) else None
        return found if isinstance(found, dict) else None

    def template_names(self) -> List[str]:
        templates = (self.manifest or {}).get("policy_templates")
        return sorted(templates) if isinstance(templates, dict) else []


def locate_from_module(module_file: str) -> Optional[Located]:
    """Find the manifest of the extension that ``module_file`` belongs to.

    ``module_file`` is any file inside the extension's Python package. Two
    layouts exist. A checkout keeps ``policies_config.json`` in ``package/``,
    next to ``handlers_config.json``, and the extension's import package is a
    child of it. A built wheel carries the staged copy inside the import
    package itself. Returns None when neither file is found.
    """
    start = Path(module_file).resolve()
    came_from = start
    for parent in start.parents:
        manifest = parent / MANIFEST_NAME
        handlers = parent / "handlers_config.json"
        if manifest.is_file() or handlers.is_file():
            installed = (parent / "__init__.py").is_file()
            handle = parent.name if installed else came_from.name
            return Located(handle, manifest, handlers, str(start))
        came_from = parent
    return None


def locate_from_handle(handle: str) -> Optional[Located]:
    """Find an extension by its import name, the way the blueprint installer does."""
    import importlib.util

    try:
        spec = importlib.util.find_spec(handle)
    except (ImportError, ValueError):
        return None
    origin = getattr(spec, "origin", None) if spec is not None else None
    if not origin:
        return None
    found = locate_from_module(origin)
    if found is None or found.handle != handle:
        return None
    return found


def load_located(found: Located) -> LoadedExtension:
    """Read the manifest and domain of a located extension.

    Raises ``ManifestError`` or ``DomainError`` when its files are unreadable.
    """
    from renglo.blueprint.extension_blueprints import find_blueprints_dir

    manifest = load_manifest(found.manifest_path)
    domain = domain_from_directories(
        found.handle,
        found.handlers_config,
        find_blueprints_dir(found.module_file),
    )
    catalog, type_problems = build_catalog(found.handle, manifest)
    return LoadedExtension(found.handle, manifest, domain, catalog, tuple(type_problems))


def load_extension(handle: str) -> Optional[LoadedExtension]:
    """The installed extension called ``handle``, or None when it is not found."""
    found = locate_from_handle(handle)
    return load_located(found) if found else None


def template_digest(template: Dict[str, Any]) -> str:
    """A short fingerprint of a template. A changed template has a new one."""
    text = json.dumps(template, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:12]


def check_module(module_file: str) -> List[Problem]:
    """Validate the manifest of the extension that ``module_file`` belongs to.

    This is the publish-time check. Works for a checkout and for an installed
    wheel. When no manifest or handlers config is found there is nothing to
    check.
    """
    found = locate_from_module(module_file)
    if found is None:
        return []
    try:
        loaded = load_located(found)
    except (ManifestError, DomainError) as exc:
        return [Problem(MANIFEST_NAME, str(exc))]
    return validate_manifest(loaded.manifest, loaded.domain)


def main(argv: Optional[List[str]] = None) -> int:
    """``python -m renglo.auth.extension_policies extensions/schd [...]``"""
    paths = list(sys.argv[1:] if argv is None else argv)
    if not paths:
        print("usage: python -m renglo.auth.extension_policies <extension-dir> [...]", file=sys.stderr)
        return 2
    failed = False
    for raw in paths:
        problems = check_extension(Path(raw))
        label = Path(raw).name
        if not problems:
            print(f"{label}: ok")
            continue
        for problem in problems:
            print(f"{label}: {problem}")
        if errors_in(problems):
            failed = True
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
