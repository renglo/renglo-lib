"""
Placement for extensions that run on a peer.

An extension is on the hub or on exactly one peer. This module tells the hub
which handles are placed on a peer. The route row is opaque. Peer compute
reads it. Handlers for a hub-placed extension stay in-process via SchdLoader.

Loading order:
    1. Peer route map (``PEER_ROUTES``, else the compute module's route store)
    2. ``PEER_EXTENSIONS`` comma-separated handles (laptop / catalog)
    3. ``{HANDLE}_PEER_*`` fields
    4. ``DEFAULT_CONFIG`` in this file

Names from before this rename (``EXTERNAL_HANDLERS*``) are still read so a
running deploy keeps routing until its env is rewritten.
"""

import json
import os
from pathlib import Path
from typing import Dict, Any, Optional


def _get_workspace_root() -> Optional[Path]:
    """Resolve workspace root (repo root) from this module's path. Walks up until a dir has both extensions/ and dev/."""
    current = Path(__file__).resolve().parent
    while current != current.parent:
        if (current / "extensions").is_dir() and (current / "dev").is_dir():
            return current
        current = current.parent
    return None


# Default configuration structure
DEFAULT_CONFIG = {
    "extensions": {}
}


PEER_ROUTES_ENV = "PEER_ROUTES"
PEER_ROUTES_ENV_PREV = "EXTERNAL_HANDLERS_PEER_MAP"
PEER_ROUTING_ENV = "PEER_ROUTING"
PEER_ROUTING_ENV_PREV = "EXTERNAL_HANDLERS_PEER_ROUTING"
PEER_EXTENSIONS_ENV = "PEER_EXTENSIONS"
PEER_EXTENSIONS_ENV_PREV = "EXTERNAL_HANDLERS"
_OFF_VALUES = frozenset({"off", "0", "false", "no"})


def _first_setting(*keys: str) -> str:
    """First non-empty environment or config value. Later keys are previous deploy names."""
    for key in keys:
        raw = (os.getenv(key) or "").strip()
        if raw:
            return raw
    try:
        from renglo.common import load_config

        cfg = load_config()
    except Exception:
        return ""
    if not isinstance(cfg, dict):
        return ""
    for key in keys:
        raw = cfg.get(key)
        if raw is None:
            continue
        text = str(raw).strip()
        if text:
            return text
    return ""


def peer_routing_enabled() -> bool:
    """Kill-switch: ``PEER_ROUTING=off`` ignores the peer map (fail closed)."""
    raw = (
        os.getenv(PEER_ROUTING_ENV) or os.getenv(PEER_ROUTING_ENV_PREV) or "on"
    ).strip().lower()
    if not raw:
        return True
    return raw not in _OFF_VALUES


def _peer_map_from_mapping(data: Any) -> Dict[str, Dict[str, Any]]:
    if not isinstance(data, dict):
        return {}
    out: Dict[str, Dict[str, Any]] = {}
    for handle, row in data.items():
        key = str(handle).strip().lower()
        if not key or not isinstance(row, dict):
            continue
        out[key] = dict(row)
    return out


def deployment_stage() -> str:
    """Stage of this process. A staging hub must not call the production peer."""
    for key in ("STAGE", "DEPLOY_STAGE"):
        raw = (os.getenv(key) or "").strip().lower()
        if raw in ("staging", "production"):
            return raw
    try:
        from renglo.schd.peer_model import PeerModel

        found = str(PeerModel().deployment_stage() or "").strip().lower()
    except Exception:
        return ""
    if found in ("staging", "production"):
        return found
    return ""


def _routes_for_stage(parsed: Any, stage: str) -> Dict[str, Dict[str, Any]]:
    """Pick this stage's handle map.

    A document with ``stages`` isolates the two peers. When this stage has no
    block yet, fall back to the flat ``routes`` map so an older parameter
    still resolves.
    """
    if not isinstance(parsed, dict):
        return {}
    stages = parsed.get("stages")
    if isinstance(stages, dict) and stage and isinstance(stages.get(stage), dict):
        return _peer_map_from_mapping(stages.get(stage))
    routes = parsed.get("routes")
    if isinstance(routes, dict):
        return _peer_map_from_mapping(routes)
    return _peer_map_from_mapping(parsed)


def _explicit_peer_map() -> Optional[Dict[str, Dict[str, Any]]]:
    """Env or config map. Set means this source wins, including a missing handle."""
    for key in (PEER_ROUTES_ENV, PEER_ROUTES_ENV_PREV):
        mapped = _peer_map_from_raw(os.getenv(key) or "")
        if mapped:
            return mapped
    try:
        from renglo.common import load_config

        cfg = load_config()
        if isinstance(cfg, dict):
            for key in (PEER_ROUTES_ENV, PEER_ROUTES_ENV_PREV):
                mapped = _peer_map_from_raw(cfg.get(key))
                if mapped:
                    return mapped
    except Exception:
        pass
    return None


def _peer_map_from_raw(raw: Any) -> Dict[str, Dict[str, Any]]:
    if isinstance(raw, dict):
        parsed: Any = raw
    elif isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return {}
    else:
        return {}
    if isinstance(parsed, dict) and ("stages" in parsed or "routes" in parsed):
        return _routes_for_stage(parsed, deployment_stage())
    return _peer_map_from_mapping(parsed)


def load_peer_map() -> Dict[str, Dict[str, Any]]:
    """Handle → peer route from the explicit map. Remote rows are loaded per handle."""
    explicit = _explicit_peer_map()
    return explicit or {}


def get_peer_route(extension_name: str) -> Optional[Dict[str, Any]]:
    """Return the peer route for this handle, or None when unmapped / kill-switch off."""
    if not peer_routing_enabled():
        return None
    handle = (extension_name or "").strip().lower()
    if not handle:
        return None
    explicit = _explicit_peer_map()
    if explicit is not None:
        return explicit.get(handle)
    try:
        from renglo.schd.peer_model import PeerModel

        row = PeerModel().load_route(handle)
    except Exception:
        return None
    return row if isinstance(row, dict) else None


def _peer_extension_names() -> list[str]:
    raw = _first_setting(PEER_EXTENSIONS_ENV, PEER_EXTENSIONS_ENV_PREV)
    return [ext.strip().lower() for ext in raw.split(",") if ext.strip()]


def prefer_local_docker_tag() -> bool:
    """Linux (default): prefer :local (arm). Windows: prefer :latest (amd64)."""
    return os.name != "nt"


def _peer_field(extension_name: str, field: str, default: str = "") -> str:
    """``{HANDLE}_PEER_{FIELD}``, else the previous ``{HANDLE}_EXTERNAL_HANDLERS_{FIELD}``."""
    handle = extension_name.upper().replace("-", "_")
    current = os.getenv(f"{handle}_PEER_{field}")
    if current is not None and str(current).strip() != "":
        return str(current)
    previous = os.getenv(f"{handle}_EXTERNAL_HANDLERS_{field}")
    if previous is not None and str(previous).strip() != "":
        return str(previous)
    return default


def load_extension_config(extension_name: str) -> Optional[Dict[str, Any]]:
    """Return how to call this handle when it is placed on a peer.

    A peer route wins. Otherwise the handle must be listed in ``PEER_EXTENSIONS``
    (or the previous ``EXTERNAL_HANDLERS`` name). ``{HANDLE}_PEER_*`` is the
    per-handle override. Hub-placed handles return None and stay in-process.
    """
    route = get_peer_route(extension_name)
    if route:
        return {
            "on_peer": True,
            "active": True,
            "route": route,
            "extension_name": extension_name,
        }

    # Laptop / catalog: handles placed on a peer, when no route row is present.
    extensions = _peer_extension_names()
    if extensions and extension_name.lower() in extensions:
        return {
            "on_peer": True,
            "active": True,
            "route": {},
            "extension_name": extension_name,
        }

    env_enabled = _peer_field(extension_name, "ENABLED").lower()
    if env_enabled in ["true", "false"]:
        return {
            "on_peer": env_enabled == "true",
            "active": _peer_field(extension_name, "ACTIVE", "true").lower() == "true",
            "route": {},
            "extension_name": extension_name,
        }
    
    if extension_name in DEFAULT_CONFIG.get("extensions", {}):
        default_config = DEFAULT_CONFIG["extensions"][extension_name].copy()
        if "on_peer" in default_config and isinstance(default_config["on_peer"], dict):
            default_config = default_config["on_peer"]
        elif "external_handlers" in default_config and isinstance(default_config["external_handlers"], dict):
            default_config = default_config["external_handlers"]
        default_config["extension_name"] = extension_name
        return default_config
    
    return None


def placed_on_peer(extension_name: str) -> bool:
    """True when this handle is placed on a peer. Hub-placed handles return False."""
    config = load_extension_config(extension_name)
    if not config:
        return False
    if "on_peer" in config:
        return bool(config.get("on_peer"))
    return bool(config.get("has_external_handlers"))


def peer_is_active(extension_name: str) -> bool:
    """True when the peer placement is configured and not turned off."""
    config = load_extension_config(extension_name)
    if not config:
        return False
    on_peer = config.get("on_peer", config.get("has_external_handlers"))
    return bool(config.get("active", True) and on_peer)


def get_local_config(extension_name: str) -> Optional[Dict[str, Any]]:
    """Local Docker image names and the handler package path for a laptop peer."""
    config = load_extension_config(extension_name)
    if not config or not placed_on_peer(extension_name):
        return None
    package_path = config.get("package_path") or resolve_extension_package_path(extension_name)
    from renglo.schd.peer_model import PeerModel

    images = PeerModel().local_images(extension_name)
    return {
        "docker_image": images["docker_image"],
        "task_image": images["task_image"],
        "package_path": package_path,
    }


def _package_path_env_keys(extension_name: str) -> tuple[str, str]:
    suffix = extension_name.upper().replace("-", "_")
    return (f"PEER_PACKAGE_{suffix}", f"EXTERNAL_HANDLERS_PACKAGE_{suffix}")


def _read_extension_handle_marker(package_dir: Path) -> str:
    """Optional ``extension_handle`` file in package dir decouples handle from folder name."""
    marker = package_dir / "extension_handle"
    if not marker.is_file():
        return ""
    try:
        return marker.read_text(encoding="utf-8").strip().lower()
    except OSError:
        return ""


def resolve_extension_package_dir(extension_name: str) -> Optional[Path]:
    """Locate handler package source for local dev without assuming folder == handle.

    Resolution order:
      1. ``PEER_PACKAGE_{HANDLE}`` env (absolute or workspace-relative)
      2. ``extensions/{handle}/package`` when present
      3. Scan ``extensions/*/package/extension_handle`` for a matching handle
    """
    handle = (extension_name or "").strip().lower()
    if not handle:
        return None
    root = _get_workspace_root()
    if not root:
        return None

    override = ""
    for key in _package_path_env_keys(handle):
        override = (os.getenv(key) or "").strip()
        if override:
            break
    if override:
        candidate = Path(override)
        if not candidate.is_absolute():
            candidate = root / candidate
        if candidate.is_dir():
            return candidate

    direct = root / "extensions" / handle / "package"
    if direct.is_dir():
        return direct

    ext_root = root / "extensions"
    if not ext_root.is_dir():
        return None
    for child in sorted(ext_root.iterdir()):
        if not child.is_dir():
            continue
        package_dir = child / "package"
        if not package_dir.is_dir():
            continue
        if _read_extension_handle_marker(package_dir) == handle:
            return package_dir
    return None


def resolve_extension_package_path(extension_name: str) -> str:
    """Workspace-relative path to handler package dir, or legacy ``extensions/{handle}/package``."""
    found = resolve_extension_package_dir(extension_name)
    root = _get_workspace_root()
    if found and root:
        try:
            return found.relative_to(root).as_posix()
        except ValueError:
            return str(found)
    return f"extensions/{extension_name}/package"

