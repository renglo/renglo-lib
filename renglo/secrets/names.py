"""Secret names scoped by environment, portfolio, and org.

Callers pass a logical name. The cloud name is
``{WL_NAME}/{portfolio}/{org}/{logical}`` and is not stored. AWS keeps the
path. Azure Key Vault names cannot contain ``/`` and are at most 127
characters, so a path that does not fit is ``{env}--{sha256(path)[:32]}``.
The hash covers portfolio and org, so two orgs never share a hashed name.
"""

from __future__ import annotations

import hashlib
import re
from typing import Mapping, Optional

from renglo.config_names import setting

_LOGICAL = re.compile(r"^[A-Za-z0-9_./+=@-]+$")
_SEGMENT = re.compile(r"^[A-Za-z0-9_.+=@-]+$")
_AZURE_NAME = re.compile(r"^[A-Za-z0-9-]+$")
_AZURE_MAX = 127


class SecretNotFound(KeyError):
    """No secret is stored under this logical name."""

    def __str__(self) -> str:
        return f"secret not found: {self.args[0]}"


def scope_id(value: str, *, label: str) -> str:
    """One portfolio or org id. A slash would let a caller leave its prefix."""
    text = str(value or "").strip()
    if not text or "--" in text or not _SEGMENT.match(text):
        raise ValueError(f"{label} is invalid")
    return text


def logical_name(name: str) -> str:
    text = str(name or "").strip().strip("/")
    if not text or ".." in text.split("/") or "--" in text:
        raise ValueError("secret name is invalid")
    if not _LOGICAL.match(text):
        raise ValueError("secret name has unsupported characters")
    return text


def aws_secret_name(env: str, logical: str) -> str:
    full = f"{env}/{logical}"
    if len(full) > 512:
        raise ValueError("secret name is too long")
    return full


def azure_secret_name(env: str, logical: str) -> str:
    """Return a Key Vault secret name. ``_`` in the environment id becomes ``-``."""
    env_part = env.replace("_", "-")
    readable = f"{env_part}--{logical.replace('/', '--')}"
    if len(readable) <= _AZURE_MAX and _AZURE_NAME.match(readable):
        return readable
    digest = hashlib.sha256(logical.encode("utf-8")).hexdigest()[:32]
    hashed = f"{env_part}--{digest}"
    if len(hashed) > _AZURE_MAX or not _AZURE_NAME.match(hashed):
        raise ValueError("secret name is too long for Key Vault")
    return hashed


def _wl_name(config: Optional[Mapping]) -> str:
    """Environment id. A slash would break the ``{env}/{logical}`` prefix."""
    name = str(setting(config, "WL_NAME") or "").strip()
    if not name or "/" in name:
        raise ValueError("WL_NAME configuration is required")
    return name


def scoped_name(
    config: Optional[Mapping],
    portfolio: str,
    org: str,
    name: str,
    *,
    cloud: str,
) -> tuple[str, str]:
    """Return ``(logical, cloud_name)`` under this portfolio and org."""
    logical = logical_name(name)
    path = f"{scope_id(portfolio, label='portfolio')}/{scope_id(org, label='org')}/{logical}"
    env = _wl_name(config)
    if cloud == "azure":
        return logical, azure_secret_name(env, path)
    return logical, aws_secret_name(env, path)
