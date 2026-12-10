"""Choose peer compute.

The scheduler calls ``PeerModel``. This module is the only place that
reads CLOUD and imports a cloud implementation.
"""

from __future__ import annotations

import importlib
import os

from renglo.config_names import setting

__all__ = ["open_peer"]


def open_peer(config=None):
    """Open the peer compute selected by CLOUD."""
    cloud = ""
    if config is not None:
        cloud = str(setting(config, "CLOUD", "") or "").strip().lower()
    if not cloud:
        cloud = (os.getenv("CLOUD") or "aws").strip().lower() or "aws"
    if cloud == "azure":
        module_name = "renglo.schd.peers.peer_azure"
    elif cloud == "aws":
        module_name = "renglo.schd.peers.peer_aws"
    else:
        raise NotImplementedError(f"No peer compute for cloud {cloud!r}")
    module = importlib.import_module(module_name)
    return module.PeerCompute(config)
