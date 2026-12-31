"""CryptoModel interface.

Callers construct this class. CLOUD in config selects
renglo.crypto.submodels.crypto_model_<implementation>: aws, azure, or another submodel.

One key-encryption key exists per environment. ``encrypt`` and ``decrypt`` take
a context map (ring, portfolio, org, document id). The same context is required
to open the blob.
"""

from __future__ import annotations

from collections.abc import Mapping

from renglo.submodel import load_submodel


def _submodel(config):
    return load_submodel("renglo.crypto.submodels", "crypto_model", "CryptoModel", config)


class CryptoModel:
    def __init__(self, config=None, tid=False, ip=False, client=None):
        cls = _submodel(config)
        object.__setattr__(self, "_impl", cls(config, tid, ip, client))

    def encrypt(self, plaintext: str, context: Mapping[str, str]) -> str:
        """Return a ciphertext string. The plaintext is not retained."""
        return self._impl.encrypt(plaintext, context)

    def decrypt(self, ciphertext: str, context: Mapping[str, str]) -> str:
        """Return the plaintext. ``context`` must match the one used to encrypt."""
        return self._impl.decrypt(ciphertext, context)

    def __getattr__(self, name):
        return getattr(object.__getattribute__(self, "_impl"), name)

    def __setattr__(self, name, value):
        if name == "_impl":
            object.__setattr__(self, name, value)
            return
        setattr(self._impl, name, value)
