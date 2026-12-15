"""Azure Key Vault key submodel of CryptoModel.

Requires the Azure dependencies. Confirm they are installed before using
this submodel. An injected client does not import them.

One key per environment, named ``WL_NAME``, in the vault at ``KEY_VAULT_URL``.
The data key is wrapped with A256KW. The encryption
context is bound by AES-GCM, the same blob format as the AWS submodel.
"""

from __future__ import annotations

from collections.abc import Mapping

from renglo.config_names import setting
from renglo.crypto.envelope import canonical_context, seal, unseal


class CryptoModel:
    def __init__(self, config=None, tid=False, ip=False, client=None):
        self.config = config or {}
        self._injected = client
        self._cached = None

    def _key_name(self) -> str:
        name = str(setting(self.config, "WL_NAME") or "").strip()
        if not name or "/" in name:
            raise ValueError("WL_NAME configuration is required")
        return name

    def _vault_url(self) -> str:
        vault = str(setting(self.config, "KEY_VAULT_URL") or "").strip()
        if not vault:
            raise ValueError("KEY_VAULT_URL configuration is required")
        return vault

    def _client(self):
        if self._injected is not None:
            return self._injected
        if self._cached is not None:
            return self._cached
        from azure.identity import DefaultAzureCredential
        from azure.keyvault.keys import KeyClient
        from azure.keyvault.keys.crypto import CryptographyClient

        credential = DefaultAzureCredential()
        key_client = KeyClient(vault_url=self._vault_url(), credential=credential)
        key = key_client.get_key(self._key_name())
        self._cached = CryptographyClient(key, credential=credential)
        return self._cached

    def _algorithm(self):
        if self._injected is not None:
            return "A256KW"
        from azure.keyvault.keys.crypto import KeyWrapAlgorithm

        return KeyWrapAlgorithm.a256kw

    def encrypt(self, plaintext: str, context: Mapping[str, str]) -> str:
        ctx = canonical_context(context)
        client = self._client()
        algorithm = self._algorithm()

        def wrap(dek: bytes) -> bytes:
            result = client.wrap_key(algorithm, dek)
            return result.encrypted_key

        return seal(plaintext, ctx, wrap)

    def decrypt(self, ciphertext: str, context: Mapping[str, str]) -> str:
        ctx = canonical_context(context)
        client = self._client()
        algorithm = self._algorithm()

        def unwrap(wrapped: bytes) -> bytes:
            result = client.unwrap_key(algorithm, wrapped)
            return result.key

        return unseal(ciphertext, ctx, unwrap)
