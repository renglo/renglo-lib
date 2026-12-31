"""AWS KMS submodel of CryptoModel.

The environment key is ``alias/{WL_NAME}``.
Encrypt and Decrypt wrap a per-message data key; the string itself is sealed
locally so the stored blob matches the Azure submodel.
"""

from __future__ import annotations

from collections.abc import Mapping

import boto3

from renglo.config_names import setting
from renglo.crypto.envelope import canonical_context, seal, unseal


class CryptoModel:
    def __init__(self, config=None, tid=False, ip=False, client=None):
        self.config = config or {}
        self._injected = client

    def _key_id(self) -> str:
        name = str(setting(self.config, "WL_NAME") or "").strip()
        if not name or "/" in name:
            raise ValueError("WL_NAME configuration is required")
        return f"alias/{name}"

    def _client(self):
        if self._injected is not None:
            return self._injected
        region = str(setting(self.config, "REGION") or "").strip()
        if region:
            return boto3.client("kms", region_name=region)
        return boto3.client("kms")

    def encrypt(self, plaintext: str, context: Mapping[str, str]) -> str:
        ctx = canonical_context(context)
        key_id = self._key_id()
        client = self._client()

        def wrap(dek: bytes) -> bytes:
            response = client.encrypt(
                KeyId=key_id,
                Plaintext=dek,
                EncryptionContext=ctx,
            )
            blob = response["CiphertextBlob"]
            return blob if isinstance(blob, (bytes, bytearray)) else bytes(blob)

        return seal(plaintext, ctx, wrap)

    def decrypt(self, ciphertext: str, context: Mapping[str, str]) -> str:
        ctx = canonical_context(context)
        key_id = self._key_id()
        client = self._client()

        def unwrap(wrapped: bytes) -> bytes:
            response = client.decrypt(
                KeyId=key_id,
                CiphertextBlob=wrapped,
                EncryptionContext=ctx,
            )
            plain = response["Plaintext"]
            return plain if isinstance(plain, (bytes, bytearray)) else bytes(plain)

        return unseal(ciphertext, ctx, unwrap)
