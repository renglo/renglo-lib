"""Cloud-neutral ciphertext for one data key wrapped by the environment KEK.

The data key is random per message. AES-GCM binds the encryption context as
additional data, so a blob opened with a different context does not decrypt.
The KEK wrap is supplied by the cloud submodel.
"""

from __future__ import annotations

import base64
import json
import os
from collections.abc import Callable, Mapping

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

PREFIX = "renglo.crypto.v1."
_DEK_LEN = 32
_IV_LEN = 12


class CryptoError(ValueError):
    """The ciphertext could not be opened with the supplied context."""


def canonical_context(context: Mapping[str, str]) -> dict[str, str]:
    """Return a sorted string map. Empty keys or values are rejected."""
    if not isinstance(context, Mapping) or not context:
        raise ValueError("encryption context is required")
    cleaned: dict[str, str] = {}
    for key, value in context.items():
        name = str(key).strip()
        text = str(value).strip()
        if not name or not text:
            raise ValueError("encryption context keys and values must be non-empty")
        if len(name) > 256 or len(text) > 256:
            raise ValueError("encryption context entries must be at most 256 characters")
        cleaned[name] = text
    return dict(sorted(cleaned.items()))


def _aad(context: Mapping[str, str]) -> bytes:
    return json.dumps(
        canonical_context(context),
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def seal(plaintext: str, context: Mapping[str, str], wrap_dek: Callable[[bytes], bytes]) -> str:
    """Encrypt a string. ``wrap_dek`` wraps the 32-byte data key."""
    if not isinstance(plaintext, str) or plaintext == "":
        raise ValueError("plaintext must be a non-empty string")
    encoded = plaintext.encode("utf-8")
    if len(encoded) > 65536:
        raise ValueError("plaintext is too long")
    dek = os.urandom(_DEK_LEN)
    iv = os.urandom(_IV_LEN)
    ciphertext = AESGCM(dek).encrypt(iv, encoded, _aad(context))
    wrapped = wrap_dek(dek)
    if not isinstance(wrapped, (bytes, bytearray)) or not wrapped:
        raise ValueError("wrap_dek must return non-empty bytes")
    payload = {
        "v": 1,
        "dek": base64.b64encode(bytes(wrapped)).decode("ascii"),
        "iv": base64.b64encode(iv).decode("ascii"),
        "ct": base64.b64encode(ciphertext).decode("ascii"),
    }
    raw = base64.b64encode(
        json.dumps(payload, separators=(",", ":")).encode("utf-8")
    ).decode("ascii")
    return PREFIX + raw


def unseal(blob: str, context: Mapping[str, str], unwrap_dek: Callable[[bytes], bytes]) -> str:
    """Decrypt a string produced by ``seal``."""
    text = str(blob or "")
    if not text.startswith(PREFIX):
        raise CryptoError("ciphertext is not a renglo crypto blob")
    try:
        payload = json.loads(base64.b64decode(text[len(PREFIX):]))
        wrapped = base64.b64decode(payload["dek"])
        iv = base64.b64decode(payload["iv"])
        ciphertext = base64.b64decode(payload["ct"])
        dek = unwrap_dek(wrapped)
        if not isinstance(dek, (bytes, bytearray)) or len(dek) != _DEK_LEN:
            raise CryptoError("unwrapped data key has the wrong length")
        plain = AESGCM(bytes(dek)).decrypt(iv, ciphertext, _aad(context))
    except CryptoError:
        raise
    except Exception as exc:
        raise CryptoError("ciphertext could not be decrypted") from exc
    return plain.decode("utf-8")
