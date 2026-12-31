"""CryptoModel seals a string with one environment key and a caller context."""

from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from renglo.crypto.crypto_model import CryptoModel
from renglo.crypto.envelope import CryptoError


class FakeKms:
    def encrypt(self, **kwargs):
        ctx = json.dumps(kwargs["EncryptionContext"], sort_keys=True).encode()
        body = b"\0".join([kwargs["KeyId"].encode(), ctx, kwargs["Plaintext"]])
        return {"CiphertextBlob": body}

    def decrypt(self, **kwargs):
        key_id, ctx, dek = kwargs["CiphertextBlob"].split(b"\0", 2)
        expected = json.dumps(kwargs["EncryptionContext"], sort_keys=True).encode()
        if ctx != expected or key_id != kwargs["KeyId"].encode():
            raise RuntimeError("encryption context mismatch")
        return {"Plaintext": dek}


class FakeVaultKey:
    def wrap_key(self, _algorithm, dek):
        return type("Wrap", (), {"encrypted_key": b"wrap:" + dek})()

    def unwrap_key(self, _algorithm, wrapped):
        if not wrapped.startswith(b"wrap:"):
            raise RuntimeError("bad wrap")
        return type("Unwrap", (), {"key": wrapped[len(b"wrap:"):]})()


class TestCryptoModel(unittest.TestCase):
    def test_aws_roundtrip_uses_environment_alias(self):
        kms = FakeKms()
        model = CryptoModel({"CLOUD": "aws", "WL_NAME": "acme-dev"}, client=kms)
        blob = model.encrypt("client-secret", {"ring": "sources", "org": "o1"})
        self.assertTrue(blob.startswith("renglo.crypto.v1."))
        self.assertEqual(
            model.decrypt(blob, {"org": "o1", "ring": "sources"}),
            "client-secret",
        )

    def test_aws_rejects_a_different_context(self):
        model = CryptoModel({"CLOUD": "aws", "WL_NAME": "acme-dev"}, client=FakeKms())
        blob = model.encrypt("client-secret", {"ring": "sources"})
        with self.assertRaises(CryptoError):
            model.decrypt(blob, {"ring": "other"})

    def test_aws_key_alias_follows_the_environment_id(self):
        seen = {}

        class Recording(FakeKms):
            def encrypt(self, **kwargs):
                seen["key"] = kwargs["KeyId"]
                return super().encrypt(**kwargs)

        model = CryptoModel({"CLOUD": "aws", "WL_NAME": "acme-dev"}, client=Recording())
        model.encrypt("client-secret", {"ring": "sources"})
        self.assertEqual(seen["key"], "alias/acme-dev")

    def test_azure_roundtrip_with_an_injected_client(self):
        model = CryptoModel(
            {"CLOUD": "azure", "WL_NAME": "acme-dev", "KEY_VAULT_URL": "https://vault.example/"},
            client=FakeVaultKey(),
        )
        blob = model.encrypt("client-secret", {"ring": "sources"})
        self.assertEqual(model.decrypt(blob, {"ring": "sources"}), "client-secret")

    def test_missing_environment_is_rejected(self):
        model = CryptoModel({"CLOUD": "aws"}, client=FakeKms())
        with self.assertRaises(ValueError):
            model.encrypt("client-secret", {"ring": "sources"})


if __name__ == "__main__":
    unittest.main()
