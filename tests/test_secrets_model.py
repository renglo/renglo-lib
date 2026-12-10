"""SecretsModel stores a string under a logical name scoped by org."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from botocore.exceptions import ClientError

from renglo.secrets.names import azure_secret_name, aws_secret_name, scoped_name
from renglo.secrets.secrets_model import SecretsModel
from renglo.secrets import SecretNotFound


def _client_error(code: str, operation: str) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": code}}, operation)


class FakeSecrets:
    def __init__(self):
        self.store = {}

    def create_secret(self, Name, SecretString):
        if Name in self.store:
            raise _client_error("ResourceExistsException", "CreateSecret")
        self.store[Name] = SecretString

    def put_secret_value(self, SecretId, SecretString):
        self.store[SecretId] = SecretString

    def get_secret_value(self, SecretId):
        if SecretId not in self.store:
            raise _client_error("ResourceNotFoundException", "GetSecretValue")
        return {"SecretString": self.store[SecretId]}

    def delete_secret(self, SecretId, RecoveryWindowInDays):
        self.store.pop(SecretId)


class FakeVault:
    def __init__(self):
        self.store = {}

    def set_secret(self, name, value):
        self.store[name] = value

    def get_secret(self, name):
        if name not in self.store:
            raise type("HttpResponseError", (Exception,), {"error_code": "SecretNotFound"})(
                "SecretNotFound"
            )
        return type("Secret", (), {"value": self.store[name]})()

    def begin_delete_secret(self, name):
        if name not in self.store:
            raise type("HttpResponseError", (Exception,), {"error_code": "SecretNotFound"})(
                "SecretNotFound"
            )
        del self.store[name]


PORT = "11111111-1111-1111-1111-111111111111"
ORG = "22222222-2222-2222-2222-222222222222"
OTHER_ORG = "33333333-3333-3333-3333-333333333333"


class TestSecretNames(unittest.TestCase):
    def test_aws_name_is_environment_portfolio_org_and_logical_path(self):
        logical, cloud = scoped_name(
            {"WL_NAME": "acme-dev"},
            PORT,
            ORG,
            "manual/one",
            cloud="aws",
        )
        self.assertEqual(logical, "manual/one")
        self.assertEqual(cloud, f"acme-dev/{PORT}/{ORG}/manual/one")
        self.assertEqual(aws_secret_name("acme-dev", f"{PORT}/{ORG}/manual/one"), cloud)

    def test_azure_hashes_a_name_that_does_not_fit(self):
        logical = "sources/" + "/".join(["a" * 36, "b" * 36, "c" * 36])
        name = azure_secret_name("acme-dev", logical)
        self.assertLessEqual(len(name), 127)
        self.assertTrue(name.startswith("acme-dev--"))
        self.assertNotIn("/", name)
        self.assertEqual(name, azure_secret_name("acme-dev", logical))

    def test_azure_keeps_a_short_readable_name(self):
        self.assertEqual(
            azure_secret_name("acme-dev", "sources/one"),
            "acme-dev--sources--one",
        )

    def test_azure_hash_includes_the_org(self):
        logical = "sources/" + "/".join(["a" * 36, "b" * 36, "c" * 36])
        _, left = scoped_name({"WL_NAME": "acme-dev"}, PORT, ORG, logical, cloud="azure")
        _, right = scoped_name(
            {"WL_NAME": "acme-dev"}, PORT, OTHER_ORG, logical, cloud="azure"
        )
        self.assertNotEqual(left, right)
        self.assertLessEqual(len(left), 127)
        self.assertNotIn("/", left)

class TestSecretsModel(unittest.TestCase):
    def test_aws_put_updates_the_same_secret(self):
        client = FakeSecrets()
        model = SecretsModel({"CLOUD": "aws", "WL_NAME": "acme-dev"}, client=client)
        self.assertEqual(model.put(PORT, ORG, "sources/one", "first"), "sources/one")
        self.assertEqual(model.put(PORT, ORG, "sources/one", "second"), "sources/one")
        self.assertEqual(client.store, {f"acme-dev/{PORT}/{ORG}/sources/one": "second"})
        self.assertEqual(model.get(PORT, ORG, "sources/one"), "second")
        model.delete(PORT, ORG, "sources/one")
        with self.assertRaises(SecretNotFound):
            model.get(PORT, ORG, "sources/one")

    def test_another_org_is_a_different_secret(self):
        client = FakeSecrets()
        model = SecretsModel({"CLOUD": "aws", "WL_NAME": "acme-dev"}, client=client)
        model.put(PORT, ORG, "manual/one", "ours")
        model.put(PORT, OTHER_ORG, "manual/one", "theirs")
        self.assertEqual(model.get(PORT, ORG, "manual/one"), "ours")
        self.assertEqual(model.get(PORT, OTHER_ORG, "manual/one"), "theirs")

    def test_azure_put_uses_the_vault_name(self):
        client = FakeVault()
        model = SecretsModel(
            {"CLOUD": "azure", "WL_NAME": "acme-dev", "KEY_VAULT_URL": "https://vault.example/"},
            client=client,
        )
        model.put(PORT, ORG, "sources/one", "token")
        self.assertEqual(
            client.store,
            {f"acme-dev--{PORT}--{ORG}--sources--one": "token"},
        )
        self.assertEqual(model.get(PORT, ORG, "sources/one"), "token")

    def test_logical_name_rejects_a_double_hyphen(self):
        model = SecretsModel({"CLOUD": "aws", "WL_NAME": "acme-dev"}, client=FakeSecrets())
        with self.assertRaises(ValueError):
            model.put(PORT, ORG, "sources--one", "token")

    def test_portfolio_cannot_carry_a_slash(self):
        model = SecretsModel({"CLOUD": "aws", "WL_NAME": "acme-dev"}, client=FakeSecrets())
        with self.assertRaises(ValueError):
            model.put(f"{PORT}/extra", ORG, "manual/one", "token")

if __name__ == "__main__":
    unittest.main()
