"""Azure Key Vault secret submodel of SecretsModel.

Requires the Azure dependencies. Confirm they are installed before using
this submodel. An injected client does not import them.

The vault is ``KEY_VAULT_URL``. Secret names include ``WL_NAME``, the
portfolio, and the org; see ``azure_secret_name``.
"""

from __future__ import annotations

from renglo.config_names import setting
from renglo.secrets.names import SecretNotFound, scoped_name

_MAX_CHARS = 25000


def _not_found(exc: Exception) -> bool:
    code = str(getattr(exc, "error_code", "") or getattr(exc, "status_code", "") or "")
    return code in ("SecretNotFound", "404") or "SecretNotFound" in str(exc)


class SecretsModel:
    def __init__(self, config=None, tid=False, ip=False, client=None):
        self.config = config or {}
        self._injected = client
        self._cached = None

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
        from azure.keyvault.secrets import SecretClient

        self._cached = SecretClient(
            vault_url=self._vault_url(),
            credential=DefaultAzureCredential(),
        )
        return self._cached

    def _cloud_name(self, portfolio: str, org: str, name: str) -> tuple[str, str]:
        return scoped_name(self.config, portfolio, org, name, cloud="azure")

    def _require_value(self, value: str) -> str:
        if not isinstance(value, str) or value == "":
            raise ValueError("secret value must be a non-empty string")
        if len(value) > _MAX_CHARS:
            raise ValueError("secret value is too long")
        return value

    def put(self, portfolio: str, org: str, name: str, value: str) -> str:
        logical, cloud_name = self._cloud_name(portfolio, org, name)
        self._client().set_secret(cloud_name, self._require_value(value))
        return logical

    def get(self, portfolio: str, org: str, name: str) -> str:
        _logical, cloud_name = self._cloud_name(portfolio, org, name)
        try:
            secret = self._client().get_secret(cloud_name)
        except Exception as exc:
            if _not_found(exc):
                raise SecretNotFound(name) from exc
            raise
        text = getattr(secret, "value", None)
        if not isinstance(text, str):
            raise ValueError("secret does not contain a string value")
        return text

    def delete(self, portfolio: str, org: str, name: str) -> None:
        _logical, cloud_name = self._cloud_name(portfolio, org, name)
        try:
            self._client().begin_delete_secret(cloud_name)
        except Exception as exc:
            if _not_found(exc):
                raise SecretNotFound(name) from exc
            raise
