"""AWS Secrets Manager submodel of SecretsModel.

Secret names are ``{WL_NAME}/{portfolio}/{org}/{logical}``. A second put
updates the same secret instead of creating another one.
"""

from __future__ import annotations

import boto3
from botocore.exceptions import ClientError

from renglo.config_names import setting
from renglo.secrets.names import SecretNotFound, scoped_name

_MAX_CHARS = 25000
_EXISTS = "ResourceExistsException"
_MISSING = "ResourceNotFoundException"


def _error_code(exc: Exception) -> str:
    response = getattr(exc, "response", None) or {}
    return str((response.get("Error") or {}).get("Code") or "")


class SecretsModel:
    def __init__(self, config=None, tid=False, ip=False, client=None):
        self.config = config or {}
        self._injected = client

    def _client(self):
        if self._injected is not None:
            return self._injected
        region = str(setting(self.config, "REGION") or "").strip()
        if region:
            return boto3.client("secretsmanager", region_name=region)
        return boto3.client("secretsmanager")

    def _cloud_name(self, portfolio: str, org: str, name: str) -> tuple[str, str]:
        return scoped_name(self.config, portfolio, org, name, cloud="aws")

    def _require_value(self, value: str) -> str:
        if not isinstance(value, str) or value == "":
            raise ValueError("secret value must be a non-empty string")
        if len(value) > _MAX_CHARS:
            raise ValueError("secret value is too long")
        return value

    def put(self, portfolio: str, org: str, name: str, value: str) -> str:
        logical, cloud_name = self._cloud_name(portfolio, org, name)
        secret = self._require_value(value)
        client = self._client()
        try:
            client.create_secret(Name=cloud_name, SecretString=secret)
        except ClientError as exc:
            if _error_code(exc) != _EXISTS:
                raise
            client.put_secret_value(SecretId=cloud_name, SecretString=secret)
        return logical

    def get(self, portfolio: str, org: str, name: str) -> str:
        _logical, cloud_name = self._cloud_name(portfolio, org, name)
        try:
            response = self._client().get_secret_value(SecretId=cloud_name)
        except ClientError as exc:
            if _error_code(exc) == _MISSING:
                raise SecretNotFound(name) from exc
            raise
        text = response.get("SecretString")
        if not isinstance(text, str):
            raise ValueError("secret does not contain a string value")
        return text

    def delete(self, portfolio: str, org: str, name: str) -> None:
        _logical, cloud_name = self._cloud_name(portfolio, org, name)
        try:
            self._client().delete_secret(SecretId=cloud_name, RecoveryWindowInDays=7)
        except ClientError as exc:
            if _error_code(exc) == _MISSING:
                raise SecretNotFound(name) from exc
            raise
