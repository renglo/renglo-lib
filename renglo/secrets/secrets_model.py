"""SecretsModel interface.

Callers construct this class. CLOUD in config selects
renglo.secrets.submodels.secrets_model_<implementation>: aws, azure, or another submodel.

``name`` is a logical path. The environment, portfolio, and org are applied
inside the submodel, so the caller keeps the logical name, never a cloud ARN.
"""

from __future__ import annotations

from renglo.submodel import load_submodel


def _submodel(config):
    return load_submodel("renglo.secrets.submodels", "secrets_model", "SecretsModel", config)


class SecretsModel:
    def __init__(self, config=None, tid=False, ip=False, client=None):
        cls = _submodel(config)
        object.__setattr__(self, "_impl", cls(config, tid, ip, client))

    def put(self, portfolio: str, org: str, name: str, value: str) -> str:
        """Store a secret for this org and return its logical name."""
        return self._impl.put(portfolio, org, name, value)

    def get(self, portfolio: str, org: str, name: str) -> str:
        """Return the secret value. Missing names raise SecretNotFound."""
        return self._impl.get(portfolio, org, name)

    def delete(self, portfolio: str, org: str, name: str) -> None:
        """Schedule the secret for deletion."""
        self._impl.delete(portfolio, org, name)

    def __getattr__(self, name):
        return getattr(object.__getattribute__(self, "_impl"), name)

    def __setattr__(self, name, value):
        if name == "_impl":
            object.__setattr__(self, name, value)
            return
        setattr(self._impl, name, value)
