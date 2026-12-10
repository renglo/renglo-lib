"""Peer compute facade.

Callers construct this class. CLOUD selects ``renglo.schd.peers.peer_aws``
or ``renglo.schd.peers.peer_azure``. Shared code calls ``run``, ``start``,
and ``load_route``. Cloud clients stay inside those modules.
"""

from __future__ import annotations

from renglo.schd.peers.select import open_peer


class PeerModel:
    def __init__(self, config=None):
        object.__setattr__(self, "_impl", open_peer(config))

    def run(self, route, event, extension=""):
        return self._impl.run(route, event, extension)

    def start(self, route, event, extension=""):
        return self._impl.start(route, event, extension)

    def load_route(self, handle):
        return self._impl.load_route(handle)

    def deployment_stage(self):
        return self._impl.deployment_stage()

    def on_remote(self):
        return self._impl.on_remote()

    def defer(self, event):
        return self._impl.defer(event)

    def run_long(self, extension, handler, payload):
        return self._impl.run_long(extension, handler, payload)

    def start_long(self, extension, handler, payload):
        return self._impl.start_long(extension, handler, payload)

    def storage_config(self, extension):
        return self._impl.storage_config(extension)

    def put_async(self, extension, kind, request_id, document):
        return self._impl.put_async(extension, kind, request_id, document)

    def read_async(self, extension, kind, request_id):
        return self._impl.read_async(extension, kind, request_id)

    def image_base(self, extension):
        return self._impl.image_base(extension)

    def task_image_base(self, extension):
        return self._impl.task_image_base(extension)

    def local_images(self, extension):
        return self._impl.local_images(extension)

    def credential_env(self):
        return self._impl.credential_env()

    def credential_mount(self):
        return self._impl.credential_mount()

    def task_container_env(self, request_id, storage, payload_key, result_key, status_key):
        return self._impl.task_container_env(request_id, storage, payload_key, result_key, status_key)

    def async_keys(self, extension, request_id):
        return self._impl.async_keys(extension, request_id)

    def __getattr__(self, name):
        return getattr(object.__getattribute__(self, "_impl"), name)
