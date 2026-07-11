"""D3 — the standard gRPC health service (``grpc.health.v1.Health``).

The common Kubernetes / load-balancer probe surface: ``Check`` (unary) reads
a per-service serving status; ``Watch`` (server-streaming) pushes the current
status immediately and again on every change.  Statuses live in a settable
map owned by :class:`HealthService`, so an application can flip a service to
``NOT_SERVING`` during drain and back.

The message types come from this package's private descriptor pool
(``_descriptors``) — no generated code, no collision with
``grpcio-health-checking`` gencode a host application may import.
"""
from __future__ import annotations

import asyncio

from blackbull.grpc import GrpcServiceRegistry, GrpcStatus, GrpcError

from . import _descriptors
from .adapter import _from_bytes, _record_service

_HealthCheckRequest = _descriptors.message_class('grpc.health.v1.HealthCheckRequest')
_HealthCheckResponse = _descriptors.message_class('grpc.health.v1.HealthCheckResponse')

_SERVICE = _descriptors.HEALTH_FILE.services_by_name['Health']


class HealthService:
    """Settable serving-status map behind ``Check`` and ``Watch``.

    Statuses are the ``HealthCheckResponse.ServingStatus`` enum values,
    exposed as class attributes.  The empty service name ``''`` — the
    "server as a whole" per the health-checking protocol — starts SERVING;
    every other service is unknown until :meth:`set` names it.
    """

    _STATUS_ENUM = _HealthCheckResponse.DESCRIPTOR.enum_types_by_name['ServingStatus']
    UNKNOWN: int = _STATUS_ENUM.values_by_name['UNKNOWN'].number
    SERVING: int = _STATUS_ENUM.values_by_name['SERVING'].number
    NOT_SERVING: int = _STATUS_ENUM.values_by_name['NOT_SERVING'].number
    SERVICE_UNKNOWN: int = _STATUS_ENUM.values_by_name['SERVICE_UNKNOWN'].number

    def __init__(self) -> None:
        self._statuses: dict[str, int] = {'': self.SERVING}
        self._watchers: dict[str, set[asyncio.Queue]] = {}

    def set(self, service: str, status: int) -> None:
        """Set *service*'s serving status and notify its ``Watch`` streams.

        *service* is the fully-qualified service name (or ``''`` for the
        server as a whole); *status* is one of the class's status constants.
        """
        status = self._STATUS_ENUM.values_by_number[status].number   # validate
        self._statuses[service] = status
        for queue in self._watchers.get(service, ()):
            queue.put_nowait(status)

    def get(self, service: str = '') -> int | None:
        """Current status of *service*, or ``None`` if it was never set."""
        return self._statuses.get(service)

    async def _check(self, request: bytes, context) -> bytes:
        req = _from_bytes(_HealthCheckRequest, request)
        status = self._statuses.get(req.service)
        if status is None:
            # The protocol: Check on an unknown service fails NOT_FOUND
            # (unlike Watch, which reports SERVICE_UNKNOWN and stays open).
            raise GrpcError(GrpcStatus.NOT_FOUND, 'unknown service')
        return _HealthCheckResponse(status=status).SerializeToString()

    async def _watch(self, request: bytes, context):
        req = _from_bytes(_HealthCheckRequest, request)
        service = req.service
        queue: asyncio.Queue = asyncio.Queue()
        self._watchers.setdefault(service, set()).add(queue)
        try:
            last = self._statuses.get(service, self.SERVICE_UNKNOWN)
            yield _HealthCheckResponse(status=last).SerializeToString()
            while True:
                status = await queue.get()
                if status != last:      # only report changes
                    last = status
                    yield _HealthCheckResponse(status=status).SerializeToString()
        finally:
            self._watchers[service].discard(queue)


def enable_health(registry: GrpcServiceRegistry) -> HealthService:
    """Register ``grpc.health.v1.Health`` (``Check`` + ``Watch``) on
    *registry* and return the :class:`HealthService` whose :meth:`~HealthService.set`
    controls the reported statuses."""
    service = HealthService()
    registry.add_method(f'/{_SERVICE.full_name}/Check', service._check,
                        streaming=False, client_streaming=False)
    registry.add_method(f'/{_SERVICE.full_name}/Watch', service._watch,
                        streaming=True, client_streaming=False)
    _record_service(registry, _SERVICE)
    return service
