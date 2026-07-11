"""Protobuf integration for BlackBull's gRPC support.

The framework core (``blackbull.grpc``) is deliberately protobuf-free —
handlers exchange raw message bytes.  This optional package adds everything
whose payloads *are* protobuf on the wire, plugged into the core's public
seams (``GrpcServiceRegistry``, ``GrpcContext``, ``GrpcStatus``,
``serve_grpc``):

- :func:`~blackbull_protobuf.adapter.add_servicer` — object-typed handlers
  from generated ``*_pb2`` modules (D1).
- :func:`~blackbull_protobuf.health.enable_health` —
  ``grpc.health.v1.Health`` ``Check``/``Watch`` with a settable per-service
  status map (D3).
- :func:`~blackbull_protobuf.reflection.enable_reflection` —
  ``grpc.reflection.v1alpha.ServerReflection`` so ``grpcurl``/Postman work
  without local ``.proto`` files (D2).
- :func:`~blackbull_protobuf.errors.abort_with_details` — rich error details
  (``google.rpc.Status`` in the ``grpc-status-details-bin`` trailer) (D4).

Install as ``pip install 'blackbull[protobuf]'``; the raw-bytes handler path
in core is untouched and remains fully functional without this package.
"""
from .adapter import add_servicer, registered_service_descriptors
from .health import HealthService, enable_health
from .reflection import enable_reflection
from .errors import abort_with_details, status_details_trailer

__all__ = [
    'add_servicer', 'registered_service_descriptors',
    'HealthService', 'enable_health',
    'enable_reflection',
    'abort_with_details', 'status_details_trailer',
]
