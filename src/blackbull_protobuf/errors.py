"""D4 — the gRPC rich error model (``google.rpc.Status`` details).

A handler can attach structured error details — ``BadRequest``,
``ErrorInfo``, ``RetryInfo``, … from ``google/rpc/error_details.proto`` —
that ride the ``grpc-status-details-bin`` trailer and are decoded on a grpcio
client by ``grpc_status.rpc_status.from_call``::

    from google.rpc import error_details_pb2
    from blackbull_protobuf import abort_with_details

    bad = error_details_pb2.BadRequest()
    bad.field_violations.add(field='name', description='must not be empty')
    abort_with_details(context, GrpcStatus.INVALID_ARGUMENT,
                       'name is required', details=[bad])

The ``code``/``message`` of the packed ``google.rpc.Status`` always mirror
the call's ``grpc-status``/``grpc-message`` — grpcio's ``from_call`` raises
on any mismatch, so the API takes them once and writes both places.
"""
from __future__ import annotations

import base64
from collections.abc import Iterable
from typing import NoReturn

from google.protobuf.message import Message
from google.rpc import status_pb2

from blackbull.grpc import GrpcStatus, GrpcError
from blackbull.grpc.asgi import GrpcContext

GRPC_DETAILS_METADATA_KEY = b'grpc-status-details-bin'


def status_details_trailer(status: GrpcStatus, message: str,
                           details: Iterable[Message] = ()
                           ) -> tuple[bytes, bytes]:
    """Build the ``grpc-status-details-bin`` trailer pair: a serialized
    ``google.rpc.Status`` (code, message, each detail packed into an
    ``Any``), base64-encoded without padding as gRPC binary metadata."""
    pb = status_pb2.Status(code=int(status), message=message)
    for detail in details:
        pb.details.add().Pack(detail)
    encoded = base64.b64encode(pb.SerializeToString()).rstrip(b'=')
    return (GRPC_DETAILS_METADATA_KEY, encoded)


def abort_with_details(context: GrpcContext, status: GrpcStatus,
                       message: str = '',
                       details: Iterable[Message] = ()) -> NoReturn:
    """End the call with *status* and structured *details* (protobuf
    messages), delivered in the ``grpc-status-details-bin`` trailer.

    Trailing metadata the handler already set is preserved (an earlier
    details-bin trailer is replaced); the transport delivers it with the
    error status per BlackBull ≥ 0.51.0.  Never returns — raises
    :class:`blackbull.grpc.GrpcError`.
    """
    trailer = status_details_trailer(status, message, details)
    kept = [(k, v) for k, v in context.trailing_metadata()
            if k != GRPC_DETAILS_METADATA_KEY]
    context.set_trailing_metadata(kept + [trailer])
    raise GrpcError(GrpcStatus(status), message)
