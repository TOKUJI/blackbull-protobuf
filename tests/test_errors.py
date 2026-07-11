"""D4 — rich error details: google.rpc.Status in grpc-status-details-bin."""
import base64

import pytest

from google.rpc import status_pb2, error_details_pb2

from blackbull.grpc import GrpcServiceRegistry, GrpcStatus, GrpcError, encode_message
from blackbull.grpc.asgi import serve_grpc, GrpcContext

import bbtest_pb2
from blackbull_protobuf import (
    add_servicer, abort_with_details, status_details_trailer,
)
from blackbull_protobuf.errors import GRPC_DETAILS_METADATA_KEY

from helpers import grpc_scope, receive_with, collector, trailers_of


def _bad_request():
    bad = error_details_pb2.BadRequest()
    bad.field_violations.add(field='name', description='must not be empty')
    return bad


def _decode_trailer(value: bytes) -> status_pb2.Status:
    padded = value + b'=' * (-len(value) % 4)
    return status_pb2.Status.FromString(base64.b64decode(padded))


class TestStatusDetailsTrailer:
    def test_key_and_unpadded_base64(self):
        key, value = status_details_trailer(GrpcStatus.INVALID_ARGUMENT, 'bad')
        assert key == GRPC_DETAILS_METADATA_KEY == b'grpc-status-details-bin'
        assert not value.endswith(b'=')          # gRPC binary metadata style

    def test_round_trip_with_details(self):
        _, value = status_details_trailer(
            GrpcStatus.INVALID_ARGUMENT, 'name is required', [_bad_request()])
        status = _decode_trailer(value)
        assert status.code == int(GrpcStatus.INVALID_ARGUMENT)
        assert status.message == 'name is required'
        unpacked = error_details_pb2.BadRequest()
        assert status.details[0].Unpack(unpacked)
        assert unpacked.field_violations[0].field == 'name'


class TestAbortWithDetails:
    def test_raises_grpc_error_and_sets_trailer(self):
        ctx = GrpcContext({'type': 'http', 'headers': []})
        with pytest.raises(GrpcError) as exc:
            abort_with_details(ctx, GrpcStatus.INVALID_ARGUMENT,
                               'name is required', [_bad_request()])
        assert exc.value.status == GrpcStatus.INVALID_ARGUMENT
        assert exc.value.details == 'name is required'
        (key, value), = ctx.trailing_metadata()
        assert key == GRPC_DETAILS_METADATA_KEY
        assert _decode_trailer(value).message == 'name is required'

    def test_preserves_other_trailing_metadata(self):
        ctx = GrpcContext({'type': 'http', 'headers': []})
        ctx.set_trailing_metadata([(b'x-request-id', b'42')])
        with pytest.raises(GrpcError):
            abort_with_details(ctx, GrpcStatus.NOT_FOUND, 'gone')
        md = dict(ctx.trailing_metadata())
        assert md[b'x-request-id'] == b'42'
        assert GRPC_DETAILS_METADATA_KEY in md

    def test_replaces_stale_details_trailer(self):
        ctx = GrpcContext({'type': 'http', 'headers': []})
        with pytest.raises(GrpcError):
            abort_with_details(ctx, GrpcStatus.NOT_FOUND, 'first')
        with pytest.raises(GrpcError):
            abort_with_details(ctx, GrpcStatus.NOT_FOUND, 'second')
        values = [v for k, v in ctx.trailing_metadata()
                  if k == GRPC_DETAILS_METADATA_KEY]
        assert len(values) == 1
        assert _decode_trailer(values[0]).message == 'second'


@pytest.mark.asyncio
async def test_details_ride_the_wire_through_serve_grpc():
    """End-to-end over the ASGI bridge: the error trailers carry both the
    canonical grpc-status/message and the packed google.rpc.Status, and the
    two agree (grpcio's rpc_status.from_call verifies exactly that)."""
    class Failing:
        async def SayHello(self, request, context):
            abort_with_details(context, GrpcStatus.INVALID_ARGUMENT,
                               'name is required', [_bad_request()])

    reg = GrpcServiceRegistry()
    add_servicer(reg, Failing(), bbtest_pb2.DESCRIPTOR.services_by_name['Greeter'])

    events, send = collector()
    await serve_grpc(
        reg, grpc_scope('/bbtest.Greeter/SayHello'),
        receive_with(encode_message(
            bbtest_pb2.HelloRequest(name='').SerializeToString())), send)

    tr = trailers_of(events)
    assert int(tr[b'grpc-status']) == int(GrpcStatus.INVALID_ARGUMENT)
    assert tr[b'grpc-message'] == b'name is required'
    status = _decode_trailer(tr[GRPC_DETAILS_METADATA_KEY])
    assert status.code == int(GrpcStatus.INVALID_ARGUMENT)
    assert status.message == 'name is required'
    unpacked = error_details_pb2.BadRequest()
    assert status.details[0].Unpack(unpacked)
    assert unpacked.field_violations[0].description == 'must not be empty'
