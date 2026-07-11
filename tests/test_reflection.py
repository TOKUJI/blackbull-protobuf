"""D2 — grpc.reflection.v1alpha.ServerReflection over the ASGI bridge."""
import pytest

from google.protobuf import descriptor_pb2

from blackbull.grpc import GrpcServiceRegistry, GrpcStatus
from blackbull.grpc.asgi import serve_grpc

import bbtest_pb2
from blackbull_protobuf import add_servicer, enable_health, enable_reflection
from blackbull_protobuf._descriptors import message_class

from helpers import grpc_scope, receive_stream, collector, response_messages, grpc_status

_Req = message_class('grpc.reflection.v1alpha.ServerReflectionRequest')
_Resp = message_class('grpc.reflection.v1alpha.ServerReflectionResponse')

_PATH = '/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo'


class Greeter:
    async def SayHello(self, request, context):
        return bbtest_pb2.HelloReply(message=f'Hello, {request.name}!')


def _registry():
    reg = GrpcServiceRegistry()
    add_servicer(reg, Greeter(), bbtest_pb2)

    async def raw(request, context):     # descriptor-less raw-bytes service
        return b''
    reg.add_method('/raw.Bytes/Do', raw)

    enable_health(reg)
    enable_reflection(reg)
    return reg


async def _ask(reg, *requests):
    """Send reflection requests down one stream; return decoded responses."""
    events, send = collector()
    await serve_grpc(
        reg, grpc_scope(_PATH),
        receive_stream(*[r.SerializeToString() for r in requests]), send)
    assert grpc_status(events) == 0
    return [_Resp.FromString(m) for m in response_messages(events)]


@pytest.mark.asyncio
async def test_list_services():
    reg = _registry()
    (resp,) = await _ask(reg, _Req(list_services=''))
    names = [s.name for s in resp.list_services_response.service]
    assert names == ['bbtest.Greeter', 'raw.Bytes',
                     'grpc.health.v1.Health',
                     'grpc.reflection.v1alpha.ServerReflection']


@pytest.mark.asyncio
async def test_file_containing_symbol_user_service():
    reg = _registry()
    (resp,) = await _ask(reg, _Req(file_containing_symbol='bbtest.Greeter'))
    protos = [descriptor_pb2.FileDescriptorProto.FromString(b)
              for b in resp.file_descriptor_response.file_descriptor_proto]
    assert [p.name for p in protos] == ['bbtest.proto']
    assert 'Greeter' in [s.name for s in protos[0].service]


@pytest.mark.asyncio
async def test_file_containing_symbol_method_and_message():
    reg = _registry()
    for symbol in ('bbtest.Greeter.SayHello', 'bbtest.HelloRequest'):
        (resp,) = await _ask(reg, _Req(file_containing_symbol=symbol))
        protos = resp.file_descriptor_response.file_descriptor_proto
        assert descriptor_pb2.FileDescriptorProto.FromString(
            protos[0]).name == 'bbtest.proto'


@pytest.mark.asyncio
async def test_nonexistent_method_symbol_is_not_found():
    """The method-symbol fallback must not loosely match: an unknown method
    on a real service stays NOT_FOUND."""
    reg = _registry()
    (resp,) = await _ask(reg, _Req(file_containing_symbol='bbtest.Greeter.Bogus'))
    assert resp.error_response.error_code == int(GrpcStatus.NOT_FOUND)


@pytest.mark.asyncio
async def test_file_containing_symbol_private_pool_service():
    """Our own vendored services resolve even though they live in the
    package's private pool, not the default one."""
    reg = _registry()
    (resp,) = await _ask(reg, _Req(file_containing_symbol='grpc.health.v1.Health'))
    protos = [descriptor_pb2.FileDescriptorProto.FromString(b)
              for b in resp.file_descriptor_response.file_descriptor_proto]
    assert [p.name for p in protos] == ['grpc/health/v1/health.proto']


@pytest.mark.asyncio
async def test_file_by_filename():
    reg = _registry()
    (resp,) = await _ask(reg, _Req(file_by_filename='bbtest.proto'))
    assert descriptor_pb2.FileDescriptorProto.FromString(
        resp.file_descriptor_response.file_descriptor_proto[0]
    ).name == 'bbtest.proto'


@pytest.mark.asyncio
async def test_unknown_symbol_is_in_stream_error_not_call_failure():
    reg = _registry()
    (resp,) = await _ask(reg, _Req(file_containing_symbol='no.such.Symbol'))
    assert resp.error_response.error_code == int(GrpcStatus.NOT_FOUND)
    # the response still echoes the request that failed
    assert resp.original_request.file_containing_symbol == 'no.such.Symbol'


@pytest.mark.asyncio
async def test_raw_bytes_service_listed_but_not_describable():
    reg = _registry()
    (resp,) = await _ask(reg, _Req(file_containing_symbol='raw.Bytes'))
    assert resp.error_response.error_code == int(GrpcStatus.NOT_FOUND)


@pytest.mark.asyncio
async def test_empty_request_is_invalid_argument():
    reg = _registry()
    (resp,) = await _ask(reg, _Req())
    assert resp.error_response.error_code == int(GrpcStatus.INVALID_ARGUMENT)


@pytest.mark.asyncio
async def test_multiple_requests_one_stream():
    reg = _registry()
    responses = await _ask(reg,
                           _Req(list_services=''),
                           _Req(file_containing_symbol='bbtest.Greeter'),
                           _Req(file_containing_symbol='nope'))
    assert len(responses) == 3
    assert responses[0].WhichOneof('message_response') == 'list_services_response'
    assert responses[1].WhichOneof('message_response') == 'file_descriptor_response'
    assert responses[2].WhichOneof('message_response') == 'error_response'
