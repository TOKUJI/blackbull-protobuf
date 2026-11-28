"""D1 — servicer adapter: object-typed handlers wired onto GrpcServiceRegistry."""
import pytest

from blackbull.grpc import GrpcServiceRegistry, GrpcStatus, GrpcError, encode_message
from blackbull.grpc.asgi import serve_grpc

import bbtest_pb2
from blackbull_protobuf import add_servicer, registered_service_descriptors

from helpers import (
    grpc_connection, receive_with, receive_stream, collector,
    response_messages, trailers_of, grpc_status,
)


class Greeter:
    """Servicer implementing all four RPC kinds (duck-typed — no generated
    base class needed; method names match the bbtest.Greeter descriptor)."""

    async def SayHello(self, request, context):
        return bbtest_pb2.HelloReply(message=f'Hello, {request.name}!')

    async def LotsOfReplies(self, request, context):
        for i in range(3):
            yield bbtest_pb2.HelloReply(message=f'{request.name} #{i}')

    async def LotsOfGreetings(self, request_iter, context):
        names = [r.name async for r in request_iter]
        return bbtest_pb2.HelloReply(message=f'Hello, {", ".join(names)}!')

    async def BidiHello(self, request_iter, context):
        async for r in request_iter:
            yield bbtest_pb2.HelloReply(message=f'Hi {r.name}')


def _registry(servicer=None):
    reg = GrpcServiceRegistry()
    desc = add_servicer(reg, servicer or Greeter(), bbtest_pb2)
    return reg, desc


def _req(name):
    return encode_message(bbtest_pb2.HelloRequest(name=name).SerializeToString())


# ---------------------------------------------------------------------------
# Registration / descriptor resolution
# ---------------------------------------------------------------------------

class TestRegistration:
    def test_registers_implemented_methods(self):
        reg, _ = _registry()
        paths = reg.methods()
        assert '/bbtest.Greeter/SayHello' in paths
        assert '/bbtest.Greeter/LotsOfReplies' in paths
        assert '/bbtest.Greeter/LotsOfGreetings' in paths
        assert '/bbtest.Greeter/BidiHello' in paths

    def test_unimplemented_method_not_registered(self):
        reg, _ = _registry()
        assert reg.lookup('/bbtest.Greeter/NeverImplemented') is None

    def test_streaming_kinds_mapped(self):
        reg, _ = _registry()
        m = reg.lookup_method('/bbtest.Greeter/SayHello')
        assert (m.streaming, m.client_streaming) == (False, False)
        m = reg.lookup_method('/bbtest.Greeter/LotsOfReplies')
        assert (m.streaming, m.client_streaming) == (True, False)
        m = reg.lookup_method('/bbtest.Greeter/LotsOfGreetings')
        assert (m.streaming, m.client_streaming) == (False, True)
        m = reg.lookup_method('/bbtest.Greeter/BidiHello')
        assert (m.streaming, m.client_streaming) == (True, True)

    def test_returns_service_descriptor(self):
        _, desc = _registry()
        assert desc.full_name == 'bbtest.Greeter'

    def test_accepts_service_descriptor_directly(self):
        reg = GrpcServiceRegistry()
        desc = bbtest_pb2.DESCRIPTOR.services_by_name['Greeter']
        assert add_servicer(reg, Greeter(), desc) is desc
        assert reg.lookup('/bbtest.Greeter/SayHello') is not None

    def test_side_table_records_descriptor(self):
        reg, desc = _registry()
        assert registered_service_descriptors(reg) == {'bbtest.Greeter': desc}

    def test_unresolvable_source_raises(self):
        reg = GrpcServiceRegistry()
        with pytest.raises(TypeError):
            add_servicer(reg, Greeter(), source=42)

    def test_implicit_resolution_by_class_name(self):
        # No source: the servicer's own module imports bbtest_pb2 and the
        # class name matches the service — resolved automatically.
        reg = GrpcServiceRegistry()
        desc = add_servicer(reg, Greeter())
        assert desc.full_name == 'bbtest.Greeter'

    def test_implicit_resolution_requires_name_match(self):
        # A class whose name matches no service must not fall back to "the
        # only service in some imported file" — that match would be silent
        # and wrong.
        class Unrelated:
            async def SayHello(self, request, context):
                return bbtest_pb2.HelloReply()

        reg = GrpcServiceRegistry()
        with pytest.raises(TypeError):
            add_servicer(reg, Unrelated())

    def test_sync_override_raises(self):
        class Bad(Greeter):
            def SayHello(self, request, context):   # not async — a bug
                return bbtest_pb2.HelloReply()

        reg = GrpcServiceRegistry()
        with pytest.raises(TypeError):
            add_servicer(reg, Bad(), bbtest_pb2)

    def test_wrong_kind_raises(self):
        class Bad(Greeter):
            async def SayHello(self, request, context):   # unary declared…
                yield bbtest_pb2.HelloReply()             # …but streams

        reg = GrpcServiceRegistry()
        with pytest.raises(TypeError):
            add_servicer(reg, Bad(), bbtest_pb2)


# ---------------------------------------------------------------------------
# The four RPC kinds through the native handler
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_unary_unary():
    reg, _ = _registry()
    events, send = collector()
    await serve_grpc(reg, grpc_connection('/bbtest.Greeter/SayHello'),
                     receive_with(_req('BlackBull')), send)
    assert grpc_status(events) == 0
    (raw,) = response_messages(events)
    assert bbtest_pb2.HelloReply.FromString(raw).message == 'Hello, BlackBull!'


@pytest.mark.asyncio
async def test_unary_stream():
    reg, _ = _registry()
    events, send = collector()
    await serve_grpc(reg, grpc_connection('/bbtest.Greeter/LotsOfReplies'),
                     receive_with(_req('x')), send)
    assert grpc_status(events) == 0
    replies = [bbtest_pb2.HelloReply.FromString(m).message
               for m in response_messages(events)]
    assert replies == ['x #0', 'x #1', 'x #2']


@pytest.mark.asyncio
async def test_stream_unary():
    reg, _ = _registry()
    events, send = collector()
    await serve_grpc(
        reg, grpc_connection('/bbtest.Greeter/LotsOfGreetings'),
        receive_stream(bbtest_pb2.HelloRequest(name='a').SerializeToString(),
                       bbtest_pb2.HelloRequest(name='b').SerializeToString()),
        send)
    assert grpc_status(events) == 0
    (raw,) = response_messages(events)
    assert bbtest_pb2.HelloReply.FromString(raw).message == 'Hello, a, b!'


@pytest.mark.asyncio
async def test_stream_stream():
    reg, _ = _registry()
    events, send = collector()
    await serve_grpc(
        reg, grpc_connection('/bbtest.Greeter/BidiHello'),
        receive_stream(bbtest_pb2.HelloRequest(name='a').SerializeToString(),
                       bbtest_pb2.HelloRequest(name='b').SerializeToString()),
        send)
    assert grpc_status(events) == 0
    replies = [bbtest_pb2.HelloReply.FromString(m).message
               for m in response_messages(events)]
    assert replies == ['Hi a', 'Hi b']


# ---------------------------------------------------------------------------
# Boundary behaviour
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_malformed_request_bytes_is_internal():
    reg, _ = _registry()
    events, send = collector()
    await serve_grpc(reg, grpc_connection('/bbtest.Greeter/SayHello'),
                     receive_with(encode_message(b'\xff\xff\xff\xff')), send)
    assert grpc_status(events) == int(GrpcStatus.INTERNAL)


@pytest.mark.asyncio
async def test_wrong_response_type_is_internal():
    class Bad(Greeter):
        async def SayHello(self, request, context):
            return bbtest_pb2.HelloRequest(name='not a reply')

    reg, _ = _registry(Bad())
    events, send = collector()
    await serve_grpc(reg, grpc_connection('/bbtest.Greeter/SayHello'),
                     receive_with(_req('x')), send)
    assert grpc_status(events) == int(GrpcStatus.INTERNAL)


@pytest.mark.asyncio
async def test_none_response_is_internal():
    class Bad(Greeter):
        async def SayHello(self, request, context):
            return None

    reg, _ = _registry(Bad())
    events, send = collector()
    await serve_grpc(reg, grpc_connection('/bbtest.Greeter/SayHello'),
                     receive_with(_req('x')), send)
    assert grpc_status(events) == int(GrpcStatus.INTERNAL)


@pytest.mark.asyncio
async def test_grpc_error_passes_through():
    class Failing(Greeter):
        async def SayHello(self, request, context):
            raise GrpcError(GrpcStatus.PERMISSION_DENIED, 'no')

    reg, _ = _registry(Failing())
    events, send = collector()
    await serve_grpc(reg, grpc_connection('/bbtest.Greeter/SayHello'),
                     receive_with(_req('x')), send)
    tr = trailers_of(events)
    assert int(tr[b'grpc-status']) == int(GrpcStatus.PERMISSION_DENIED)
    assert tr[b'grpc-message'] == b'no'
