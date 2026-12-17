"""D2 — grpc.reflection.{v1alpha,v1}.ServerReflection over the ASGI bridge.

Every test runs against both package versions (wire-identical protocol;
newer clients probe v1 first, grpcurl falls back to v1alpha).
"""
import pytest

from google.protobuf import descriptor_pb2, descriptor_pool

from blackbull.grpc import GrpcServiceRegistry, GrpcStatus
from blackbull.grpc.asgi import serve_grpc

import bbtest_pb2
from blackbull_protobuf import add_servicer, enable_health, enable_reflection
from blackbull_protobuf import _descriptors
from blackbull_protobuf._descriptors import message_class

from helpers import grpc_connection, receive_stream, collector, response_messages, grpc_status

@pytest.fixture(params=['v1alpha', 'v1'])
def refl(request):
    """(RequestClass, ResponseClass, method path) for one reflection version."""
    pkg = f'grpc.reflection.{request.param}'
    return (message_class(f'{pkg}.ServerReflectionRequest'),
            message_class(f'{pkg}.ServerReflectionResponse'),
            f'/{pkg}.ServerReflection/ServerReflectionInfo')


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


async def _ask(refl, reg, *requests):
    """Send reflection requests down one stream; return decoded responses."""
    _, resp_cls, path = refl
    events, send = collector()
    await serve_grpc(
        reg, grpc_connection(path),
        receive_stream(*[r.SerializeToString() for r in requests]), send)
    assert grpc_status(events) == 0
    return [resp_cls.FromString(m) for m in response_messages(events)]


@pytest.mark.asyncio
async def test_list_services(refl):
    _Req, _, _ = refl
    reg = _registry()
    (resp,) = await _ask(refl, reg, _Req(list_services=''))
    names = [s.name for s in resp.list_services_response.service]
    assert names == ['bbtest.Greeter', 'raw.Bytes',
                     'grpc.health.v1.Health',
                     'grpc.reflection.v1alpha.ServerReflection',
                     'grpc.reflection.v1.ServerReflection']


@pytest.mark.asyncio
async def test_file_containing_symbol_user_service(refl):
    _Req, _, _ = refl
    reg = _registry()
    (resp,) = await _ask(refl, reg, _Req(file_containing_symbol='bbtest.Greeter'))
    protos = [descriptor_pb2.FileDescriptorProto.FromString(b)
              for b in resp.file_descriptor_response.file_descriptor_proto]
    assert [p.name for p in protos] == ['bbtest.proto']
    assert 'Greeter' in [s.name for s in protos[0].service]


@pytest.mark.asyncio
async def test_file_containing_symbol_method_and_message(refl):
    _Req, _, _ = refl
    reg = _registry()
    for symbol in ('bbtest.Greeter.SayHello', 'bbtest.HelloRequest'):
        (resp,) = await _ask(refl, reg, _Req(file_containing_symbol=symbol))
        protos = resp.file_descriptor_response.file_descriptor_proto
        assert descriptor_pb2.FileDescriptorProto.FromString(
            protos[0]).name == 'bbtest.proto'


@pytest.mark.asyncio
async def test_nonexistent_method_symbol_is_not_found(refl):
    """The method-symbol fallback must not loosely match: an unknown method
    on a real service stays NOT_FOUND."""
    _Req, _, _ = refl
    reg = _registry()
    (resp,) = await _ask(refl, reg, _Req(file_containing_symbol='bbtest.Greeter.Bogus'))
    assert resp.error_response.error_code == int(GrpcStatus.NOT_FOUND)


@pytest.mark.asyncio
async def test_file_containing_symbol_private_pool_service(refl):
    """Our own vendored services resolve even though they live in the
    package's private pool, not the default one."""
    _Req, _, _ = refl
    reg = _registry()
    (resp,) = await _ask(refl, reg, _Req(file_containing_symbol='grpc.health.v1.Health'))
    protos = [descriptor_pb2.FileDescriptorProto.FromString(b)
              for b in resp.file_descriptor_response.file_descriptor_proto]
    assert [p.name for p in protos] == ['grpc/health/v1/health.proto']


@pytest.mark.asyncio
async def test_file_by_filename(refl):
    _Req, _, _ = refl
    reg = _registry()
    (resp,) = await _ask(refl, reg, _Req(file_by_filename='bbtest.proto'))
    assert descriptor_pb2.FileDescriptorProto.FromString(
        resp.file_descriptor_response.file_descriptor_proto[0]
    ).name == 'bbtest.proto'


@pytest.mark.asyncio
async def test_unknown_symbol_is_in_stream_error_not_call_failure(refl):
    _Req, _, _ = refl
    reg = _registry()
    (resp,) = await _ask(refl, reg, _Req(file_containing_symbol='no.such.Symbol'))
    assert resp.error_response.error_code == int(GrpcStatus.NOT_FOUND)
    # the response still echoes the request that failed
    assert resp.original_request.file_containing_symbol == 'no.such.Symbol'


@pytest.mark.asyncio
async def test_raw_bytes_service_listed_but_not_describable(refl):
    _Req, _, _ = refl
    reg = _registry()
    (resp,) = await _ask(refl, reg, _Req(file_containing_symbol='raw.Bytes'))
    assert resp.error_response.error_code == int(GrpcStatus.NOT_FOUND)


@pytest.mark.asyncio
async def test_empty_request_is_invalid_argument(refl):
    _Req, _, _ = refl
    reg = _registry()
    (resp,) = await _ask(refl, reg, _Req())
    assert resp.error_response.error_code == int(GrpcStatus.INVALID_ARGUMENT)


@pytest.mark.asyncio
async def test_multiple_requests_one_stream(refl):
    _Req, _, _ = refl
    reg = _registry()
    responses = await _ask(refl, reg,
                           _Req(list_services=''),
                           _Req(file_containing_symbol='bbtest.Greeter'),
                           _Req(file_containing_symbol='nope'))
    assert len(responses) == 3
    assert responses[0].WhichOneof('message_response') == 'list_services_response'
    assert responses[1].WhichOneof('message_response') == 'file_descriptor_response'
    assert responses[2].WhichOneof('message_response') == 'error_response'



def _host_health_gencode_with_list():
    """What a host app's grpcio-health-checking gencode registers in the
    default pool: grpc_health/v1/health.proto, whose Health also has List,
    and an app file importing it."""
    pool = descriptor_pool.Default()
    try:
        pool.FindFileByName('app/uses_health.proto')
        return
    except KeyError:
        pass
    health = descriptor_pb2.FileDescriptorProto()
    _descriptors.HEALTH_FILE.CopyToProto(health)
    health.name = 'grpc_health/v1/health.proto'
    health.message_type.add(name='HealthListResponse')
    health.service[0].method.add(
        name='List', input_type='.grpc.health.v1.HealthCheckRequest',
        output_type='.grpc.health.v1.HealthListResponse')
    pool.AddSerializedFile(health.SerializeToString())
    uses = descriptor_pb2.FileDescriptorProto(
        name='app/uses_health.proto', package='app', syntax='proto3',
        dependency=['grpc_health/v1/health.proto'])
    uses.message_type.add(name='Wrap').field.add(
        name='listed', number=1, label=1, type=11,
        type_name='.grpc.health.v1.HealthListResponse')
    pool.AddSerializedFile(uses.SerializeToString())


def _health_methods(resp) -> list[list[str]]:
    """The Health services' method names, after checking the closure builds."""
    protos = [descriptor_pb2.FileDescriptorProto.FromString(b)
              for b in resp.file_descriptor_response.file_descriptor_proto]
    fresh = descriptor_pool.DescriptorPool()
    for proto in protos:
        fresh.Add(proto)
    return [[m.name for m in service.method] for p in protos
            for service in p.service if service.name == 'Health']


@pytest.mark.asyncio
@pytest.mark.parametrize('request_field, value', [
    ('file_containing_symbol', 'grpc.health.v1.Health'),
    ('file_containing_symbol', 'grpc.health.v1.Health.Check'),
    ('file_containing_symbol', 'grpc.health.v1.HealthCheckRequest'),
    ('file_containing_symbol', 'app.Wrap'),
    ('file_by_filename', 'grpc_health/v1/health.proto'),
])
async def test_a_registered_service_is_described_as_implemented(refl, request_field, value):
    """BLA-573: enable_health implements Check and Watch, so List is not
    advertised even when the host's gencode defines it."""
    _host_health_gencode_with_list()
    _Req, _, _ = refl
    (resp,) = await _ask(refl, _registry(), _Req(**{request_field: value}))
    assert _health_methods(resp) == [['Check', 'Watch']]


@pytest.mark.asyncio
async def test_an_unimplemented_method_of_a_registered_service_is_not_found(refl):
    _host_health_gencode_with_list()
    _Req, _, _ = refl
    (resp,) = await _ask(refl, _registry(),
                         _Req(file_containing_symbol='grpc.health.v1.Health.List'))
    assert resp.error_response.error_code == int(GrpcStatus.NOT_FOUND)


@pytest.mark.asyncio
async def test_a_partial_servicer_advertises_only_what_it_implements(refl):
    """Greeter implements SayHello only; add_servicer skips the rest."""
    _Req, _, _ = refl
    reg = _registry()
    (resp,) = await _ask(refl, reg, _Req(file_containing_symbol='bbtest.Greeter'))
    protos = [descriptor_pb2.FileDescriptorProto.FromString(b)
              for b in resp.file_descriptor_response.file_descriptor_proto]
    [greeter] = [s for p in protos for s in p.service if s.name == 'Greeter']
    assert [m.name for m in greeter.method] == ['SayHello']
    (resp,) = await _ask(refl, reg, _Req(file_containing_symbol='bbtest.Greeter.BidiHello'))
    assert resp.error_response.error_code == int(GrpcStatus.NOT_FOUND)



def _syn_file(name: str, messages: list[str], methods: list[str]):
    proto = descriptor_pb2.FileDescriptorProto(name=name, package='syn', syntax='proto3')
    for message in messages:
        proto.message_type.add(name=message)
    service = proto.service.add(name='S')
    for method in methods:
        service.method.add(name=method, input_type='.syn.A', output_type='.syn.A')
    return proto


def _syn_default_pool():
    """In the default pool: syn/svc.proto (A, B; S.M) and syn/uses.proto,
    whose Uses holds a B."""
    pool = descriptor_pool.Default()
    try:
        pool.FindFileByName('syn/uses.proto')
        return
    except KeyError:
        pass
    pool.Add(_syn_file('syn/svc.proto', ['A', 'B'], ['M']))
    uses = descriptor_pb2.FileDescriptorProto(
        name='syn/uses.proto', package='syn', syntax='proto3',
        dependency=['syn/svc.proto'])
    uses.message_type.add(name='Uses').field.add(
        name='b', number=1, label=1, type=11, type_name='.syn.B')
    pool.Add(uses)


@pytest.mark.asyncio
@pytest.mark.parametrize('registered_name', ['syn/svc.proto', 'syn/svc_v2.proto'])
async def test_a_service_registered_from_another_copy(refl, registered_name):
    """S is registered from a copy that has only A and adds N.  Describing S
    advertises exactly M and N; every answer builds on its own."""
    _syn_default_pool()
    private = descriptor_pool.DescriptorPool()
    private.Add(_syn_file(registered_name, ['A'], ['M', 'N']))

    class Impl:
        async def M(self, request, context):
            return request

        async def N(self, request, context):
            return request

    reg = GrpcServiceRegistry()
    add_servicer(reg, Impl(), private.FindServiceByName('syn.S'))
    enable_reflection(reg)
    _Req, _, _ = refl

    def described(resp):
        protos = [descriptor_pb2.FileDescriptorProto.FromString(b)
                  for b in resp.file_descriptor_response.file_descriptor_proto]
        fresh = descriptor_pool.DescriptorPool()
        for proto in protos:
            fresh.Add(proto)
        return [[m.name for m in s.method] for p in protos for s in p.service]

    for symbol in ('syn.S', 'syn.S.N'):
        (resp,) = await _ask(refl, reg, _Req(file_containing_symbol=symbol))
        assert described(resp) == [['M', 'N']], symbol
    for symbol in ('syn.Uses', 'syn.B'):
        (resp,) = await _ask(refl, reg, _Req(file_containing_symbol=symbol))
        described(resp)


@pytest.mark.asyncio
async def test_a_service_serving_no_method_advertises_none(refl):
    class Nothing:
        pass

    reg = GrpcServiceRegistry()
    add_servicer(reg, Nothing(), bbtest_pb2.DESCRIPTOR.services_by_name['Greeter'])
    enable_reflection(reg)
    _Req, _, _ = refl
    (resp,) = await _ask(refl, reg, _Req(file_containing_symbol='bbtest.HelloRequest'))
    protos = [descriptor_pb2.FileDescriptorProto.FromString(b)
              for b in resp.file_descriptor_response.file_descriptor_proto]
    assert [[m.name for m in s.method] for p in protos for s in p.service] == [[]]
