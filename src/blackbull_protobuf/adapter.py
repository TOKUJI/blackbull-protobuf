"""D1 — servicer adapter: object-typed gRPC handlers on GrpcServiceRegistry.

``add_servicer`` reflects over a service's protobuf :class:`ServiceDescriptor`
(taken from stock ``protoc``-generated ``*_pb2`` modules — never from
``*_pb2_grpc`` internals) and registers one wrapper per implemented method on
a :class:`blackbull.grpc.GrpcServiceRegistry`.  The wrappers do
``FromString`` / ``SerializeToString`` at the boundary, so handlers take and
return message objects while the core registry keeps seeing raw ``bytes`` —
strictly additive over the dependency-free transport.

Handler shapes mirror the registry's four kinds, with messages in place of
bytes::

    class Greeter:                                       # duck-typed, or
        async def SayHello(self, request, context):      # subclass the
            return pb2.HelloReply(...)                   # generated Servicer

        async def LotsOfReplies(self, request, context):
            yield pb2.HelloReply(...)

        async def LotsOfGreetings(self, request_iter, context):
            async for request in request_iter: ...
            return pb2.HelloReply(...)

        async def BidiHello(self, request_iter, context):
            async for request in request_iter:
                yield pb2.HelloReply(...)

    add_servicer(registry, Greeter(), helloworld_pb2)
"""
from __future__ import annotations

import inspect
import sys
import weakref
from types import ModuleType

from google.protobuf import message_factory
from google.protobuf.descriptor import FileDescriptor, ServiceDescriptor
from google.protobuf.message import DecodeError, Message

from blackbull.grpc import GrpcServiceRegistry, GrpcStatus, GrpcError

# registry -> {service full_name -> ServiceDescriptor}.  Reflection (D2) reads
# this to know which descriptors the registry serves; weak keys so an adapter
# never outlives the registry it annotated.
_SERVICES: weakref.WeakKeyDictionary[
    GrpcServiceRegistry, dict[str, ServiceDescriptor]] = weakref.WeakKeyDictionary()


def registered_service_descriptors(
        registry: GrpcServiceRegistry) -> dict[str, ServiceDescriptor]:
    """Return ``{service full_name: ServiceDescriptor}`` for every service
    wired onto *registry* through this package (``add_servicer``,
    ``enable_health``, ``enable_reflection``)."""
    return dict(_SERVICES.get(registry, {}))


def _record_service(registry: GrpcServiceRegistry,
                    descriptor: ServiceDescriptor) -> None:
    _SERVICES.setdefault(registry, {})[descriptor.full_name] = descriptor


def _file_descriptor_of(module: ModuleType) -> FileDescriptor | None:
    """The module's FileDescriptor: a ``*_pb2`` module carries it directly;
    for a ``*_pb2_grpc`` module, find the ``*_pb2`` module it imports."""
    fd = getattr(module, 'DESCRIPTOR', None)
    if isinstance(fd, FileDescriptor):
        return fd
    for value in vars(module).values():
        if isinstance(value, ModuleType):
            fd = getattr(value, 'DESCRIPTOR', None)
            if isinstance(fd, FileDescriptor):
                return fd
    return None


def _service_names(servicer: object) -> list[str]:
    """Candidate service names from the servicer's class hierarchy — the
    class names themselves plus any with a ``Servicer`` suffix stripped
    (matching the generated ``<Service>Servicer`` convention)."""
    names = []
    for klass in type(servicer).__mro__[:-1]:          # skip object
        names.append(klass.__name__)
        if klass.__name__.endswith('Servicer'):
            names.append(klass.__name__[:-len('Servicer')])
    return names


def _match_service(file: FileDescriptor, servicer: object, *,
                   fallback_to_only: bool = True) -> ServiceDescriptor | None:
    """Match *servicer* to a service in *file* by class name (``Greeter`` /
    ``GreeterServicer``).  With *fallback_to_only*, an explicitly passed file
    with a single service matches regardless of names; implicit resolution
    (walking the servicer's modules) must not use that fallback — a module
    importing some unrelated single-service pb2 would silently match."""
    services = file.services_by_name
    for name in _service_names(servicer):
        if name in services:
            return services[name]
    if fallback_to_only and len(services) == 1:
        return next(iter(services.values()))
    return None


def _require_match(file: FileDescriptor, servicer: object) -> ServiceDescriptor:
    service = _match_service(file, servicer)
    if service is None:
        raise TypeError(
            f'cannot match servicer {type(servicer).__name__!r} to a service '
            f'in {file.name!r} (it defines {sorted(file.services_by_name)}); '
            f'pass the ServiceDescriptor explicitly')
    return service


def _resolve_service(servicer: object, source: object) -> ServiceDescriptor:
    if isinstance(source, ServiceDescriptor):
        return source
    if isinstance(source, FileDescriptor):
        return _require_match(source, servicer)
    if isinstance(source, ModuleType):
        fd = _file_descriptor_of(source)
        if fd is None:
            raise TypeError(
                f'module {source.__name__!r} carries no protobuf '
                f'FileDescriptor (pass the *_pb2 module or a ServiceDescriptor)')
        return _require_match(fd, servicer)
    if source is None:
        # Generated `<Service>Servicer` base classes live in the *_pb2_grpc
        # module, which imports the paired *_pb2 — walk the MRO's modules.
        # Name match only: these files were not named by the caller.
        for klass in type(servicer).__mro__[:-1]:
            module = sys.modules.get(klass.__module__)
            if module is not None:
                fd = _file_descriptor_of(module)
                if fd is not None:
                    service = _match_service(fd, servicer,
                                             fallback_to_only=False)
                    if service is not None:
                        return service
        raise TypeError(
            f'cannot locate a protobuf descriptor for '
            f'{type(servicer).__name__!r}; pass the *_pb2 module or a '
            f'ServiceDescriptor as the source argument')
    raise TypeError(f'source must be a ServiceDescriptor, FileDescriptor, or '
                    f'module, not {type(source).__name__}')


def _from_bytes(message_class, raw: bytes) -> Message:
    try:
        return message_class.FromString(raw)
    except DecodeError as exc:
        # grpcio reports a request that fails deserialization as INTERNAL.
        raise GrpcError(
            GrpcStatus.INTERNAL,
            f'error deserializing {message_class.DESCRIPTOR.full_name}: {exc}')


def _to_bytes(response: object, message_class) -> bytes:
    if not isinstance(response, Message) or \
            response.DESCRIPTOR.full_name != message_class.DESCRIPTOR.full_name:
        raise GrpcError(
            GrpcStatus.INTERNAL,
            f'handler returned {type(response).__name__}, expected '
            f'{message_class.DESCRIPTOR.full_name}')
    return response.SerializeToString()


async def _decode_iter(message_class, byte_iter):
    async for raw in byte_iter:
        yield _from_bytes(message_class, raw)


def _wrap_unary_response(fn, request_class, response_class, decode_request):
    async def handler(request, context):
        response = await fn(decode_request(request), context)
        return _to_bytes(response, response_class)
    return handler


def _wrap_stream_response(fn, request_class, response_class, decode_request):
    async def handler(request, context):
        async for response in fn(decode_request(request), context):
            yield _to_bytes(response, response_class)
    return handler


def add_servicer(registry: GrpcServiceRegistry, servicer: object,
                 source: object = None) -> ServiceDescriptor:
    """Register every implemented method of *servicer* on *registry*, with
    protobuf (de)serialization at the boundary.

    *source* locates the service's :class:`ServiceDescriptor`: pass the
    generated ``*_pb2`` module (or the paired ``*_pb2_grpc`` module), a
    :class:`FileDescriptor`, or the :class:`ServiceDescriptor` itself.  When
    omitted, the descriptor is looked up via the modules of the servicer's
    base classes — which finds it automatically for servicers subclassing a
    generated ``<Service>Servicer``.  The service is matched by class name
    (``Greeter`` / ``GreeterServicer``), falling back to the file's only
    service.

    Method kinds (unary/streaming on each axis) come from the descriptor, and
    each implementation must match: a coroutine function for a unary response,
    an async-generator function for a streaming response — anything else
    raises :class:`TypeError` at registration.  Methods the servicer does not
    implement (e.g. inherited generated stubs, which are plain ``def``) are
    simply not registered, so calls to them fail UNIMPLEMENTED like any
    unregistered path.

    Returns the resolved :class:`ServiceDescriptor` and records it for
    server reflection (see ``registered_service_descriptors``).
    """
    service = _resolve_service(servicer, source)
    for method in service.methods:
        fn = getattr(servicer, method.name, None)
        if fn is None:
            continue
        is_asyncgen = inspect.isasyncgenfunction(fn)
        is_coro = inspect.iscoroutinefunction(fn)
        if not (is_asyncgen or is_coro):
            if method.name in type(servicer).__dict__:
                raise TypeError(
                    f'{type(servicer).__name__}.{method.name} must be an '
                    f'async function (a coroutine or async generator), not a '
                    f'plain def')
            continue        # inherited generated stub — unimplemented
        if method.server_streaming != is_asyncgen:
            expected = ('an async generator (server-streaming response)'
                        if method.server_streaming else
                        'a coroutine function (unary response)')
            raise TypeError(
                f'{type(servicer).__name__}.{method.name}: '
                f'{service.full_name}.{method.name} requires {expected}')

        request_class = message_factory.GetMessageClass(method.input_type)
        response_class = message_factory.GetMessageClass(method.output_type)
        if method.client_streaming:
            def decode_request(request, _cls=request_class):
                return _decode_iter(_cls, request)
        else:
            def decode_request(request, _cls=request_class):
                return _from_bytes(_cls, request)
        wrap = (_wrap_stream_response if method.server_streaming
                else _wrap_unary_response)
        handler = wrap(fn, request_class, response_class, decode_request)
        registry.add_method(
            f'/{service.full_name}/{method.name}', handler,
            streaming=method.server_streaming,
            client_streaming=method.client_streaming)

    _record_service(registry, service)
    return service
