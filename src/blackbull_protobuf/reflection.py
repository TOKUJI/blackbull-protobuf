"""D2 — gRPC server reflection (``grpc.reflection.v1alpha`` **and**
``grpc.reflection.v1`` ``ServerReflection``).

Lets ``grpcurl`` / ``grpc_cli`` / Postman list and describe the server's
services and invoke methods without local ``.proto`` files.  The two
package versions are wire-identical apart from the name; newer clients
probe ``v1`` first and fall back to ``v1alpha``, so
:func:`enable_reflection` registers both.

Symbol and file lookups search the *default* descriptor pool (where the
application's generated ``*_pb2`` modules register) and then this package's
private pool (where the vendored health/reflection descriptors live), so
every service wired through :func:`~blackbull_protobuf.adapter.add_servicer`,
:func:`~blackbull_protobuf.health.enable_health`, or this module is
describable.  A registered service, or one of its methods, is answered from
the file it was registered from; every file answered describes a service the
registry serves with only the methods it serves.  Raw-bytes
services registered directly on the registry have no descriptors: they are
still *listed*, but describing them answers NOT_FOUND.

Per the reflection protocol, lookup failures are reported as an
``ErrorResponse`` *inside* the stream — the RPC itself stays OK.
"""
from __future__ import annotations

from google.protobuf import descriptor_pb2, descriptor_pool
from google.protobuf.descriptor import FileDescriptor

from blackbull.grpc import GrpcServiceRegistry, GrpcStatus

from . import _descriptors
from .adapter import _SERVICES, _from_bytes, _record_service

# (service descriptor, request class, response class) per package version,
# v1alpha first so registration order (and list_services order) is stable
# for pre-v1 registries.
_VERSIONS = tuple(
    (f.services_by_name['ServerReflection'],
     _descriptors.message_class(f'{f.package}.ServerReflectionRequest'),
     _descriptors.message_class(f'{f.package}.ServerReflectionResponse'))
    for f in (_descriptors.REFLECTION_FILE, _descriptors.REFLECTION_V1_FILE))


def _pools() -> list:
    # Default pool first: application gencode wins over our vendored copies
    # when both know a file.  Untyped list: under the C++/upb implementation
    # the pools are google._upb._message.DescriptorPool, which is not an
    # instance of the pure-Python descriptor_pool.DescriptorPool class.
    return [descriptor_pool.Default(), _descriptors.POOL]


def _find(finder_name: str, *args):
    """Run a DescriptorPool lookup across the pools; raises KeyError when no
    pool knows the name (each pool's miss is itself a KeyError)."""
    for pool in _pools():
        try:
            return getattr(pool, finder_name)(*args)
        except KeyError:
            continue
    raise KeyError(args)


class _Served:
    """What one registry serves: method names per service, and the
    descriptors its services were registered from."""

    __slots__ = ('methods', 'services')

    def __init__(self, registry: GrpcServiceRegistry) -> None:
        self.methods: dict[str, set[str]] = {}
        for path in registry.methods():
            service, _, method = path.lstrip('/').rpartition('/')
            if service:
                self.methods.setdefault(service, set()).add(method)
        self.services = _SERVICES.get(registry, {})


def _find_file_containing_symbol(served: _Served,
                                 symbol: str) -> FileDescriptor:
    """``FindFileContainingSymbol`` across the pools, with a parent-scope
    fallback for *method* symbols (``pkg.Service.Method``): the Python pools
    index files, messages, enums, and services but not individual methods,
    while gRPC's C++ reflection answers them — and ``grpcurl describe`` on a
    method depends on that."""
    service = served.services.get(symbol)
    if service is not None:
        return service.file
    parent, _, child = symbol.rpartition('.')
    service = served.services.get(parent)
    if service is not None:
        if child not in served.methods.get(parent, ()):
            raise KeyError(symbol)
        return service.file
    try:
        return _find('FindFileContainingSymbol', symbol)
    except KeyError:
        if not parent:
            raise
        fd = _find('FindFileContainingSymbol', parent)
        try:
            service = _find('FindServiceByName', parent)
        except KeyError:
            return fd       # parent is a message/enum — fields resolve to it
        if child not in served.methods.get(parent, service.methods_by_name):
            raise KeyError(symbol)
        return fd


def _file_closure(served: _Served, fd: FileDescriptor) -> list[bytes]:
    """Serialized FileDescriptorProtos of *fd* and its transitive imports,
    dependencies first — clients (grpcurl) need the imports to build the
    file, and sending the closure saves them a request round-trip per dep."""
    out: list[bytes] = []
    seen: set[str] = set()

    def visit(f: FileDescriptor) -> None:
        if f.name in seen:
            return
        seen.add(f.name)
        for dep in f.dependencies:
            visit(dep)
        proto = descriptor_pb2.FileDescriptorProto()
        f.CopyToProto(proto)
        prefix = f'{proto.package}.' if proto.package else ''
        for service in proto.service:
            full_name = prefix + service.name
            names = served.methods.get(
                full_name, set() if full_name in served.services else None)
            if names is not None:
                methods = [m for m in service.method if m.name in names]
                del service.method[:]
                service.method.extend(methods)
        out.append(proto.SerializeToString())

    visit(fd)
    return out


def enable_reflection(registry: GrpcServiceRegistry) -> None:
    """Register ``ServerReflection`` on *registry* — both the ``v1alpha``
    and ``v1`` package versions, so every client generation finds the one
    it probes."""
    for service, request_cls, response_cls in _VERSIONS:
        _register_version(registry, service, request_cls, response_cls)


def _register_version(registry: GrpcServiceRegistry, service,
                      request_cls, response_cls) -> None:

    async def server_reflection_info(request_iter, context):
        async for raw in request_iter:
            req = _from_bytes(request_cls, raw)
            resp = response_cls(valid_host=req.host)
            resp.original_request.CopyFrom(req)
            kind = req.WhichOneof('message_request')
            served = _Served(registry)
            try:
                if kind == 'list_services':
                    for name in served.methods:
                        resp.list_services_response.service.add(name=name)
                elif kind == 'file_by_filename':
                    fd = _find('FindFileByName', req.file_by_filename)
                    resp.file_descriptor_response.file_descriptor_proto.extend(
                        _file_closure(served, fd))
                elif kind == 'file_containing_symbol':
                    fd = _find_file_containing_symbol(
                        served, req.file_containing_symbol)
                    resp.file_descriptor_response.file_descriptor_proto.extend(
                        _file_closure(served, fd))
                elif kind == 'file_containing_extension':
                    ext_req = req.file_containing_extension
                    message = _find('FindMessageTypeByName',
                                    ext_req.containing_type)
                    ext = message.file.pool.FindExtensionByNumber(
                        message, ext_req.extension_number)
                    resp.file_descriptor_response.file_descriptor_proto.extend(
                        _file_closure(served, ext.file))
                elif kind == 'all_extension_numbers_of_type':
                    name = req.all_extension_numbers_of_type
                    message = _find('FindMessageTypeByName', name)
                    numbers = [ext.number for ext
                               in message.file.pool.FindAllExtensions(message)]
                    resp.all_extension_numbers_response.base_type_name = name
                    resp.all_extension_numbers_response.extension_number.extend(
                        numbers)
                else:
                    resp.error_response.error_code = int(
                        GrpcStatus.INVALID_ARGUMENT)
                    resp.error_response.error_message = \
                        'no message_request set'
            except KeyError:
                resp.error_response.error_code = int(GrpcStatus.NOT_FOUND)
                resp.error_response.error_message = (
                    'File not found.' if kind == 'file_by_filename'
                    else 'Symbol not found.' if kind == 'file_containing_symbol'
                    else 'Extension not found.'
                    if kind == 'file_containing_extension'
                    else 'Type not found.')
            yield resp.SerializeToString()

    registry.add_method(
        f'/{service.full_name}/ServerReflectionInfo', server_reflection_info,
        streaming=True, client_streaming=True)
    _record_service(registry, service)
