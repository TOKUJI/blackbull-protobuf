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
describable.  A file that holds a registered service is answered with the copy
that service was registered from, so a newer copy of the same file cannot
advertise methods the server does not implement.  Raw-bytes services registered directly on the registry have no
descriptors: they are still *listed*, but describing them answers NOT_FOUND.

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


def _as_registered(registry: GrpcServiceRegistry,
                   fd: FileDescriptor) -> FileDescriptor:
    """*fd*, or the same-named file a service on *registry* was registered from."""
    for service in _SERVICES.get(registry, {}).values():
        if service.file.name == fd.name:
            return service.file
    return fd


def _find_file_containing_symbol(registry: GrpcServiceRegistry,
                                 symbol: str) -> FileDescriptor:
    """``FindFileContainingSymbol`` across the pools, with a parent-scope
    fallback for *method* symbols (``pkg.Service.Method``): the Python pools
    index files, messages, enums, and services but not individual methods,
    while gRPC's C++ reflection answers them — and ``grpcurl describe`` on a
    method depends on that."""
    try:
        return _as_registered(registry, _find('FindFileContainingSymbol', symbol))
    except KeyError:
        parent, _, child = symbol.rpartition('.')
        if not parent:
            raise
        fd = _as_registered(registry, _find('FindFileContainingSymbol', parent))
        for service in fd.services_by_name.values():
            if service.full_name == parent:
                if child not in service.methods_by_name:
                    raise KeyError(symbol) from None
                return fd
        return fd       # parent is a message/enum — fields resolve to it


def _file_closure(fd: FileDescriptor) -> list[bytes]:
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
        out.append(proto.SerializeToString())

    visit(fd)
    return out


def _service_names(registry: GrpcServiceRegistry) -> list[str]:
    """Unique fully-qualified service names from the registry's method paths
    (``/pkg.Service/Method``), in registration order — covers raw-bytes
    services with no descriptors too."""
    names: dict[str, None] = {}
    for path in registry.methods():
        service, _, method = path.lstrip('/').rpartition('/')
        if service:
            names.setdefault(service)
    return list(names)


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
            try:
                if kind == 'list_services':
                    for name in _service_names(registry):
                        resp.list_services_response.service.add(name=name)
                elif kind == 'file_by_filename':
                    fd = _as_registered(
                        registry, _find('FindFileByName', req.file_by_filename))
                    resp.file_descriptor_response.file_descriptor_proto.extend(
                        _file_closure(fd))
                elif kind == 'file_containing_symbol':
                    fd = _find_file_containing_symbol(
                        registry, req.file_containing_symbol)
                    resp.file_descriptor_response.file_descriptor_proto.extend(
                        _file_closure(fd))
                elif kind == 'file_containing_extension':
                    ext_req = req.file_containing_extension
                    message = _find('FindMessageTypeByName',
                                    ext_req.containing_type)
                    ext = message.file.pool.FindExtensionByNumber(
                        message, ext_req.extension_number)
                    resp.file_descriptor_response.file_descriptor_proto.extend(
                        _file_closure(ext.file))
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
