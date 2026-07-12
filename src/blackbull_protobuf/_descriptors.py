"""Private descriptor pool for the vendored gRPC service protos.

The health (``grpc.health.v1``) and reflection (``grpc.reflection.v1alpha``
and ``grpc.reflection.v1``) message types are built at import from embedded serialized
``FileDescriptorSet`` bytes (``_descriptor_data.py``) via the public
descriptor-pool / message-factory APIs — no generated protobuf code, so no
protoc↔runtime version-lock.

The pool is deliberately **private** (not the default pool): a host
application may have ``grpcio-health-checking`` / ``grpcio-reflection``
gencode registering the same ``.proto`` file names in the default pool, and
re-adding a file there raises.  Everything in this package resolves its own
service types against this pool; user message types stay in whatever pool
their gencode registered (normally the default one).
"""
from __future__ import annotations

from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
from google.protobuf.descriptor import FileDescriptor

from . import _descriptor_data

POOL = descriptor_pool.DescriptorPool()


def _load(blob: bytes) -> None:
    fd_set = descriptor_pb2.FileDescriptorSet.FromString(blob)
    for fd_proto in fd_set.file:
        POOL.Add(fd_proto)


_load(_descriptor_data.HEALTH_DESCRIPTOR_SET)
_load(_descriptor_data.REFLECTION_DESCRIPTOR_SET)
_load(_descriptor_data.REFLECTION_V1_DESCRIPTOR_SET)

HEALTH_FILE: FileDescriptor = POOL.FindFileByName('grpc/health/v1/health.proto')
REFLECTION_FILE: FileDescriptor = POOL.FindFileByName(
    'grpc/reflection/v1alpha/reflection.proto')
REFLECTION_V1_FILE: FileDescriptor = POOL.FindFileByName(
    'grpc/reflection/v1/reflection.proto')


def message_class(full_name: str):
    """Return the message class for *full_name* from the private pool."""
    return message_factory.GetMessageClass(POOL.FindMessageTypeByName(full_name))
