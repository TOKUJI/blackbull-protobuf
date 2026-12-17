# Changelog

All notable changes to `blackbull-protobuf` are documented here.
Versioning is ZeroVer (0.MINOR.PATCH), independent of the BlackBull
framework's own version.

## [0.2.1] — 2026-12-17

### Fixed

- **Reflection advertises only the methods the registry serves (BLA-573).**
  A registered service, or one of its methods, is described from the file it
  was registered from, and every file reflection returns, imports included,
  lists a served service with only its served methods. A host's newer
  `grpc_health` gencode therefore no longer advertises `Health.List`, which
  `enable_health` does not implement, and a partial servicer no longer
  advertises the methods `add_servicer` skipped; such a method symbol answers
  NOT_FOUND.

## [0.2.0] — 2026-07-13

BlackBull Sprint 68 — reflection `v1` fast-follow.

### Added

- **`enable_reflection` now registers `grpc.reflection.v1` alongside
  `grpc.reflection.v1alpha`.** The two package versions are wire-identical
  apart from the descriptor's package name; newer gRPC clients (recent
  grpcurl, the Go and Java runtimes) probe `v1` first and fall back to
  `v1alpha`, so serving both means every client generation finds the
  endpoint it looks for on the first try. Both share one handler
  implementation; the `v1` descriptor is vendored into the same private
  pool (`protos/grpc/reflection/v1/reflection.proto`, embedded via
  `scripts/gen_descriptors.py`). `list_services` now reports both
  `ServerReflection` services.

## [0.1.0] — 2026-07-12

Initial release (BlackBull Sprint 66, Track B of the gRPC gap analysis).

### Added

- **`add_servicer`** — object-typed gRPC handlers from generated `*_pb2`
  modules: reflects over the `ServiceDescriptor`, registers every implemented
  method on a `GrpcServiceRegistry` with its streaming shape (all four RPC
  kinds), and (de)serializes at the boundary. Descriptor resolution accepts a
  `ServiceDescriptor`, a `FileDescriptor`, a `*_pb2`/`*_pb2_grpc` module, or
  (for generated-`Servicer` subclasses and name-matching classes) nothing.
- **`enable_health`** — `grpc.health.v1.Health` (`Check` + `Watch`) backed by
  a settable per-service status map (`HealthService.set`), with Watch streams
  notified on change and `SERVICE_UNKNOWN` semantics per the health protocol.
- **`enable_reflection`** — `grpc.reflection.v1alpha.ServerReflection`:
  `list_services` (including raw-bytes services), `file_by_filename`,
  `file_containing_symbol` (with method-symbol fallback),
  `file_containing_extension`, and `all_extension_numbers_of_type`, serving
  transitive dependency closures.
- **`abort_with_details` / `status_details_trailer`** — the rich error model:
  `google.rpc.Status` with packed detail messages in the
  `grpc-status-details-bin` trailer, composing with (not clobbering)
  handler-set trailing metadata.
- Vendored `grpc.health.v1` / `grpc.reflection.v1alpha` descriptors embedded
  as serialized descriptor sets in a private descriptor pool (no gencode, no
  default-pool collisions).

Requires `blackbull >= 0.51.0`, `protobuf >= 4.25`,
`googleapis-common-protos >= 1.60`.
