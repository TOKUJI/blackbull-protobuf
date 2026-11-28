"""D3 — grpc.health.v1.Health: Check + Watch over a settable status map."""
import asyncio

import pytest

from blackbull.grpc import GrpcServiceRegistry, GrpcStatus, encode_message
from blackbull.grpc.asgi import serve_grpc, GrpcContext

from blackbull_protobuf import enable_health, HealthService
from blackbull_protobuf._descriptors import message_class

from helpers import (
    grpc_connection, receive_with, collector, response_messages, grpc_status,
)

_Req = message_class('grpc.health.v1.HealthCheckRequest')
_Resp = message_class('grpc.health.v1.HealthCheckResponse')


def _check_body(service=''):
    return encode_message(_Req(service=service).SerializeToString())


async def _check(reg, service=''):
    events, send = collector()
    await serve_grpc(reg, grpc_connection('/grpc.health.v1.Health/Check'),
                     receive_with(_check_body(service)), send)
    return events


@pytest.mark.asyncio
async def test_check_overall_server_serving_by_default():
    reg = GrpcServiceRegistry()
    enable_health(reg)
    events = await _check(reg)
    assert grpc_status(events) == 0
    (raw,) = response_messages(events)
    assert _Resp.FromString(raw).status == HealthService.SERVING


@pytest.mark.asyncio
async def test_check_unknown_service_not_found():
    reg = GrpcServiceRegistry()
    enable_health(reg)
    events = await _check(reg, 'nope.Svc')
    assert grpc_status(events) == int(GrpcStatus.NOT_FOUND)


@pytest.mark.asyncio
async def test_set_status_reflected_by_check():
    reg = GrpcServiceRegistry()
    health = enable_health(reg)
    health.set('bbtest.Greeter', HealthService.SERVING)
    events = await _check(reg, 'bbtest.Greeter')
    (raw,) = response_messages(events)
    assert _Resp.FromString(raw).status == HealthService.SERVING

    health.set('bbtest.Greeter', HealthService.NOT_SERVING)
    events = await _check(reg, 'bbtest.Greeter')
    (raw,) = response_messages(events)
    assert _Resp.FromString(raw).status == HealthService.NOT_SERVING


@pytest.mark.asyncio
async def test_set_invalid_status_raises():
    reg = GrpcServiceRegistry()
    health = enable_health(reg)
    with pytest.raises(KeyError):
        health.set('x', 99)


# ---------------------------------------------------------------------------
# Watch — driven at the handler level (an endless server stream)
# ---------------------------------------------------------------------------

def _watch_gen(reg, health, service):
    handler = reg.lookup('/grpc.health.v1.Health/Watch')
    ctx = GrpcContext(grpc_connection('/grpc.health.v1.Health/Watch'))
    return handler(_Req(service=service).SerializeToString(), ctx)


async def _next_status(gen, timeout=2.0):
    raw = await asyncio.wait_for(gen.__anext__(), timeout)
    return _Resp.FromString(raw).status


@pytest.mark.asyncio
async def test_watch_sends_current_status_immediately():
    reg = GrpcServiceRegistry()
    health = enable_health(reg)
    gen = _watch_gen(reg, health, '')
    try:
        assert await _next_status(gen) == HealthService.SERVING
    finally:
        await gen.aclose()


@pytest.mark.asyncio
async def test_watch_unknown_service_reports_service_unknown_then_updates():
    reg = GrpcServiceRegistry()
    health = enable_health(reg)
    gen = _watch_gen(reg, health, 'later.Svc')
    try:
        assert await _next_status(gen) == HealthService.SERVICE_UNKNOWN
        health.set('later.Svc', HealthService.SERVING)
        assert await _next_status(gen) == HealthService.SERVING
    finally:
        await gen.aclose()


@pytest.mark.asyncio
async def test_watch_reports_changes_and_skips_duplicates():
    reg = GrpcServiceRegistry()
    health = enable_health(reg)
    health.set('svc', HealthService.SERVING)
    gen = _watch_gen(reg, health, 'svc')
    try:
        assert await _next_status(gen) == HealthService.SERVING
        health.set('svc', HealthService.SERVING)       # duplicate — no event
        health.set('svc', HealthService.NOT_SERVING)   # change — event
        assert await _next_status(gen) == HealthService.NOT_SERVING
    finally:
        await gen.aclose()


@pytest.mark.asyncio
async def test_watch_unsubscribes_on_close():
    reg = GrpcServiceRegistry()
    health = enable_health(reg)
    gen = _watch_gen(reg, health, 'svc')
    await _next_status(gen)
    assert health._watchers['svc']
    await gen.aclose()
    assert not health._watchers['svc']


def test_enable_health_records_descriptor():
    from blackbull_protobuf import registered_service_descriptors
    reg = GrpcServiceRegistry()
    enable_health(reg)
    assert 'grpc.health.v1.Health' in registered_service_descriptors(reg)
