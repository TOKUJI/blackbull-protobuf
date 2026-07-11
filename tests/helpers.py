"""Shared fake-ASGI harness for driving ``serve_grpc`` without a socket.

Mirrors the harness in BlackBull's ``tests/unit/test_grpc.py``: a scope dict,
a canned ``receive`` (whole body in one event, or one event per message for
streaming requests), and a ``send`` collector.
"""
from blackbull.grpc import encode_message, decode_messages


def grpc_scope(path, headers=None):
    base = [(b'content-type', b'application/grpc'), (b':method', b'POST')]
    if headers:
        base += headers
    return {'type': 'http', 'path': path, 'headers': base}


def receive_with(body: bytes):
    """Unary request body delivered in a single http.request event."""
    sent = False

    async def receive():
        nonlocal sent
        if not sent:
            sent = True
            return {'type': 'http.request', 'body': body, 'more_body': False}
        return {'type': 'http.request', 'body': b'', 'more_body': False}
    return receive


def receive_stream(*messages: bytes):
    """Client-streaming request: one http.request event per framed message."""
    framed = [encode_message(m) for m in messages]

    async def receive():
        if framed:
            chunk = framed.pop(0)
            return {'type': 'http.request', 'body': chunk,
                    'more_body': bool(framed)}
        return {'type': 'http.request', 'body': b'', 'more_body': False}
    return receive


def collector():
    events = []

    async def send(event):
        events.append(event)
    return events, send


def response_messages(events):
    """De-framed response message bytes across all body events."""
    body = b''.join(e['body'] for e in events
                    if e['type'] == 'http.response.body')
    return [m for _, m in decode_messages(body)]


def trailers_of(events):
    """grpc trailers as a dict from the terminal trailers event."""
    for e in events:
        if e['type'] == 'http.response.trailers':
            return dict(e['headers'])
    raise AssertionError('no http.response.trailers event emitted')


def grpc_status(events) -> int:
    return int(trailers_of(events)[b'grpc-status'])
