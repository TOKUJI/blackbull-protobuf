"""Drive the native gRPC handler directly with framed requests."""

from blackbull.grpc import encode_message, decode_messages
from blackbull.testing.native import build_connection


def grpc_connection(path):
    return build_connection('POST', path, http_version='2',
                            headers=[(b'content-type', b'application/grpc')])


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
    body = b''.join(event.body for event in events if event.body is not None)
    return [m for _, m in decode_messages(body)]


def trailers_of(events):
    """grpc trailers as a dict from the terminal trailers event."""
    for event in events:
        if event.trailers is not None:
            return dict(event.trailers)
    raise AssertionError('no gRPC response trailers emitted')


def grpc_status(events) -> int:
    return int(trailers_of(events)[b'grpc-status'])
