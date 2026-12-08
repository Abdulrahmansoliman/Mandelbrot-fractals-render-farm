from contextvars import ContextVar
from uuid import uuid4


current_trace = ContextVar("event_trace", default={})


def new_message_headers(operation_id=None):
    trace = current_trace.get()
    headers = {"X-Message-ID": uuid4().hex}
    if trace.get("message_id"):
        headers["X-Reply-To"] = trace["message_id"]
    operation_id = operation_id or trace.get("operation_id")
    if operation_id:
        headers["X-Operation-ID"] = operation_id
    return headers


def trace_from_headers(headers):
    trace = {}
    for header, field in (("X-Message-ID", "message_id"), ("X-Reply-To", "reply_to"),
                          ("X-Operation-ID", "operation_id")):
        value = headers.get(header)
        if value and len(value) <= 128:
            trace[field] = value
    return trace


def add_request_tracing(app):
    @app.middleware("http")
    async def trace_request(request, call_next):
        trace = trace_from_headers(request.headers)
        trace.setdefault("message_id", uuid4().hex)
        token = current_trace.set(trace)
        try:
            return await call_next(request)
        finally:
            current_trace.reset(token)


def message_fields(message):
    fields = {"message_type": message.message_type.value, "term": message.current_term}
    for name in ("log_length", "last_term", "prefix_length", "prefix_term", "leader_commit",
                 "ack", "success", "conflict_term", "conflict_index", "vote_granted"):
        if hasattr(message, name):
            fields[name] = getattr(message, name)
    if hasattr(message, "suffix"):
        fields["entry_count"] = len(message.suffix)
        fields["heartbeat"] = not message.suffix
    return fields
