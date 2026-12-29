"""Listener base — the request-flow template shared by every transport.

serve() runs one fixed sequence for all transports:

    record arrival → snapshot scenario → resolve the effective mode (transports
    filter + fail_first_n window, consumed once) → (provider-wide down? emit
    before parsing) → parse request (parse error?) → merge per-method overrides
    → body override OR fault ladder OR success content → finalize the log entry.

The fault ladder (via ``fault_policy``) and the success dispatch (via the
provider's chain) live here, once. Transports differ only in parsing the raw
request and shaping the wire output — the ``parse_request`` / ``build_fault`` /
``build_success`` hooks (plus optional ``build_parse_error`` / ``success_label``
overrides for transports with a malformed-wire path or a non-standard history
label like REST's 404 → ``not_found``).

``down`` is evaluated and emitted BEFORE the body is parsed (the provider does
not read the request), so a down call's history carries method ``"*"`` and
``request_id`` None on every interface — matching the long-standing contract
other code relies on. The provider does not wait for the latency, so the row
records ``latency_ms`` 0. A ``hang`` row records 0 for the same reason.
The exception is a per-method ``responses`` override with ``mode="down"``: the
method had to be parsed to find the override, so that entry carries the real
method, request id, and the configured latency. The HTTP adapter and the gRPC
adapter wait for that latency. The WebSocket adapter closes the connection
with no wait.

Per-method ``responses`` overrides can shadow the fault keys (mode, latency_ms,
error probability/code/message, http_status, drop_at, redirect) for one method
— the merged config inherits every provider-wide key the override doesn't set.
A ``redirect`` answers before the fault ladder with the reply of
``build_redirect`` (REST only; the default returns None and serves the request
as usual), until the request has made its ``hops``: ``redirect_hop`` reads
which hop a request is, and a hop past the last one is served normally. The
latency, the corruption and the pause of the scenario apply to the redirect as
to any reply (``_set_delivery``). The
override key is the transport's ``method_key`` (JSON-RPC, Tendermint RPC and
gRPC: the method name; REST: the (verb, template) route pair). The transports
filter scopes per-method overrides the same way it scopes everything else in
the block.

Three more hooks have a default. Two defaults are right for the HTTP
interfaces, and gRPC overrides each one: ``build_down`` (the reply of a down
provider) and ``corrupt`` (how the interface corrupts a reply, and the label of
its row). The third hook is ``build_content``: it gives the success content of
a request, and its default asks the chain of the provider. The WebSocket
listener overrides it for a subscribe frame and an unsubscribe frame.

serve() returns a ServeResult describing WHAT to put on the wire — including the
latency to wait first, any corruption to apply when serializing a ``respond``
body (success OR a rate_limit / error fault, matching the flat handlers), and the
chosen ``reply_headers`` and ``reply_trailers`` of the scenario on each reply of a
targeted endpoint. The
socket adapter that performs the write (and the corruption, via
``listeners.wire.serialize``) lives in server.py. Returning a plan keeps the
whole flow unit-testable without a socket.

An adapter that reads a request body off a socket calls ``arrive()`` before
that read. So a client that cancels during the read still leaves an in_flight
history row. The adapter gives the row to ``serve(request, entry=...)``. With
no row, serve() calls ``arrive()`` itself.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field, replace

from provider_simulator import fault_policy
from provider_simulator.domain.endpoint import Endpoint
from provider_simulator.domain.provider import Provider
from provider_simulator.domain.router_headers import headers_by_family

# Verdict kind -> the status label recorded in call history.
_STATUS_LABEL = {
    "down": "down",
    "hang": "hang",
    "drop": "drop_connection",
    "rate_limit": "rate_limit",
    "error": "error",
}

# The fault-decision keys a per-method override may shadow. Kept narrow on
# purpose: silently mirroring every scenario field would let unrelated config
# (blocks_behind, transports, …) leak into the per-method path.
_METHOD_OVERRIDE_KEYS = (
    "mode",
    "latency_ms",
    "error_probability",
    "error_code",
    "error_message",
    "http_status",
    "drop_at",
    "redirect",
)


def _content_scenario(scenario: dict, targeted: bool) -> dict:
    """The scenario that the reply content of one endpoint reads.

    ``frozen_head`` obeys the ``transports`` and ``ports`` filters, so it reaches
    only a targeted endpoint: a test freezes one address of a provider, and the
    other address keeps answering the moving head. ``blocks_behind`` and the other
    content fields reach every endpoint of the provider, filter or not.
    """
    if targeted or scenario.get("frozen_head") is None:
        return scenario
    return {**scenario, "frozen_head": None}


class ParseError(Exception):
    """Raised by ``parse_request`` when the wire is malformed (Tendermint uses
    this to surface a JSON-RPC -32700). Transports that tolerate junk input
    (JSON-RPC, REST) return an empty dict instead of raising."""


class DirectResponse(Exception):
    """Raised by ``parse_request`` when the request must be answered without any
    fault/chain dispatch — e.g. the JSON-RPC batch rejection. Carries the wire
    response plus the history labels to finalize the entry with."""

    def __init__(
        self,
        result: "ServeResult",
        method: str,
        status_label: str,
        request_id: "int | str | None" = None,
    ) -> None:
        super().__init__(method)
        self.result = result
        self.method = method
        self.status_label = status_label
        self.request_id = request_id


@dataclass
class RawRequest:
    """The transport-agnostic request the socket adapter hands to serve().

    JSON-RPC reads ``body``; REST and Tendermint's GET form read ``verb`` /
    ``path`` / ``query``; gRPC reads ``path``, which holds the method name, and
    ``message``. Every field defaults empty, so a POST-body transport can pass
    just ``body`` (and ``headers``).
    """

    body: bytes = b""
    headers: dict = field(default_factory=dict)
    verb: str = ""
    path: str = ""
    query: dict = field(default_factory=dict)
    # gRPC only: the request message of the call, as the gRPC library parsed it.
    message: object = None
    # WebSocket only: the WsConnection of the connection that the frame arrived
    # on. Each other adapter leaves it empty.
    connection: object = None


@dataclass
class ServeResult:
    """What the transport should put on the wire.

    ``latency_ms`` is the delay the adapter waits before emitting (0 = none).
    ``corruption_mode`` / ``missing_field`` tell the adapter how to break the
    serialized body on a ``respond`` response (None = clean).

    ``pause_at`` / ``pause_ms`` hold a ``respond`` body part way through and
    then finish it. The Content-Length is the WHOLE body's, so the client keeps
    reading and receives all of it late. That is why a pause is not a fault:
    the reply is correct, only its delivery is split. ``drop_at`` is the
    opposite — it announces a size it never sends and closes.

    ``suppress_body`` says "send this response's status and headers, then stop"
    — the body is still built and still sized (Content-Length announces what a
    body-carrying request would have received), only the bytes are withheld.
    That is what an HTTP HEAD gets. It differs from ``no_body``, which is the
    dead-node 503: no Content-Type, no Content-Length, nothing to size.

    ``reply_headers`` are the chosen headers of the scenario, for a targeted
    endpoint. The HTTP adapter and the WebSocket adapter write them on each
    reply that has a status line, and the gRPC adapter as the header metadata
    of each reply. ``reply_trailers`` are the chosen trailing metadata, which
    only the gRPC adapter writes. Empty means none.
    """

    action: str  # respond | no_body | hang | drop
    status: int = 200
    body: object = None
    drop_at: str = "before_headers"
    latency_ms: int = 0
    pause_at: str | None = None
    pause_ms: int = 0
    corruption_mode: str | None = None
    missing_field: str | None = None
    suppress_body: bool = False
    reply_headers: dict = field(default_factory=dict)
    reply_trailers: dict = field(default_factory=dict)


def with_reply_headers(result: ServeResult, chosen: dict, trailers: dict | None = None) -> ServeResult:
    """Return ``result`` with the chosen headers and trailers of the scenario. Empty ones return it as it is.

    They go on a copy: a listener can raise one shared ServeResult for each
    request, and a header set for one request must not reach the next.
    """
    if not chosen and not trailers:
        return result
    return replace(result, reply_headers=dict(chosen), reply_trailers=dict(trailers or {}))


class Listener(ABC):
    def __init__(self, provider: Provider, endpoint: Endpoint) -> None:
        self.provider = provider
        self.endpoint = endpoint

    def arrive(self, headers: dict | None = None, deadline_remaining_ms: int | None = None) -> dict:
        """Record the arrival of one request, and return its row for
        ``serve(request, entry=...)``. The row keeps every header in
        ``headers``, the ``lava-`` ones in ``lava_headers`` too, and the
        ``router-`` ones in ``router_headers``.
        ``deadline_remaining_ms`` is for a gRPC call: the time that the
        deadline of the caller had left."""
        return self.provider.log.record_arrival(
            self.endpoint.interface,
            self.endpoint.transport,
            self.endpoint.port,
            headers=headers,
            deadline_remaining_ms=deadline_remaining_ms,
            **headers_by_family(headers),
        )

    def tls_handshake(self) -> None:
        """Record a client that opened TLS on this plain REST endpoint, as a row of
        the status ``tls_handshake`` with no method and no request id. The socket
        adapter calls it and closes the connection: a router that followed a REST
        redirect from http to https (the ``https`` target of ``redirect``) does
        that, so the row is how a test sees that the router followed it."""
        self.provider.log.push(
            "*",
            "tls_handshake",
            0,
            interface=self.endpoint.interface,
            transport=self.endpoint.transport,
            port=self.endpoint.port,
        )

    def body_for_history(self, request: RawRequest) -> bytes | None:
        """The request body whose length and SHA-256 the history row records.
        Default: none. REST overrides it for a verb that carries a body."""
        return None

    def path_for_history(self, request: RawRequest) -> str | None:
        """The URL path that the history row records. Default: none. The GraphQL
        listener overrides it, because a GraphQL provider answers at any path and
        a test needs to see which one the router used."""
        return None

    def serve(self, request: RawRequest, entry: dict | None = None) -> ServeResult:
        if entry is None:
            entry = self.arrive(request.headers)
        recorded_body = self.body_for_history(request)
        if recorded_body is not None:
            self.provider.log.record_body(entry, recorded_body)
        recorded_path = self.path_for_history(request)
        if recorded_path is not None:
            self.provider.log.record_path(entry, recorded_path)
        scenario = self.provider.scenario.snapshot()
        # One stateful policy step per request: the transports filter plus the
        # fail_first_n window (consumed here, exactly once).
        targeted, mode = fault_policy.resolve_mode(scenario, self.endpoint, self.provider)
        latency = scenario.get("latency_ms", 0) if targeted else 0
        # The chosen headers and trailers go on every reply of a targeted
        # endpoint, whatever its kind, so each return below passes through
        # with_reply_headers.
        chosen = (scenario.get("reply_headers") or {}) if targeted else {}
        trailers = (scenario.get("reply_trailers") or {}) if targeted else {}

        # Provider-wide down is pre-parse: no body is read, so the row records
        # method="*" and no request id, on every interface. The provider does
        # not wait for the latency, so the row records 0. A followed hop of a
        # redirect is the one exception: its path names its hop and request id
        # (redirect_mark), so its row keeps them, and a reader of the request's
        # rows sees that the client followed.
        if targeted and mode == "down":
            request_id = self._record_redirect_mark(entry, request)
            self.provider.log.finalize(entry, method="*", status="down", latency_ms=0, request_id=request_id)
            return with_reply_headers(self.build_down(), chosen, trailers)

        try:
            parsed = self.parse_request(request)
        except DirectResponse as direct:
            self.provider.log.finalize(
                entry,
                method=direct.method,
                status=direct.status_label,
                latency_ms=0,
                request_id=direct.request_id,
            )
            return with_reply_headers(direct.result, chosen, trailers)
        except ParseError as exc:
            request_id = self._record_redirect_mark(entry, request)
            self.provider.log.finalize(entry, method="*", status="parse_error", latency_ms=0, request_id=request_id)
            return with_reply_headers(self.build_parse_error(exc), chosen, trailers)

        # Per-method override merge (targeted endpoints only — the transports
        # filter scopes the whole block, overrides included).
        merged = scenario
        method_cfg: dict = {}
        if targeted:
            key = self.method_key(parsed)
            responses = scenario.get("responses") or {}
            cfg = responses.get(key) if key is not None else None
            if isinstance(cfg, dict):
                method_cfg = cfg
        if any(k in method_cfg for k in _METHOD_OVERRIDE_KEYS):
            merged = dict(scenario)
            merged["mode"] = mode  # the windowed mode; the override may shadow it
            for k in _METHOD_OVERRIDE_KEYS:
                if k in method_cfg:
                    merged[k] = method_cfg[k]
            mode = merged["mode"]
            latency = merged.get("latency_ms", 0)

        # A redirect answers before any canned body, fault or content: the
        # provider sends the client elsewhere and says nothing about the request.
        # The settings that say how a reply is delivered still apply to it.
        # A followed hop that has had all its redirects is served as the request
        # it repeats (redirect_hop), and its row records where it was sent.
        hop = self.redirect_hop(parsed)
        redirect = merged.get("redirect") if targeted else None
        if redirect and (hop or 0) < redirect.get("hops", 1):
            planned = self.build_redirect(parsed, redirect, request, (hop or 0) + 1)
            if planned is not None:
                planned.latency_ms = latency
                status_label = self._set_delivery(planned, "redirect", scenario)
                location = planned.reply_headers.get("Location")
                self.provider.log.record_redirect(entry, request.path, request.query, hop or 0, location=location)
                self.provider.log.finalize(
                    entry,
                    method=self.request_method(parsed),
                    status=status_label,
                    latency_ms=latency,
                    request_id=self.request_id(parsed),
                )
                # The redirect's own Location replaces a chosen one in any letter
                # case: two Location headers would send the hop to either.
                kept = {name: value for name, value in chosen.items() if name.lower() != "location"}
                return with_reply_headers(planned, {**kept, **planned.reply_headers}, trailers)
        if hop:
            self.provider.log.record_redirect(entry, request.path, request.query, hop)

        waited = True  # False for a hang: the provider does not wait for the latency, and the row records 0
        override = self.build_body_override(method_cfg) if method_cfg else None
        if override is not None:
            result = override
            # The status of the canned reply decides its label, never its body.
            status_label = "success" if 200 <= override.status < 300 else "error"
            request_id = self.request_id(parsed)
        else:
            verdict = fault_policy.ladder(mode, merged) if targeted else fault_policy.NONE_VERDICT
            if verdict.kind == "down":
                # Per-method down: the body was parsed to find the override, so
                # the entry carries the real method / id and pays the latency.
                self.provider.log.finalize(
                    entry,
                    method=self.request_method(parsed),
                    status="down",
                    latency_ms=latency,
                    request_id=self.request_id(parsed),
                )
                result = self.build_down()
                result.latency_ms = latency
                return with_reply_headers(result, chosen, trailers)
            if verdict.kind != "none":
                result = self.build_fault(verdict, parsed)
                status_label = _STATUS_LABEL[verdict.kind]
                request_id = self.request_id(parsed)
                waited = verdict.kind != "hang"
            else:
                status, body = self.build_content(parsed, _content_scenario(scenario, targeted), request)
                result = self.build_success(status, body)
                status_label = self.success_label(status, body, parsed)
                request_id = self.response_id(body) or self.request_id(parsed)

        if result.action in ("respond", "drop"):
            result.latency_ms = latency
        # Corruption composes with any body actually written (a success OR a
        # rate_limit / error fault), scoped by the same transports filter the
        # fault ladder uses.
        if result.action == "respond" and targeted:
            status_label = self._set_delivery(result, status_label, scenario)

        self.provider.log.finalize(
            entry,
            method=self.request_method(parsed),
            status=status_label,
            latency_ms=latency if waited else 0,
            request_id=request_id,
        )
        return with_reply_headers(result, chosen, trailers)

    @abstractmethod
    def parse_request(self, request: RawRequest) -> dict: ...

    @abstractmethod
    def build_fault(self, verdict: fault_policy.Verdict, request: dict) -> ServeResult: ...

    @abstractmethod
    def build_success(self, status: int, body: object) -> ServeResult: ...

    def build_down(self) -> ServeResult:
        """The reply of a provider in the mode ``down``. Default: HTTP 503 with
        no body. Return a new object for each call: for a per-method ``down``
        the flow sets ``latency_ms`` on it."""
        return ServeResult(action="no_body", status=503)

    def build_content(self, parsed: dict, scenario: dict, request: RawRequest) -> tuple[int, object]:
        """The success content of one request: its HTTP status and its body.
        The flow asks this hook only when the request gets no fault and no
        canned body. Default: ask the chain object of the pool of the
        provider. ``request`` is the request of the adapter, for a listener
        that needs more than the parsed fields."""
        chain = self.provider.pool.chain_object
        return chain.build_success(parsed, scenario, self.provider.quirks.snapshot(), self.endpoint.interface)

    def _set_delivery(self, result: ServeResult, status_label: str, scenario: dict) -> str:
        """Put the corruption and the pause of the scenario on a reply of a targeted
        endpoint, and return the status label of its history row."""
        status_label = self.corrupt(result, status_label, scenario)
        # A pause composes the same way and for the same reason: it changes
        # how a body reaches the wire, not what the body says.
        result.pause_at = scenario.get("pause_at")
        result.pause_ms = scenario.get("pause_ms", 0) or 0
        return status_label

    def corrupt(self, result: ServeResult, status_label: str, scenario: dict) -> str:
        """Apply the corruption of the scenario to a reply of this endpoint, and
        return the status label of the history row. Default: mark the reply, and
        the socket adapter corrupts the bytes. The label stays."""
        result.corruption_mode = scenario.get("corruption_mode")
        result.missing_field = scenario.get("missing_field")
        return status_label

    def build_parse_error(self, exc: ParseError) -> ServeResult:
        """Response for malformed input. Default is the JSON-RPC -32700 envelope
        (what Tendermint emits); transports that never raise ParseError don't
        reach this."""
        return ServeResult(
            action="respond",
            status=400,
            body={
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32700, "message": f"Parse error: {exc}"},
            },
        )

    def method_key(self, request: dict) -> object:
        """The ``responses`` key that selects this request's per-method fault
        override. Default: the method name of the request, which is the key on
        JSON-RPC, Tendermint RPC and gRPC. REST overrides to its (verb,
        template) pair."""
        return request.get("method") if isinstance(request, dict) else None

    def redirect_hop(self, parsed: dict) -> "int | None":
        """Which hop of a redirect of this provider the request is: None for a
        request that did not come from one. Default: None. The REST listener
        reads it from the path that its redirect sent the client to."""
        return None

    def redirect_mark(self, request: RawRequest) -> "tuple[int, int | str | None] | None":
        """``(hop, request id)`` that the path of a followed hop names, read
        before the request is parsed, or None. Default: None. The REST listener
        reads it from the path that its redirect sent the client to."""
        return None

    def _record_redirect_mark(self, entry: dict, request: RawRequest) -> "int | str | None":
        """Write the hop of a followed redirect on a row that ends before the
        request is parsed, and return its request id (None for any other
        request)."""
        mark = self.redirect_mark(request)
        if mark is None:
            return None
        hop, request_id = mark
        self.provider.log.record_redirect(entry, request.path, request.query, hop)
        return request_id

    def build_redirect(self, parsed: dict, redirect: dict, request: RawRequest, next_hop: int) -> "ServeResult | None":
        """The redirect that sends the client on to hop ``next_hop``, with its
        ``Location`` in ``reply_headers``. Default: None, as only the REST listener
        answers with a redirect (the control API refuses one elsewhere)."""
        return None

    def build_body_override(self, method_cfg: dict) -> "ServeResult | None":
        """Per-method canned {status, body} response, bypassing fault + chain.
        JSON-RPC and GraphQL support it; the default is no override."""
        return None

    def success_label(self, status: int, body: object, request: dict | None = None) -> str:
        """History status for a success-path response. Default: ``error`` if the
        body carries an error envelope, else ``success``. REST overrides to label
        a reply outside 2xx ``error``, and a 404 for a path that the simulator
        does not serve ``not_found``. ``request`` is the parsed request."""
        return "error" if isinstance(body, dict) and "error" in body else "success"

    # Default request/response accessors work for the JSON-RPC dict shape;
    # transports with a different shape override these.
    def request_method(self, request: dict) -> str:
        return request.get("method", "*") if isinstance(request, dict) else "*"

    def request_id(self, request: dict):
        return request.get("id") if isinstance(request, dict) else None

    def response_id(self, body: object):
        return body.get("id") if isinstance(body, dict) else None
