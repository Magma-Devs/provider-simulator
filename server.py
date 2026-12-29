"""Provider-simulator bootstrap + the socket adapters.

Everything the simulator *decides* lives in the ``provider_simulator`` package:
the topology, the per-provider domain objects, the fault policy, the chain
response builders, the per-transport Listeners, and the control API. This
module is the wire layer on top of them — it binds one socket per endpoint in
the registry and PERFORMS each listener's plan:

- HTTP request/response endpoints (jsonrpc / rest / tendermintrpc / graphql) run a
  ``BaseHTTPRequestHandler`` that builds a ``RawRequest``, calls
  ``Listener.serve()``, and turns the returned ``ServeResult`` into wire bytes
  (via ``listeners.wire.serialize``), a hang, or a connection drop.
- gRPC endpoints run the servicers of the gRPC listener module. Each call goes
  through ``Listener.serve()``, and the adapter ends the call with a status or
  returns the reply message that the listener module builds. The same
  thread also performs ``mode="port_closed"``, the one fault that is not a
  reply: it stops the endpoint's gRPC server, which closes the port, and starts
  a new one when the mode is gone.
- WebSocket endpoints own the socket, the RFC 6455 frame bytes, and the reader
  thread and the writer thread of each connection. The provider's
  ``JsonRpcWsListener`` decides the upgrade request, and this module performs
  the decision. Each JSON TEXT frame goes through ``Listener.serve()`` of that
  listener, which also answers a subscribe frame and an unsubscribe frame. A
  JSON frame whose method is a list or an object is the one exception: the
  adapter closes the connection for it.
- Each ``http`` endpoint and each ``ws`` endpoint also has one
  ``_HttpPortLoop``. The loop performs ``mode="port_closed"`` for its port: it
  closes the server of the port, and it starts a new server on the same port
  when the mode is gone.
- The control API (port 19000) dispatches each route to a ``ControlApi``
  method and writes its (status, dict) result as JSON.

The process entry point is ``run.py`` — never execute this file as
``__main__``: loading it a second time under a different module name would
duplicate module state (one WS-subscription registry per copy) and desync the
control API from the listeners.
"""

import errno
import ipaddress
import json
import logging
import os
import queue
import socket
import socketserver
import sys
import threading
import time
import typing
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from constants import (
    CACHE_SIM_PORTS,
    CONTROL_PORT,
    RESP_CONTROL_PORT,
    RESP_PROXY_PORTS,
    RESP_STORE_DB,
    RESP_STORE_HOST,
    RESP_STORE_PASSWORD,
    RESP_STORE_PORT,
    RESP_STORE_USERNAME,
)
from provider_simulator.cache_sim import CacheSimRegistry
from provider_simulator.control_api import ControlApi
from provider_simulator.domain.registry import Registry, build_registry
from provider_simulator.domain.router_headers import provider_address_headers
from provider_simulator.domain.scenario import HTTP_TOKEN_CHARS
from provider_simulator.listeners import (
    GraphQLListener,
    JsonRpcListener,
    JsonRpcWsListener,
    Listener,
    RawRequest,
    RestListener,
    ServeResult,
    TendermintListener,
    wire,
    ws_protocol,
)
from provider_simulator.listeners.rest import allowed_verbs
from provider_simulator.listeners.ws import Subscription, WsConnection, WsSubscriptions, event_message
from provider_simulator.port_gate import PortGate
from provider_simulator.resp_control import RespControlApi
from provider_simulator.resp_proxy import RespProxy

_log = logging.getLogger(__name__)


class _SimThreadingHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer for every listener.

    request_queue_size is the OS listen() backlog — how many freshly-arrived
    connections the kernel holds before a worker thread accepts them. The
    stdlib default of 5 is far too shallow for the burst of concurrent relays
    the router fans out under load; 128 gives ample headroom.

    daemon_threads keeps per-request worker threads from blocking interpreter
    shutdown.
    """

    request_queue_size = 128
    daemon_threads = True

    # Wiring attached by SimulatorServer.start() before serving begins.
    listener: Listener
    control: ControlApi
    registry: Registry
    extra_ready_ports: "frozenset[int]"


class _ProviderHTTPServer(_SimThreadingHTTPServer):
    """The server of one ``http`` or ``ws`` provider port. It can close its port.

    ``mode="port_closed"`` closes the port with ``close_port()``. A closed
    listening socket is not sufficient for that: a worker thread continues to
    serve each connection that the server accepted before. So the server
    records each client socket that it accepts, and ``close_port()`` ends each
    one.

    A closed server does not open again. A new server object on the same port
    opens the port.

    The control server and the RESP control server are plain
    ``_SimThreadingHTTPServer`` objects. No scenario closes them.
    """

    def __init__(self, *args, **kwargs) -> None:
        self._clients: set[socket.socket] = set()
        self._clients_lock = threading.Lock()
        # True after ``serve()`` started the serve thread. ``shutdown()`` waits
        # for the serve loop, so nothing calls it for a server that never served.
        self.serve_started = False
        # True after ``close_port()`` began. An OSError of the serve thread or
        # of a worker thread is then a result of the close.
        self.closed_by_scenario = False
        super().__init__(*args, **kwargs)

    def serve(self) -> threading.Thread:
        """Start ``serve_forever`` on a daemon thread, and return the thread.

        The name of the thread is ``port-<port>-serve``. The loop of the port
        has the name ``port-<port>``."""
        thread = threading.Thread(target=self._serve_until_stopped, daemon=True, name=f"port-{self.server_port}-serve")
        thread.start()
        self.serve_started = True
        return thread

    def _serve_until_stopped(self) -> None:
        """Run ``serve_forever``. The serve thread raises no error for a closed port.

        ``close_port()`` can close the socket before the serve loop registers
        it for its poll. The loop then stops with a ValueError or an OSError.
        """
        try:
            self.serve_forever()
        except (OSError, ValueError):
            if not self.closed_by_scenario:
                raise

    def close_port(self) -> None:
        """Refuse new connections, end the open ones, and tell the serve loop to stop.

        This method waits for nothing. The serve loop ends on its own thread.
        Each worker thread ends when its next read or write fails.

        A second call finishes a call that raised before its end.
        """
        with self._clients_lock:  # the flag and the copy change together
            self.closed_by_scenario = True
            clients = list(self._clients)
        # ``socket.shutdown`` comes before ``socket.close``, and it is not
        # ``BaseServer.shutdown``. On Linux a listening socket accepts
        # connections for as long as the serve loop sits in its poll, if only
        # ``close`` runs. ``socket.shutdown`` takes the socket out of the
        # listening state at once.
        try:
            self.socket.shutdown(socket.SHUT_RDWR)
        except OSError as exc:
            # A Mac answers ENOTCONN here, and that is expected. EBADF means
            # that an earlier call of this method closed the socket.
            if exc.errno not in (errno.ENOTCONN, errno.EBADF):
                _log.warning("provider port %s: the listening socket did not shut down: %s", self.server_port, exc)
        self.socket.close()
        for client in clients:
            try:
                client.shutdown(socket.SHUT_RDWR)  # not close(): the worker thread owns the socket
            except OSError:
                pass  # the client is gone
        if self.serve_started:
            # Nothing waits for the old serve loop.
            threading.Thread(target=self.shutdown, daemon=True).start()

    def get_request(self):
        """Accept one connection, and record its socket.

        The serve loop can accept a connection in the moment of the close.
        ``close_port()`` does not have that socket in its copy, so this method
        ends the connection. ``BaseServer._handle_request_noblock`` drops the
        OSError.
        """
        request, client_address = super().get_request()
        with self._clients_lock:
            if self.closed_by_scenario:
                request.close()
                raise OSError(f"provider port {self.server_port} is closed by a scenario")
            self._clients.add(request)
        return request, client_address

    def shutdown_request(self, request) -> None:
        with self._clients_lock:
            self._clients.discard(request)
        super().shutdown_request(request)

    def handle_error(self, request, client_address) -> None:
        """Drop the OSError of a worker thread that ``close_port()`` cut off.

        ``close_port()`` ends the socket of the worker thread, so the next read
        or write of the thread fails. That error is a result of the close. Each
        other error prints its traceback: an error before the close, and an
        error that is not an OSError.
        """
        if self.closed_by_scenario and isinstance(sys.exc_info()[1], OSError):
            return
        super().handle_error(request, client_address)


def _port_is_closed(server: object) -> bool:
    """True when ``close_port()`` began for the server of this connection.

    ``close_port()`` shuts down each client socket. On Linux the bytes that
    arrived before the shutdown stay readable. So a worker thread can read a
    whole request, an upgrade request or a frame after the port closed. A
    closed port receives no request: an adapter drops what it reads then, with
    no history row and no reply.

    The control server and the RESP control server have no such flag.
    """
    return bool(getattr(server, "closed_by_scenario", False))


# ── HTTP request/response adapter (jsonrpc / rest / tendermintrpc / graphql) ───


def _content_type_with_provider_name(media_type: str, provider_name: str) -> str:
    """Return ``media_type`` with the provider name as its ``sim-provider`` parameter.

    A smart-router drops every reply header of a provider except a short list,
    and ``Content-Type`` is on that list. So this parameter is how the name of
    the provider that answered reaches a client behind a router, with no change
    of a reply body. The name is ``Provider.name``, with the spelling and the
    case that ``GET /providers`` reports. ``_HttpListenerHandler.send_header``
    is the one caller.

    The parameter comes after each parameter that ``media_type`` has. Its value
    follows the rules of ``_with_media_type_parameter``: a plain token when each
    character of the name is an HTTP token character, and a quoted string in
    each other case.

    An empty name adds no parameter: the result is ``media_type``. A provider
    that is built outside ``build_registry`` has an empty name.
    """
    return _with_media_type_parameter(media_type, "sim-provider", provider_name)


def _content_type_with_caller_address(media_type: str, caller_address: str) -> str:
    """Return ``media_type`` with the address of the caller as its ``sim-caller`` parameter.

    The caller of a provider port is the process that opened the connection.
    Behind a smart-router that is the router. Where each router pod has an
    address of its own, the address tells which pod sent the request. A
    smart-router passes ``Content-Type`` on, so a client behind the router
    reads the address from the reply, with no change of a reply body.

    A router keeps a reply in its cache with this header. So a reply from the
    cache carries the address of the pod that asked the provider, and that pod
    is not always the one that answered the client.

    The value follows the rules of ``_with_media_type_parameter``. An empty
    address adds no parameter. ``_HttpListenerHandler.send_header`` is the one
    caller, and it writes this parameter after ``sim-provider``.
    """
    return _with_media_type_parameter(media_type, "sim-caller", caller_address)


def _with_media_type_parameter(media_type: str, name: str, value: str) -> str:
    """Return ``media_type`` with the parameter ``name`` after each parameter it has.

    The value is a plain token when each of its characters is an HTTP token
    character. In each other case it is a quoted string, with a backslash
    before each ``"`` and each backslash of the value. An empty value adds no
    parameter: the result is ``media_type``.
    """
    if not value:
        return media_type
    if all(char in HTTP_TOKEN_CHARS for char in value):
        text = value
    else:
        text = '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'
    return f"{media_type}; {name}={text}"


def _caller_address(client_address: object) -> str:
    """The IP address of the peer of a connection, as text. Empty when there is none.

    ``client_address`` is what ``socketserver`` gives a request handler. For a
    TCP connection it is a tuple that starts with the host. An IPv4 peer of an
    IPv6 socket has the form ``::ffff:10.42.0.26``. The result is then the IPv4
    address, so one caller has one spelling on every socket.
    """
    if not isinstance(client_address, tuple) or not client_address:
        return ""
    host = str(client_address[0])
    try:
        parsed = ipaddress.ip_address(host)
    except ValueError:
        return host
    mapped = getattr(parsed, "ipv4_mapped", None)
    return str(mapped) if mapped is not None else str(parsed)


class _ChosenReplyHeaders(BaseHTTPRequestHandler):
    """Writes the chosen headers of a reply at the end of its header block.

    A handler sets ``_reply_headers`` from the ``reply_headers`` of a
    ServeResult before it writes the status line. ``end_headers`` then writes
    them and empties the field, so a reply that the handler did not plan, such
    as the error page for a verb that a port does not serve, carries none.

    A chosen header replaces the header of the same name that the handler
    writes itself: ``send_header`` drops that one. So a chosen ``Date``
    replaces the ``Date`` that ``send_response`` writes, and the reply holds
    one ``Date``.
    """

    # The chosen headers of the reply that the handler writes now, as (name,
    # value) pairs.
    _reply_headers: tuple = ()

    def send_header(self, keyword: str, value: str) -> None:
        if any(keyword.lower() == name.lower() for name, _ in self._reply_headers):
            return
        super().send_header(keyword, value)

    def end_headers(self) -> None:
        chosen, self._reply_headers = self._reply_headers, ()
        for name, value in chosen:
            super().send_header(name, value)
        super().end_headers()


def _upgrade_headers(provider_key: str, chosen: dict) -> dict:
    """The headers that the 101 reply to an upgrade carries after the three of the handshake.

    The simulator names the provider in ``Router-Provider-Address`` and in
    ``Lava-Provider-Address``, the names of the two router families. The
    chosen headers of the scenario follow, and a chosen header replaces the
    simulator's header of the same name only, as ``_ChosenReplyHeaders`` does
    on every other reply.
    """
    names = {name.lower() for name in chosen}
    own = provider_address_headers(f"sim-provider-{provider_key}")
    return {**{name: value for name, value in own.items() if name.lower() not in names}, **chosen}


class _HttpListenerHandler(_ChosenReplyHeaders):
    """Performs a Listener's ServeResult on a plain HTTP socket.

    Subclasses pick the verbs they answer, whether ``missing_field`` corruption
    uses dotted paths (REST / Tendermint address nested keys; JSON-RPC targets a
    flat top-level field), and the partial bytes a ``mid_body`` drop sends.

    A request that this thread reads after ``close_port()`` began gets no
    history row and no reply: see ``_port_is_closed``.

    Each reply that ``_perform`` writes with a status line carries the chosen
    headers of its ServeResult: a reply with a body, the bodiless 503 of
    ``down`` and the headers of a reply that ``drop_connection`` cuts.
    """

    # Socket timeout honoured by BaseHTTPRequestHandler: caps the otherwise
    # unbounded body read so a stalled client can't pin a worker thread.
    timeout = 30
    dotted = False
    mid_body_bytes = b'{"jsonrpc":"2.0",'

    server: _SimThreadingHTTPServer  # narrowed for the wiring attributes

    def send_header(self, keyword: str, value: str) -> None:
        """Send one reply header. A ``Content-Type`` header also names the provider and the caller.

        Every ``Content-Type`` that this port sends passes here: the header of a
        reply that a listener planned, of a reply that is cut on purpose, of the
        REST reply to OPTIONS, and of the error page that ``http.server`` writes
        for a verb that this port does not serve. So one place adds the name of
        the provider and the address of the caller, and a new kind of reply
        cannot leave them out.

        A reply with no ``Content-Type`` gets none. A reply body does not change:
        a router compares the bodies of two providers.
        """
        if keyword.lower() == "content-type":
            value = _content_type_with_provider_name(value, self.server.listener.provider.name)
            value = _content_type_with_caller_address(value, _caller_address(self.client_address))
        super().send_header(keyword, value)

    def _run(self, verb: str) -> None:
        if _port_is_closed(self.server):
            self.close_connection = True
            return
        listener = self.server.listener
        headers = dict(self.headers.items())
        # Record the arrival BEFORE the body read: a client that cancels while
        # sending the body still leaves an in_flight history row.
        entry = listener.arrive(headers)
        length = int(self.headers.get("Content-Length", 0) or 0)
        body = self.rfile.read(length) if length > 0 else b""
        parsed = urlparse(self.path)
        raw = RawRequest(
            body=body,
            headers=headers,
            verb=verb,
            path=parsed.path,
            query=parse_qs(parsed.query),
        )
        result = listener.serve(raw, entry=entry)
        self._perform(result)

    def _perform(self, result: ServeResult) -> None:
        self._reply_headers = tuple(result.reply_headers.items())
        if result.action == "hang":
            # Long enough for any reasonable client read timeout to fire,
            # finite so the worker thread eventually unwinds.
            time.sleep(30)
            self._close()
            return
        if result.latency_ms > 0:
            time.sleep(result.latency_ms / 1000.0)
        if result.action == "no_body":
            self.send_response(result.status)
            self.end_headers()
            return
        if result.action == "drop":
            self._drop(result.drop_at)
            return
        status, raw, emit_body = wire.serialize(
            result.status,
            result.body,
            result.corruption_mode,
            result.missing_field,
            dotted=self.dotted,
        )
        if not emit_body:
            raw = b""
        self.send_response(status)
        # A str body (the JSON-RPC rate_limit fault's prose text) is written
        # to the wire as-is by wire.serialize, not JSON-encoded — the
        # Content-Type must say so, or a client would try to JSON-decode
        # plain text. Every other body shape is sent AS application/json,
        # which is not the same as being valid JSON: corruption_mode
        # "invalid_json" and "truncated" deliberately emit bytes that do not
        # parse, and they keep the JSON content type on purpose, because that
        # is what a real endpoint returning a broken body looks like.
        content_type = "text/plain; charset=utf-8" if isinstance(result.body, str) else "application/json"
        if getattr(result, "corruption_mode", None) == "null_body":
            # The whole body was replaced by the JSON literal ``null``; the
            # original body's type no longer describes what is on the wire.
            content_type = "application/json"
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if result.pause_at == "after_headers":
            self._hold(result.pause_ms)
        # suppress_body: the listener sized a body but told us to withhold it
        # (an HTTP HEAD). Content-Length above still announces the size a
        # body-carrying request would have received.
        if raw and not result.suppress_body:
            if result.pause_at == "mid_body":
                # Content-Length above is the WHOLE body's, so the client is
                # still waiting for the rest when the hold begins. That is what
                # makes this a slow reply rather than a broken one.
                #
                # Only the PAUSED writes are guarded. A hold outlasts the
                # caller's own window on purpose, so the caller giving up is the
                # expected outcome here and the second write routinely meets a
                # closed peer. The ordinary write below is NOT guarded: a failure
                # there is a real fault and must surface, and widening this
                # except over it would silence write errors on every response the
                # simulator sends.
                split = len(raw) // 2
                try:
                    self.wfile.write(raw[:split])
                    self._hold(result.pause_ms)
                    self.wfile.write(raw[split:])
                except OSError:
                    pass  # the caller gave up during the hold, as intended
            else:
                self.wfile.write(raw)
        elif result.pause_at == "mid_body":
            # No body to be part way through. Two ways to get here: an
            # ``empty_response`` corruption on any transport, and an HTTP HEAD —
            # which is REST-ONLY, because ``suppress_body`` is set in exactly one
            # place, ``listeners/rest.py``, and only ``_RestHttpHandler`` answers
            # HEAD at all.
            #
            # The caller still asked for the reply to be HELD, and holding is
            # closer to that than answering at once, so this degrades to the
            # after_headers behaviour rather than silently doing nothing. A pause
            # that vanishes reads as a provider that simply answered quickly.
            try:
                self._hold(result.pause_ms)
            except OSError:
                pass

    def _drop(self, drop_at: str) -> None:
        try:
            if drop_at == "after_headers":
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", "100")  # promise a body never sent
                self.end_headers()
            elif drop_at == "mid_body":
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", "100")
                self.end_headers()
                self.wfile.write(self.mid_body_bytes)  # ~half a body
                self.wfile.flush()
            # before_headers (default): no bytes at all
        except OSError:
            pass  # client may already be gone
        self._close()

    def _hold(self, pause_ms: int) -> None:
        """Wait, leaving the socket open and whatever is written already sent.

        The flush is DEFENSIVE, not load-bearing, and the difference is worth
        recording because the obvious reading is the other one. ``wfile`` is
        unbuffered here — ``BaseHTTPRequestHandler.wbufsize`` is 0 — so each
        write has already reached the socket and the split happens without it.
        Measured by removing the flush: the reply still arrived in two pieces.

        It stays because a later change to ``wbufsize`` would otherwise turn
        every paused reply into one late reply, silently, and the tests that
        would catch it are the only thing standing between that and a suite that
        still looks green. ``_drop`` flushes at its ``mid_body`` branch for the
        same reason.
        """
        try:
            self.wfile.flush()
        except OSError:
            return  # client already gone; nothing to hold for
        if pause_ms > 0:
            time.sleep(pause_ms / 1000.0)

    def _close(self) -> None:
        try:
            self.connection.close()
        except OSError:
            pass

    def _send_json(self, status: int, data: dict) -> None:
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        """Suppress the default per-request stdout logging."""


class _JsonRpcHttpHandler(_HttpListenerHandler):
    def do_POST(self):
        self._run("POST")


class _TendermintHttpHandler(_HttpListenerHandler):
    dotted = True

    def do_GET(self):
        self._run("GET")

    def do_POST(self):
        self._run("POST")


class _RestHttpHandler(_HttpListenerHandler):
    dotted = True
    mid_body_bytes = b'{"block":'

    def handle(self) -> None:
        """Read the requests of a connection, unless it opens with a TLS handshake.

        Only a REST port looks, because only a REST provider answers with a
        redirect: every other port hands its connection to ``http.server`` at once.

        A provider port speaks plain HTTP. A client that opens TLS on it, such as a
        router following a REST redirect from http to https (the ``https`` target
        of ``redirect``), sends a ClientHello, whose first byte is 0x16 and which
        holds no line break. ``http.server`` would wait for a request line until
        its timeout, so the client would read a hang. Instead the port writes a
        ``tls_handshake`` row and closes the connection, which the client reads at
        once as a failed handshake, and a test reads the row as proof that the
        client followed the redirect.

        The check runs once, before the first request of the connection: only a
        new connection can open with a handshake, and a later request may already
        sit in the read buffer, where a peek at the socket would not see it.
        """
        if self._opens_with_a_tls_handshake():
            return
        super().handle()

    def _opens_with_a_tls_handshake(self) -> bool:
        """Whether the connection was handled before its first request: a TLS
        handshake, recorded and closed, or a client that sent nothing within the
        timeout, closed as ``http.server`` closes a request line that never comes,
        without a second wait for it."""
        try:
            first = self.connection.recv(1, socket.MSG_PEEK)
        except TimeoutError:
            self.close_connection = True
            return True
        except OSError:
            return False  # the base class reads the same socket and handles its error
        if first != b"\x16" or _port_is_closed(self.server):
            return False
        self.server.listener.tls_handshake()
        self.close_connection = True
        self._close()
        return True

    def do_GET(self):
        self._run("GET")

    def do_POST(self):
        self._run("POST")

    def do_PUT(self):
        self._run("PUT")

    def do_DELETE(self):
        self._run("DELETE")

    def do_HEAD(self):
        # HEAD reaches the listener as HEAD: it borrows the GET route there and
        # comes back with a plan that says "headers only". History records the
        # HEAD, and dropping the body is the plan's instruction, not a rule the
        # socket layer invents.
        self._run("HEAD")

    def do_OPTIONS(self):
        # RFC 7231: answer with the verbs registered for this path. Not routed
        # through the listener — OPTIONS is a wire-metadata query, not a call.
        path = urlparse(self.path).path
        allowed = allowed_verbs(path)
        if not allowed:
            self._send_json(404, {"code": "not_found", "method": "OPTIONS", "path": path})
            return
        if "GET" in allowed and "HEAD" not in allowed:
            allowed.append("HEAD")  # HEAD is implied by GET
        allowed.append("OPTIONS")
        self.send_response(204)
        self.send_header("Allow", ", ".join(allowed))
        self.send_header("Content-Length", "0")
        self.end_headers()


class _GraphQLHttpHandler(_HttpListenerHandler):
    """GraphQL answers a POST at any path. A GET gets the 501 that ``http.server``
    writes for a verb that this port does not serve."""

    # A ``missing_field`` path reaches nested keys, such as ``data.chainIdentifier``.
    dotted = True
    mid_body_bytes = b'{"data":'

    def do_POST(self):
        self._run("POST")


# ── WebSocket adapter ─────────────────────────────────────────────────────────

# Sentinel placed on a connection's out_queue to tell its writer thread to exit.
_WS_SENTINEL = object()


def _ws_writer_loop(connection, out_queue: "queue.Queue") -> None:
    """Drain out_queue and sendall each frame. Exits on the sentinel or when
    the peer disconnects."""
    while True:
        item = out_queue.get()
        if item is _WS_SENTINEL:
            return
        try:
            connection.sendall(item)
        except OSError:
            return


def _ws_text_frame(payload_obj, corruption_mode=None, missing_field=None) -> bytes:
    """Encode a dict as a WS TEXT frame, applying the same corruption
    transforms the HTTP adapters apply (empty_response = zero-payload frame)."""
    _status, raw, emit_body = wire.serialize(200, payload_obj, corruption_mode, missing_field, dotted=False)
    return ws_protocol.encode_frame(ws_protocol.OPCODE_TEXT, raw if emit_body else b"", mask=False)


class _WireSubscriptions(WsSubscriptions):
    """WsSubscriptions that also owns the wire side of an emitted event.

    The control API pushes an event at a subscription id. The registry asks
    this subclass for what goes on the queue of the connection: the ready
    frame BYTES of the event in the envelope of its subscribe method (the
    writer thread only ever sends bytes). The registry writes the history row
    of the push.
    """

    def frame_of(self, sub: Subscription, event: object) -> bytes:
        return _ws_text_frame(event_message(sub, event))


class _WsHandler(_ChosenReplyHeaders):
    """WebSocket endpoint: HTTP upgrade handshake + per-frame JSON-RPC.

    A WS endpoint is still ``(jsonrpc, ws, port)``, so frames are served by the
    provider's JsonRpcWsListener — same chain, same fault policy as the http
    endpoint. The listener also decides the upgrade request, and it answers a
    subscribe frame and an unsubscribe frame. This adapter performs what the
    listener decides. What is WS-specific lives here: the handshake bytes, the
    frame codec, and the reader/writer thread pair.

    The answer to an upgrade carries the chosen ``reply_headers`` of the
    listener's decision: the 101 reply, a refusal, and the 101 reply of a drop
    after the headers. A frame carries none.

    The adapter handles these cases with no listener, and each one writes no
    history row: a wrong path (404); a bad upgrade request (400); a ping frame
    (a pong); a close frame (the connection closes); a binary frame, or a text
    frame that is not JSON (no reply); a JSON frame whose method is a list or
    an object (the connection closes); and an upgrade request or a frame that
    this thread reads after ``close_port()`` began (no reply, and the
    connection closes: see ``_port_is_closed``).
    """

    timeout = 30

    server: _SimThreadingHTTPServer

    def do_GET(self):
        if _port_is_closed(self.server):
            self.close_connection = True
            return
        # The ws row of _HTTP_ADAPTERS gives this handler a JsonRpcWsListener.
        listener = typing.cast(JsonRpcWsListener, self.server.listener)
        provider = listener.provider

        # Only /ws accepts the upgrade — wrong-path mistakes fail loudly.
        if urlparse(self.path).path != "/ws":
            self._send_simple_error(404, "not found")
            return
        if (
            self.headers.get("Upgrade", "").lower() != "websocket"
            or "upgrade" not in self.headers.get("Connection", "").lower()
            or self.headers.get("Sec-WebSocket-Version") != "13"
            or not self.headers.get("Sec-WebSocket-Key")
        ):
            self._send_simple_error(400, "bad WS upgrade request")
            return

        client_key = self.headers["Sec-WebSocket-Key"]
        # Every header of the upgrade request goes to the listener. It keeps
        # them all on a history row, and the lava-* and router-* ones a second time.
        headers = dict(self.headers.items())

        # The listener decides the upgrade BEFORE the handshake completes, so a
        # faulted provider refuses the upgrade the way it refuses an HTTP
        # request. The status 101 says: complete the handshake.
        decision = listener.decide_upgrade(headers)
        if decision.action != "respond" or decision.status != 101:
            self._refuse_upgrade(decision, client_key)
            return

        try:
            self.connection.sendall(
                ws_protocol.build_handshake_response(
                    client_key,
                    extra_headers=_upgrade_headers(provider.key, decision.reply_headers),
                )
            )
        except OSError:
            return

        out_queue: "queue.Queue" = queue.Queue(maxsize=1000)
        writer = threading.Thread(
            target=_ws_writer_loop,
            args=(self.connection, out_queue),
            daemon=True,
            name=f"ws-writer-{provider.key}",
        )
        writer.start()
        try:
            self._reader_loop(listener, out_queue, headers)
        finally:
            try:
                out_queue.put_nowait(_WS_SENTINEL)
            except queue.Full:
                pass
            try:
                self.connection.close()
            except OSError:
                pass
            writer.join(timeout=1.0)

    def _refuse_upgrade(self, decision: ServeResult, client_key: str) -> None:
        """Perform a decision of the listener that refuses the WS upgrade: a
        JSON refusal, a hang, or a drop. The listener wrote the history row."""
        provider = self.server.listener.provider
        if decision.action == "respond":
            refusal = decision.body
            assert isinstance(refusal, dict), refusal
            self._reply_headers = tuple(decision.reply_headers.items())
            self._send_simple_error(decision.status, refusal["error"])
            return
        if decision.action == "hang":
            time.sleep(30)
            try:
                self.connection.close()
            except OSError:
                pass
            return
        # drop
        try:
            if decision.drop_at == "after_headers":
                # Complete the 101 (with both *-Provider-Address headers), then close.
                self.connection.sendall(
                    ws_protocol.build_handshake_response(
                        client_key,
                        extra_headers=_upgrade_headers(provider.key, decision.reply_headers),
                    )
                )
            elif decision.drop_at == "mid_body":
                # The 101 has no body — "mid_body" maps to mid-header here.
                self.connection.sendall(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: webso")
            # before_headers (default): silent close, no bytes.
        except OSError:
            pass
        try:
            self.connection.close()
        except OSError:
            pass

    def _reader_loop(self, listener: JsonRpcWsListener, out_queue: "queue.Queue", headers: dict) -> None:
        # ``headers`` is every header of the upgrade request. A frame has no
        # headers of its own, so the row of each frame holds these.
        # One object for the life of the connection. The listener registers
        # each subscription of the connection on it.
        connection = WsConnection(out_queue)
        try:
            while True:
                try:
                    frame = ws_protocol.parse_frame(self.connection.recv)
                except (ws_protocol.FrameParseError, OSError):
                    return
                if _port_is_closed(self.server):
                    return
                if frame.opcode == ws_protocol.OPCODE_CLOSE:
                    return
                if frame.opcode == ws_protocol.OPCODE_PING:
                    try:
                        out_queue.put_nowait(
                            ws_protocol.encode_frame(ws_protocol.OPCODE_PONG, frame.payload, mask=False)
                        )
                    except queue.Full:
                        return
                    continue
                if frame.opcode != ws_protocol.OPCODE_TEXT:
                    continue  # ignore binary etc.

                try:
                    body = json.loads(frame.payload.decode("utf-8"))
                except (json.JSONDecodeError, UnicodeDecodeError):
                    continue
                # A frame whose method is a list or an object closes the
                # connection, with no reply and no history row. The request flow
                # cannot serve such a frame: it stops with an error after it
                # wrote the arrival row. The recorded test
                # test_a_frame_whose_method_is_a_list_or_an_object_closes_the_connection
                # holds this close.
                if isinstance(body, dict) and isinstance(body.get("method"), (list, dict)):
                    return

                result = listener.serve(RawRequest(body=frame.payload, headers=headers, connection=connection))
                if self._perform_frame(result, out_queue) == "close":
                    return
        finally:
            # Tear down every subscription still registered to this connection.
            listener.release(connection)

    def _perform_frame(self, result: ServeResult, out_queue: "queue.Queue") -> str:
        """Perform a ServeResult as a WS frame action. Returns ``"continue"``
        (keep reading) or ``"close"`` (caller must exit the reader loop)."""
        if result.action == "no_body":
            return "close"  # a downed provider kills the connection
        if result.action == "hang":
            # No reply frame; pushed events on other subscriptions still flow.
            return "continue"
        if result.latency_ms > 0:
            time.sleep(result.latency_ms / 1000.0)
        if result.action == "drop":
            try:
                if result.drop_at == "after_headers":
                    # Frame header declaring 100 payload bytes, none sent.
                    self.connection.sendall(bytes([0x81, 100]))
                elif result.drop_at == "mid_body":
                    # Header declaring 100 bytes, send 50, close.
                    self.connection.sendall(bytes([0x81, 100]) + b"X" * 50)
                # before_headers: nothing — fall through to close
            except OSError:
                pass
            return "close"
        try:
            out_queue.put_nowait(_ws_text_frame(result.body, result.corruption_mode, result.missing_field))
        except queue.Full:
            return "close"
        return "continue"

    def _send_simple_error(self, status: int, message: str) -> None:
        try:
            body = json.dumps({"error": message}).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except OSError:
            pass

    def log_message(self, *_):
        """Suppress the default per-request stdout logging."""


# ── Control API adapter (port 19000) ──────────────────────────────────────────


def _cache_route(path: str) -> tuple[str, str]:
    """Split ``/cache/<name>/<action>`` into its name and action.

    The name is a path segment rather than a body field so a cache reads the
    same way in a URL as it does in a log line. An action-less path is the
    cache itself.
    """
    rest = path[len("/cache/") :].strip("/")
    name, _, action = rest.partition("/")
    return name, action


def _dispatch_cache_post(control: ControlApi, path: str, body: dict) -> tuple[int, dict]:
    name, action = _cache_route(path)
    if not name:
        return 404, {"error": "no cache-sim named in the path"}
    if action == "entry":
        return control.cache_stage(name, body)
    if action == "reset":
        return control.cache_reset(name)
    if action == "calls/clear":
        return control.cache_clear_calls(name)
    if action == "selftest-write":
        return control.cache_selftest_write(name)
    return 404, {
        "error": f"unknown cache-sim action {action!r}",
        "actions": ["entry", "reset", "calls/clear", "selftest-write"],
    }


def _dispatch_cache_get(control: ControlApi, path: str) -> tuple[int, dict]:
    name, action = _cache_route(path)
    if not name:
        return 404, {"error": "no cache-sim named in the path"}
    if action == "calls":
        return control.get_cache_calls(name)
    if not action:
        return control.get_cache(name)
    return 404, {"error": f"unknown cache-sim action {action!r}", "actions": ["calls", "(none, for the cache itself)"]}


# How long /ready waits for the control writes that are moving provider ports,
# for all pools together. A port changes in a few milliseconds; a write that
# takes longer than this is waiting on a port that does not change, and /ready
# answers without it.
_READY_LOCK_WAIT_S = 1.0


class _ControlHandler(BaseHTTPRequestHandler):
    """HTTP surface for the ControlApi routes. Parsing and route dispatch only —
    every decision lives in ControlApi; /ready is the exception because probing
    live TCP ports is a socket concern."""

    timeout = 30

    server: _SimThreadingHTTPServer

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0) or 0)
        try:
            body = json.loads(self.rfile.read(length)) if length else {}
        except json.JSONDecodeError as exc:
            self._reply(400, {"error": f"request body is not valid JSON: {exc}"})
            return
        if not isinstance(body, dict):
            self._reply(400, {"error": f"request body must be a JSON object, got {type(body).__name__}"})
            return

        control = self.server.control
        # Parsed, not raw: do_GET has always used urlparse, and a POST carrying
        # a query string would otherwise become an action named "entry?x=1".
        path = urlparse(self.path).path
        if path == "/scenario":
            status, payload = control.apply_scenario(body)
        elif path == "/reset":
            status, payload = control.reset(body.get("pool"))
        elif path == "/history/clear":
            status, payload = control.clear_history(body.get("pool"))
        elif path == "/reset/all":
            status, payload = control.reset_all(body.get("pool"))
        elif path == "/advance":
            status, payload = control.advance(body)
        elif path == "/ws/emit":
            status, payload = control.ws_emit(body)
        elif path.startswith("/cache/"):
            status, payload = _dispatch_cache_post(control, path, body)
        else:
            status, payload = 404, {"error": "unknown path"}
        self._reply(status, payload)

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        query = {k: v[0] for k, v in parse_qs(parsed.query).items()}

        control = self.server.control
        if path == "/health":
            status, payload = control.health()
        elif path == "/version":
            status, payload = control.version()
        elif path == "/ready":
            status, payload = self._ready()
        elif path == "/scenario":
            status, payload = control.get_scenario()
        elif path == "/stats":
            status, payload = control.get_stats()
        elif path == "/topology":
            status, payload = control.get_topology()
        elif path == "/providers":
            status, payload = control.get_providers(query)
        elif path == "/history":
            status, payload = control.get_history(query)
        elif path == "/ws/subscriptions":
            status, payload = control.ws_subscriptions()
        elif path == "/caches":
            status, payload = control.get_caches()
        elif path.startswith("/cache/"):
            status, payload = _dispatch_cache_get(control, path)
        else:
            status, payload = 404, {"error": "unknown path"}
        self._reply(status, payload)

    def _ready(self) -> tuple[int, dict]:
        """``_read_ready`` with the control API's port locks held.

        A control call, a reset and the scenario time-to-live sweep each hold
        the lock of the pools they touch from their write until the ports have
        followed it. Read without the locks, a port whose scenario was just
        reverted is expected to accept while its listener is still coming back,
        and is reported missing.

        The wait for the locks is bounded, for all of them together. A listener
        that cannot reach its state keeps a writer waiting for the whole settle
        time, and the probe must still be answered: it then reads without the
        lock of that pool and names that port as missing, which is what it is."""
        control = self.server.control
        with control.port_locks.within(control.registry.pools, _READY_LOCK_WAIT_S):
            return self._read_ready()

    def _read_ready(self) -> tuple[int, dict]:
        """Real readiness: every registry port accepts a TCP connection — not
        just "the python process started". Wired to the chart's readinessProbe
        so the router's earliest relays can't race the listener binds (a
        connection-refused there poisons the router's pairing pool).

        ``extra_ready_ports`` carries listeners the topology cannot see. The
        RESP proxy and its control listener are neither providers nor rows, so
        registry.ports() looks straight past them, and without this the pod
        reports ready while either of them is unbound or has died.

        The cache-sim port is deliberately still absent. It needs grpcio, which
        is optional here, so a cluster without it would never become ready.

        A port that a scenario closed (``mode="port_closed"``) is not expected
        to accept, so it is left out of the check and named in the reply
        instead. Counting it as missing would fail the readiness probe, the pod
        would leave its Service, and one closed provider would take every
        provider of every pool away from every router."""
        closed = set(self.server.control.ports_closed_by_scenario())
        ports = sorted(
            (set(self.server.registry.ports()) | set(getattr(self.server, "extra_ready_ports", ()))) - closed
        )
        missing = []
        for port in ports:
            probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            probe.settimeout(0.1)
            try:
                if probe.connect_ex(("127.0.0.1", port)) != 0:
                    missing.append(port)
            finally:
                probe.close()
        if missing:
            return 503, {
                "status": "not_ready",
                "listening": len(ports) - len(missing),
                "expected": len(ports),
                "missing_ports": missing,
                "closed_by_scenario": sorted(closed),
            }
        return 200, {
            "status": "ready",
            "listening": len(ports),
            "expected": len(ports),
            "closed_by_scenario": sorted(closed),
        }

    def _reply(self, status: int, data: dict) -> None:
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        """Suppress the default per-request stdout logging."""


# ── RESP proxy adapter (the router's path to its store) ───────────────────────


class _RespProxyServer(socketserver.ThreadingTCPServer):
    """One bound port per RESP store, carrying the router's traffic to it.

    Raw TCP rather than HTTP: RESP is its own protocol and nothing here parses
    it. The proxy moves bytes and decides whether to move them at all, which is
    the entire job.
    """

    allow_reuse_address = True
    daemon_threads = True
    request_queue_size = 128

    # Attached by SimulatorServer.start() before serving begins.
    proxy: RespProxy


class _RespProxyHandler(socketserver.BaseRequestHandler):
    """One connection from the router. Handed straight to the proxy."""

    server: _RespProxyServer

    def handle(self) -> None:
        self.server.proxy.serve(self.request)


# ── RESP control adapter (port 19101) ─────────────────────────────────────────


def _resp_action(path: str) -> str:
    """The action named after ``/resp/``.

    The store is NOT in the path. It is an optional ``?store=`` parameter that
    defaults to the only store there is, which phase 1 always has exactly one
    of. A path segment was the first design here, mirroring the cache-sim's
    ``/cache/<name>/<action>`` -- a cache-sim genuinely has one per zone, so its
    name belongs in the path. A RESP store does not yet, and writing a name into
    every URL for a set of size one buys nothing.

    The parameter rather than nothing at all is the part that matters: the
    sentinel and cluster phases add more than one address, and a flat route with
    no way to say which store would have to change shape then. This one does not.
    """
    return path[len("/resp/") :].strip("/")


def _resp_store_name(control: RespControlApi, query: dict) -> tuple[str | None, dict]:
    """Which store a request means, or a payload saying why that is unanswerable.

    Silence is refused rather than guessed at when more than one store exists. A
    default picked here would send a cut-off to a store the caller did not mean,
    and everything downstream would look correct.
    """
    named = query.get("store")
    known = control.names()
    if named:
        return (named, {}) if named in known else (None, {"error": f"unknown RESP store {named!r}", "stores": known})
    if len(known) == 1:
        return known[0], {}
    if not known:
        return None, {"error": "no RESP store is running here", "stores": []}
    return None, {
        "error": "more than one RESP store is running, so ?store= is required",
        "stores": known,
    }


def _dispatch_resp_post(control: RespControlApi, path: str, body: dict, query: dict) -> tuple[int, dict]:
    action = _resp_action(path)
    name, problem = _resp_store_name(control, query)
    if name is None:
        return 404, problem
    if action == "cutoff":
        return control.cut_off(name, body)
    if action == "restore":
        return control.restore(name)
    if action == "flush":
        return control.flush(name, query)
    if action == "counters/reset":
        return control.reset_counters(name)
    if action == "latency":
        return control.set_latency(name, body)
    return 404, {
        "error": f"unknown RESP action {action!r}",
        "actions": ["cutoff", "restore", "flush", "counters/reset", "latency"],
        "note": "there is deliberately no write: a test that can plant an entry "
        "will plant one instead of making the router store it",
    }


def _dispatch_resp_get(control: RespControlApi, path: str, query: dict) -> tuple[int, dict]:
    action = _resp_action(path)
    name, problem = _resp_store_name(control, query)
    if name is None:
        return 404, problem
    if action == "keys":
        return control.get_entries(name, query)
    if action == "state":
        return control.get_state(name)
    return 404, {"error": f"unknown RESP action {action!r}", "actions": ["keys", "state"]}


class _RespControlHandler(BaseHTTPRequestHandler):
    """HTTP surface for the RespControlApi routes. Parsing and dispatch only.

    A listener of its own rather than more routes on the provider control port.
    The two answer about different things — one about simulated chain nodes, one
    about a store the router keeps its cache in — and a caller that reaches one
    has no business reaching the other by accident.
    """

    timeout = 30

    server: "_RespControlServer"

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0) or 0)
        try:
            body = json.loads(self.rfile.read(length)) if length else {}
        except json.JSONDecodeError as exc:
            self._reply(400, {"error": f"request body is not valid JSON: {exc}"})
            return
        if not isinstance(body, dict):
            self._reply(400, {"error": f"request body must be a JSON object, got {type(body).__name__}"})
            return

        parsed = urlparse(self.path)
        path = parsed.path
        query = {k: v[0] for k, v in parse_qs(parsed.query).items()}
        if path.startswith("/resp/"):
            status, payload = _dispatch_resp_post(self.server.resp_control, path, body, query)
        else:
            status, payload = 404, {"error": "unknown path"}
        self._reply(status, payload)

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        query = {k: v[0] for k, v in parse_qs(parsed.query).items()}

        control = self.server.resp_control
        if path == "/health":
            status, payload = control.health()
        elif path == "/resp":
            status, payload = control.get_stores()
        elif path.startswith("/resp/"):
            status, payload = _dispatch_resp_get(control, path, query)
        else:
            status, payload = 404, {"error": "unknown path"}
        self._reply(status, payload)

    def _reply(self, status: int, data: dict) -> None:
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        """Suppress the default per-request stdout logging."""


class _RespControlServer(_SimThreadingHTTPServer):
    """The RESP control listener. Carries its own api object, not ControlApi's."""

    resp_control: RespControlApi


# ── gRPC adapter ──────────────────────────────────────────────────────────────

# How often a gRPC serve loop runs a pass when nobody woke it. Every control
# write that must move the port wakes the loop, the scenario time-to-live sweep
# included. So this bounds only what no write announces: the loop tries a
# failed bind again.
_GRPC_PORT_POLL_S = 0.2


def _run_grpc_in_thread(grpc_listener, port: int, host: str, gate: PortGate) -> None:
    """Run one gRPC endpoint: an asyncio event loop on this (daemon) thread
    hosting the servicers of the gRPC listener module. Each call goes through
    ``Listener.serve``, and ``_perform`` below performs its ServeResult.

    ``gate`` is how the port is closed and opened again by a scenario
    (``mode="port_closed"``): the loop below stops and starts the server on this
    thread's own event loop and reports each change to it.

    All gRPC imports are local so a missing grpcio never breaks the HTTP-only
    simulator (the caller downgraded gRPC to a warning at bootstrap). This
    function names no protobuf class: the listener module owns them.
    """
    import asyncio

    import grpc

    from provider_simulator.listeners import grpc as grpc_wire

    async def _perform(method: str, request, context):
        metadata = context.invocation_metadata() or []
        # The history row keeps every metadata key, and the lava-* and router-*
        # ones a second time. The listener gets the request message: it knows
        # which field of which method carries the request id.
        headers = {k: v for (k, v) in metadata}
        # The time that the deadline of the caller has left, read once at the
        # arrival. None when the caller set no deadline.
        remaining_s = context.time_remaining()
        deadline_remaining_ms = None if remaining_s is None else max(0, int(remaining_s * 1000))
        entry = grpc_listener.arrive(headers, deadline_remaining_ms=deadline_remaining_ms)
        result = grpc_listener.serve(RawRequest(path=method, headers=headers, message=request), entry=entry)

        status = result.body
        if isinstance(status, grpc_wire.GrpcStatus):
            if result.action == "hang":
                # Long enough for the client deadline to fire, finite so
                # the asyncio task doesn't leak.
                await asyncio.sleep(30)
            elif result.latency_ms > 0:
                await asyncio.sleep(result.latency_ms / 1000.0)
            if result.reply_headers or (result.action == "drop" and result.drop_at in ("after_headers", "mid_body")):
                # Half-open response: metadata out, then the status. Unary
                # RPCs can't stream mid-body, so both variants collapse here.
                # Chosen headers go out the same way. Without them a status is
                # one frame, and its trailing metadata is all that it carries.
                try:
                    await context.send_initial_metadata(grpc_wire.metadata_of(result.reply_headers))
                except Exception:
                    pass
            # The row gets the status name right before the gRPC library gets
            # the status. A caller that went away during the wait cancels this
            # coroutine, so its row keeps no status.
            grpc_listener.status_sent(entry, status.code)
            await context.abort(
                grpc.StatusCode[status.code],
                status.text,
                trailing_metadata=grpc_wire.metadata_of(result.reply_trailers),
            )
            return None  # unreachable — abort raises

        # The history row of the call is finished, except for the status name.
        # A reply that cannot be built ends the call here, with the row as it is.
        response = grpc_wire.message_of(result)
        if result.latency_ms > 0:
            await asyncio.sleep(result.latency_ms / 1000.0)
        if result.reply_headers:
            await context.send_initial_metadata(grpc_wire.metadata_of(result.reply_headers))
        if result.reply_trailers:
            context.set_trailing_metadata(grpc_wire.metadata_of(result.reply_trailers))
        grpc_listener.status_sent(entry, "OK")
        return response

    # One list gives the check, the registration and the reflection list their
    # servicers, so a servicer is not registered with no check.
    servicers = grpc_wire.servicers(_perform)

    # The servicers above and the table of the listener must name the same
    # methods. A served method with no row would record no request id, and the
    # refusal of two methods of one name reads the table. So this endpoint does
    # not start when the two differ.
    grpc_wire.check_servicers({service: servicer for service, servicer, _ in servicers})

    bind = f"[::]:{port}" if host == "0.0.0.0" else f"{host}:{port}"

    def _new_server():
        server = grpc.aio.server()
        grpc_wire.register(server, servicers)
        server.add_insecure_port(bind)
        return server

    async def _serve() -> None:
        """Keep the port in the state the scenario asks for.

        One pass: read whether the scenario closes this port, stop or start the
        server to match, report to the gate. A pass runs when a control write
        wakes the loop and also every ``_GRPC_PORT_POLL_S``, which is what
        tries a failed bind again.

        ``mode="port_closed"`` is performed by ``server.stop(grace=None)``: it
        closes the listening socket and every open connection, and aborts the
        calls in flight. Only that closes the socket. A new server on the same
        port is what opens it again; a stopped ``grpc.aio`` server cannot be
        started a second time.
        """
        loop = asyncio.get_running_loop()
        wake = asyncio.Event()
        gate.attach(lambda: loop.call_soon_threadsafe(wake.set))
        server = None
        last_error = ""
        while True:
            # The ask counter is read BEFORE the scenario. See PortGate.begin_pass.
            seen = gate.begin_pass()
            try:
                if gate.wants_closed():
                    if server is not None:
                        await server.stop(grace=None)
                        server = None
                        _log.info("grpc provider port closed by scenario on %s", bind)
                elif server is None:
                    candidate = _new_server()
                    await candidate.start()
                    server = candidate
                    _log.info("grpc provider bound on %s", bind)
                last_error = ""
            except Exception as exc:
                # A bind that fails is tried again on the next pass. The gate
                # reports what is true meanwhile, so a caller waiting for the
                # port is answered with an error instead of told it worked.
                # Logged once per distinct error, not once per pass.
                if str(exc) != last_error:
                    last_error = str(exc)
                    _log.warning("grpc provider on %s could not change its port state: %s", bind, exc)
            gate.end_pass(seen, is_open=server is not None)
            try:
                await asyncio.wait_for(wake.wait(), timeout=_GRPC_PORT_POLL_S)
            except asyncio.TimeoutError:
                pass
            wake.clear()

    asyncio.run(_serve())


# ── The loop of an http port or a ws port ─────────────────────────────────────

# The time between two passes of an ``_HttpPortLoop`` that nobody asked for.
# Each control write that must move the port asks for a pass, and an ask ends
# the wait at once. So this time bounds only what no write announces: the loop
# tries a failed bind again.
_HTTP_PORT_POLL_S = 1.0


class _HttpPortLoop:
    """Keeps one ``http`` or ``ws`` provider port in the state that its scenario asks for.

    The loop has the form of ``_serve`` in ``_run_grpc_in_thread``. One pass
    reads whether the scenario closes the port, closes or opens the port to
    match, and reports to the gate. A pass runs when a control write asks for
    one, and also each ``_HTTP_PORT_POLL_S``.

    ``_ProviderHTTPServer.close_port()`` performs ``mode="port_closed"``. A
    closed server does not open again, so a new server object on the same port
    opens the port. ``new_server`` makes that object, with the listener of the
    first server.

    A pass reports "open" only for a server that serves and that no
    ``close_port()`` touched. Each other state is "closed": the port has no
    socket, or ``close_port()`` began. So the report is correct after a pass
    that raised too: such a pass reports "closed", and the port refuses.

    A pass and ``stop()`` hold one lock. So ``stop()`` gets the server that the
    port has at that time, and no pass opens the port after it.
    """

    def __init__(
        self, gate: PortGate, first: _ProviderHTTPServer, new_server: Callable[[], _ProviderHTTPServer]
    ) -> None:
        self.gate = gate
        # ``SimulatorServer.start()`` bound the first server, so a port that
        # cannot bind fails the start. The first pass starts its serve loop.
        self._server: _ProviderHTTPServer | None = first
        self._new_server = new_server
        self._wake = threading.Event()
        self._lock = threading.Lock()
        self._stopped = False
        self.thread = threading.Thread(target=self._run, daemon=True, name=f"port-{gate.endpoint.port}")

    def _run(self) -> None:
        port = self.gate.endpoint.port
        self.gate.attach(self._wake.set)
        last_error = ""
        while True:
            # The ask counter is read BEFORE the scenario. See PortGate.begin_pass.
            seen = self.gate.begin_pass()
            with self._lock:
                if self._stopped:
                    return
                try:
                    if self.gate.wants_closed():
                        if self._server is not None:
                            self._server.close_port()
                            self._server = None
                            _log.info("provider port %s closed by scenario", port)
                    else:
                        if self._server is not None and self._server.closed_by_scenario:
                            # An earlier ``close_port()`` raised before its
                            # end. A second call finishes the close, and a new
                            # server opens the port.
                            self._server.close_port()
                            self._server = None
                        if self._server is None:
                            self._server = self._new_server()
                            _log.info("provider port %s bound again", port)
                        if not self._server.serve_started:
                            try:
                                self._server.serve()
                            except Exception:
                                # No serve loop runs for this server, and a
                                # bound socket accepts connections that nothing
                                # answers. Without the socket the report
                                # "closed" is correct. The next pass binds a new
                                # server. The loop drops the server first: an
                                # error of the close then leaves no server in a
                                # half state.
                                unserved, self._server = self._server, None
                                unserved.server_close()
                                raise
                    last_error = ""
                except Exception as exc:
                    # The next pass tries again. The report below is correct
                    # meanwhile, so a caller that waits for the port gets an
                    # error and not a wrong "ok". The loop logs each new text
                    # one time, and not one time for each pass.
                    if str(exc) != last_error:
                        last_error = str(exc)
                        _log.warning("provider port %s could not change its state: %s", port, exc)
                server = self._server
                is_open = server is not None and server.serve_started and not server.closed_by_scenario
            self.gate.end_pass(seen, is_open=is_open)
            self._wake.wait(timeout=_HTTP_PORT_POLL_S)
            self._wake.clear()

    def stop(self) -> None:
        """Stop the loop and the server that the port has. The port does not open again."""
        with self._lock:
            self._stopped = True
            server, self._server = self._server, None
        self._wake.set()  # the loop thread reads the flag and ends
        if server is None:
            return
        if server.serve_started:
            server.shutdown()
        server.server_close()


# ── Scenario TTL sweep ────────────────────────────────────────────────────────


def _scenario_ttl_sweep(control: ControlApi, ttl_s: int, interval_s: float = 120.0) -> None:
    """Background daemon: revert any provider whose scenario hasn't been
    written to in > ttl_s seconds back to defaults. Prevents stale state
    (e.g. a leftover mode=hang from a prior test session) from surviving into
    the next session. Only non-default state is reverted — providers already
    in mode='success' are skipped."""
    while True:
        time.sleep(interval_s)
        _revert_stale_scenarios(control, ttl_s, time.time())


def _revert_stale_scenarios(control: ControlApi, ttl_s: int, now: float) -> None:
    """One pass of the sweep above, with the clock handed in.

    Split out so a test can run the pass the daemon runs without waiting out
    the interval, and can say what time it is instead of sleeping until then.

    A reverted ``mode="port_closed"`` has reopened its port when this returns.
    The pass is a control write like ``POST /reset``, one pool at a time: it
    holds the lock of a pool while it reverts the providers of that pool and
    waits for their ports, and a control call on another pool does not wait for
    it. /ready takes the same locks, so it never reads a port between the revert
    and the listener returning.
    """
    for pool in sorted(control.registry.pools.values(), key=lambda held: held.name):
        with control.port_locks.of([pool.name]):
            reverted = []
            for provider in pool.providers.values():
                age = now - provider.scenario.last_write_at
                if age <= ttl_s:
                    continue
                if provider.scenario.snapshot().get("mode") == "success":
                    continue
                provider.scenario.reset()
                reverted.append(provider)
                _log.info(f"[ttl-sweep] reverted provider {provider.key} (idle {age:.0f}s > {ttl_s}s TTL)")
            err = control.settle_ports_of(reverted)
        if err:
            _log.warning(f"[ttl-sweep] {err}")


# ── Bootstrap ─────────────────────────────────────────────────────────────────

_HTTP_ADAPTERS: dict = {
    ("jsonrpc", "http"): (_JsonRpcHttpHandler, JsonRpcListener),
    ("jsonrpc", "ws"): (_WsHandler, JsonRpcWsListener),
    ("rest", "http"): (_RestHttpHandler, RestListener),
    ("tendermintrpc", "http"): (_TendermintHttpHandler, TendermintListener),
    ("graphql", "http"): (_GraphQLHttpHandler, GraphQLListener),
}


class SimulatorServer:
    """The whole simulator as one object: registry + one bound socket per
    endpoint + the control API. ``start()`` binds and serves on daemon
    threads. ``stop()`` shuts the HTTP servers down, and it closes the socket
    of each ``http`` port and each ``ws`` port. The gRPC loops and the TTL
    sweep are daemon threads that die with the process. The loop of a provider
    port (gRPC, ``http`` or ``ws``) closes its own port while a scenario sets
    ``mode="port_closed"`` on it; that is a fault a test asked for, not a
    shutdown.

    Tests construct this directly (with ``host="127.0.0.1"`` and the TTL sweep
    disabled) to run the real server in-process on the real ports.
    """

    def __init__(
        self,
        host: str = "0.0.0.0",
        control_port: int = CONTROL_PORT,
        scenario_ttl_s: "int | None" = None,
        cache_ports: "dict[str, int] | None" = None,
        resp_control_port: int = RESP_CONTROL_PORT,
        resp_proxy_ports: "dict[str, int] | None" = None,
        resp_store: "tuple[str, int] | None" = None,
    ) -> None:
        self.host = host
        self.control_port = control_port
        self.registry = build_registry()
        self.subscriptions = _WireSubscriptions(self.registry)
        # One cache-sim per configured port. Built here rather than on first
        # use so an unknown name on the control port is a 404 that lists what
        # exists, instead of quietly creating a cache nothing serves.
        self.caches = CacheSimRegistry()
        # Overridable for the same reason control_port is: a second server in
        # one process needs its own ports, and {} runs the simulator with no
        # cache-sim at all.
        self.cache_ports = dict(CACHE_SIM_PORTS if cache_ports is None else cache_ports)
        for cache_name in self.cache_ports:
            self.caches.get_or_create(cache_name)
        # One proxy per RESP store, each with a reader pointed at the same place.
        # Overridable for the same reason the cache ports are: a second server in
        # one process needs its own ports, and {} runs the simulator with no RESP
        # proxy at all.
        self.resp_control_port = resp_control_port
        self.resp_proxy_ports = dict(RESP_PROXY_PORTS if resp_proxy_ports is None else resp_proxy_ports)
        self.resp_store = resp_store if resp_store is not None else (RESP_STORE_HOST, RESP_STORE_PORT)
        # One target, applied to every proxy name. With more than one name that
        # is wrong rather than incomplete: two names would each get a proxy and a
        # reader, ?store= would appear to choose between them, and both would
        # reach the same store. A test would then believe it had read one store
        # and cut off the other. Refused here rather than left to be discovered,
        # because the failure produces no error of its own.
        if len(self.resp_proxy_ports) > 1:
            raise ValueError(
                f"resp_proxy_ports names {sorted(self.resp_proxy_ports)} but there is one "
                f"target, {self.resp_store[0]}:{self.resp_store[1]}. Every name would reach "
                f"the same store while ?store= implied otherwise. Give each store its own "
                f"target before running more than one."
            )
        self.resp_control = RespControlApi()
        for store_name in self.resp_proxy_ports:
            self.resp_control.register(
                store_name,
                self.resp_store[0],
                self.resp_store[1],
                username=RESP_STORE_USERNAME,
                password=RESP_STORE_PASSWORD,
                db=RESP_STORE_DB,
            )
        self.extra_ready_ports = frozenset(self.resp_proxy_ports.values()) | (
            {self.resp_control_port} if self.resp_proxy_ports else frozenset()
        )
        # Built after the RESP half, because a reset has to be able to put the
        # proxies' gates back and therefore needs the registry that holds them.
        self.control = ControlApi(
            self.registry, self.subscriptions, self.caches, self.cache_ports, self.resp_control.proxies
        )
        if scenario_ttl_s is None:
            scenario_ttl_s = int(os.environ.get("SIM_SCENARIO_TTL_SECONDS", "900"))
        self.scenario_ttl_s = scenario_ttl_s
        self.grpc_enabled = False
        self.cache_sims_enabled = False
        # The RESP proxies are raw TCP rather than HTTP, so this list carries two
        # server types. Both answer shutdown(), which is all stop() asks of them.
        # The server of an http port or of a ws port is not in this list: the
        # loop of the port owns it.
        self._servers: list[socketserver.BaseServer] = []
        self._threads: list[threading.Thread] = []
        # One loop for each http port and each ws port. A port that opens again
        # gets a new server object, so stop() reaches the server of a port
        # through its loop.
        self._port_loops: list[_HttpPortLoop] = []

    def _provider_server_factory(self, port: int, handler_cls, listener: Listener) -> Callable[[], _ProviderHTTPServer]:
        """A call that binds a new server of one provider port.

        Each server of one port gets the same listener object. So a port that
        opened again serves the same provider, and a ``ws`` port keeps the one
        subscription registry of the simulator.

        The call holds the host, and not the simulator. The loop of the port
        keeps the call, so a call that holds the simulator makes a reference
        cycle. A simulator that stopped, and that no name holds, then keeps the
        socket of its control port until the cycle collector runs.
        """
        host = self.host

        def new_server() -> _ProviderHTTPServer:
            srv = _ProviderHTTPServer((host, port), handler_cls)
            srv.listener = listener
            return srv

        return new_server

    def start(self) -> None:
        grpc_endpoints = []
        probe_host = "127.0.0.1" if self.host == "0.0.0.0" else self.host
        for provider in self.registry.all_providers():
            for endpoint in provider.endpoints:
                if endpoint.interface == "grpc":
                    grpc_endpoints.append((provider, endpoint))
                    continue
                handler_cls, listener_cls = _HTTP_ADAPTERS[(endpoint.interface, endpoint.transport)]
                if listener_cls is JsonRpcWsListener:
                    # Each ws listener gets the one subscription registry of the simulator.
                    listener = JsonRpcWsListener(provider, endpoint, self.subscriptions)
                else:
                    listener = listener_cls(provider, endpoint)
                # The first server binds here, so a port that cannot bind fails
                # the start.
                new_server = self._provider_server_factory(endpoint.port, handler_cls, listener)
                first = new_server()
                # One gate for each http port and each ws port. The loop that
                # closes the port and the control API that waits for the port
                # share the gate. These gates need no grpcio.
                gate = PortGate(provider, endpoint, probe_host)
                self.control.port_gates[endpoint.port] = gate
                self._port_loops.append(_HttpPortLoop(gate, first, new_server))

        ctrl = _SimThreadingHTTPServer((self.host, self.control_port), _ControlHandler)
        ctrl.control = self.control
        ctrl.registry = self.registry
        ctrl.extra_ready_ports = self.extra_ready_ports
        self._servers.append(ctrl)

        # The RESP proxies and their control listener. Plain sockets, so unlike
        # the cache-sims they need no optional dependency and are always on.
        for store_name, proxy_port in self.resp_proxy_ports.items():
            proxy = self.resp_control.proxies.get(store_name)
            if proxy is None:  # pragma: no cover - register() ran for every name
                continue
            proxy_srv = _RespProxyServer((self.host, proxy_port), _RespProxyHandler)
            proxy_srv.proxy = proxy
            self._servers.append(proxy_srv)

        if self.resp_proxy_ports:
            resp_ctrl = _RespControlServer((self.host, self.resp_control_port), _RespControlHandler)
            resp_ctrl.resp_control = self.resp_control
            self._servers.append(resp_ctrl)

        self._threads = [threading.Thread(target=srv.serve_forever, daemon=True) for srv in self._servers]
        self._threads.extend(loop.thread for loop in self._port_loops)

        # gRPC endpoints — optional dependency: a missing grpcio downgrades
        # them to a warning instead of killing the HTTP-only simulator.
        if grpc_endpoints:
            try:
                from provider_simulator.listeners.grpc import GrpcListener

                for provider, endpoint in grpc_endpoints:
                    # One gate per gRPC port, shared by the serve loop that
                    # closes the port and the control API that waits for it.
                    # This code registers the gate of a gRPC port only here,
                    # after the grpcio import worked. A port with no gate is a
                    # port that nothing can close, so the control API refuses
                    # mode="port_closed" for it.
                    gate = PortGate(provider, endpoint, probe_host)
                    self.control.port_gates[endpoint.port] = gate
                    self._threads.append(
                        threading.Thread(
                            target=_run_grpc_in_thread,
                            args=(GrpcListener(provider, endpoint), endpoint.port, self.host, gate),
                            daemon=True,
                            name=f"grpc-{provider.key}",
                        )
                    )
                self.grpc_enabled = True
            except ImportError as exc:
                _log.warning(f"  gRPC listeners DISABLED — grpcio import failed: {exc}")

        # Cache-sims speak gRPC too, and share grpcio's optional-dependency
        # treatment: without it the HTTP simulator still runs and only the
        # secondary-cache tier is unavailable.
        if self.cache_ports:
            try:
                from provider_simulator.listeners.cache_grpc import run_in_thread

                for cache_name, cache_port in self.cache_ports.items():
                    self._threads.append(
                        threading.Thread(
                            target=run_in_thread,
                            args=(self.caches.get_or_create(cache_name), cache_port, self.host),
                            daemon=True,
                            name=f"cache-sim-{cache_name}",
                        )
                    )
                self.cache_sims_enabled = True
            except ImportError as exc:
                _log.warning(f"  cache-sims DISABLED — grpcio import failed: {exc}")

        if self.scenario_ttl_s > 0:
            self._threads.append(
                threading.Thread(
                    target=_scenario_ttl_sweep,
                    args=(self.control, self.scenario_ttl_s),
                    daemon=True,
                    name="scenario-ttl-sweep",
                )
            )

        for thread in self._threads:
            thread.start()

    def stop(self) -> None:
        # shutdown() waits for each serve_forever loop to notice the flag
        # (up to its 0.5s poll interval) — run them concurrently so stopping
        # ~40 listeners takes one poll interval, not the sum of them.
        stoppers = [threading.Thread(target=srv.shutdown) for srv in self._servers]
        # The loop of a port stops the server that the port has at this time.
        # That server is a new object after the port closed and opened again.
        stoppers.extend(threading.Thread(target=loop.stop) for loop in self._port_loops)
        for stopper in stoppers:
            stopper.start()
        for stopper in stoppers:
            stopper.join()

    def wait_ready(self, timeout_s: float = 10.0) -> None:
        """Block until every registry port accepts a TCP connection (or raise),
        except a port a scenario closes (``mode="port_closed"``), which /ready
        leaves out too. Callers that race the bind (tests, scripted boots) use
        this instead of a sleep."""
        deadline = time.monotonic() + timeout_s
        pending = set(self.registry.ports()) | set(self.extra_ready_ports)
        probe_host = "127.0.0.1" if self.host == "0.0.0.0" else self.host
        while pending:
            # A port closed on purpose is not expected to accept, so it is not
            # waited for.
            pending -= set(self.control.ports_closed_by_scenario())
            for port in sorted(pending):
                probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                probe.settimeout(0.2)
                try:
                    if probe.connect_ex((probe_host, port)) == 0:
                        pending.discard(port)
                finally:
                    probe.close()
            if pending and time.monotonic() > deadline:
                raise TimeoutError(f"listeners not ready after {timeout_s}s: {sorted(pending)}")


def _log_topology(registry: Registry, control_port: int) -> None:
    _log.info("Provider simulator started")
    for pool in registry.pools.values():
        for provider in pool.providers.values():
            endpoints = ", ".join(f"{ep.interface}/{ep.transport} :{ep.port}" for ep in provider.endpoints)
            _log.info(f"  {provider.key:<20} ({pool.chain:<6}) → {endpoints}")
    _log.info(f"  control API  → :{control_port}")
    _log.info("  GET /stats   → call counts per provider")
    _log.info("  GET /history → ordered call log (who was tried first)")


def main():
    """Start the simulator and block until interrupted."""
    # format="%(message)s" keeps output identical to a bare print() — the
    # simulator's stdout is scraped in its bare-text shape by tests and
    # `kubectl logs`.
    logging.basicConfig(level=os.environ.get("SIM_LOG_LEVEL", "INFO"), format="%(message)s")

    server = SimulatorServer()
    server.start()
    if server.scenario_ttl_s > 0:
        _log.info(
            f"[ttl-sweep] started — scenario TTL = {server.scenario_ttl_s}s "
            f"(set SIM_SCENARIO_TTL_SECONDS=0 to disable)"
        )
    _log_topology(server.registry, server.control_port)

    try:
        for thread in server._threads:
            thread.join()
    except KeyboardInterrupt:
        server.stop()


# Entry point lives in run.py — see the docstring there. server.py is a library
# module; running it directly would load it twice (as __main__ and as `server`)
# and split module-level state across the two copies.
