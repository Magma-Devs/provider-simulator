"""REST listener — Cosmos REST over HTTP.

REST carries the request in the URL (verb + path), not a JSON-RPC body, so
``parse_request`` matches the path against the compiled route table and peels off
``{var}`` path params. LavaChain builds the bare REST body (no JSON-RPC
envelope). A rate_limit / error fault is a small ``{"code", "message"}`` object,
not an envelope, and an unmatched path is a 404 recorded in history as
``not_found`` — both matching the flat RestHandler.

HEAD has no route of its own. HTTP defines a HEAD response as the GET response
with the body dropped — same status, same headers, same faults — so a HEAD is
matched against the GET route table and the plan it returns carries
``suppress_body``. History still records the verb the caller actually sent.
"""

import json
import re
import threading
from urllib.parse import quote, unquote, urlsplit

from provider_simulator import fault_policy
from provider_simulator.domain.scenario import OFF_SITE_HOST, SUBDOMAIN_LABEL
from provider_simulator.listeners.base import Listener, RawRequest, ServeResult
from stubs_rest import REST_METHOD_DEFAULTS


def _compile_route(template: str) -> "re.Pattern[str]":
    """Compile ``/.../blocks/{height}`` into an anchored regex with named groups.

    A trailing slash is optional. ``/blocks/latest`` and ``/blocks/latest/`` are
    the same resource, and the smart-router treats them that way when it matches
    a request against a spec api -- it resolves either form to the same api and
    forwards the path as the caller sent it. Anchoring on ``$`` alone made the
    slashed form miss every route here and answer 404, so a router that had
    matched correctly still looked broken from the outside.

    ``/?`` and not ``/*``: one optional slash, never two. A parametrised segment
    is ``[^/]+``, which needs at least one character, so ``/blocks/`` still fails
    to match ``/blocks/{height}`` rather than matching it with an empty height.
    """
    pattern = re.sub(r"\{([^}/]+)\}", lambda m: rf"(?P<{m.group(1)}>[^/]+)", template)
    return re.compile(rf"^{pattern}/?$")


# Compiled once: (verb_upper, regex, template) for every known REST route.
_REST_ROUTES = [(verb.upper(), _compile_route(template), template) for (verb, template) in REST_METHOD_DEFAULTS]

# Verbs served by another verb's routes. HEAD asks for a GET's status and
# headers without its body, so it is looked up under GET: every GET path gets
# HEAD for free, and a path with no GET route (a POST-only endpoint such as
# simulate or the broadcast, or anything uncatalogued) still answers 404 to a HEAD.
_ROUTE_VERB = {"HEAD": "GET"}

_ID_LOCK = threading.Lock()
_ID = 0


def _next_request_id() -> int:
    """Sim-side monotonic id used when the caller sends no request id, so every
    REST call still gets a stable /history correlation."""
    global _ID
    with _ID_LOCK:
        _ID += 1
        return _ID


# Where a REST caller puts the request id. The query parameter comes first: the
# smart-router passes a query string on to the provider, and it passes a header
# only when the chain spec declares that header.
_REQUEST_ID_PARAM = "request_id"
_REQUEST_ID_HEADER = "x-request-id"


def _caller_request_id(request: RawRequest) -> str | None:
    """The request id that the caller chose, or None when it sent none.

    The query parameter ``request_id`` wins over the header ``X-Request-Id``.
    The header name is matched in any letter case, because a header name has no
    letter case in HTTP. An empty value is no id.
    """
    value = (request.query or {}).get(_REQUEST_ID_PARAM)
    if isinstance(value, (list, tuple)):
        # parse_qs puts each value in a list. The first value counts.
        value = value[0] if value else None
    if value:
        return str(value)
    for name, header_value in (request.headers or {}).items():
        if name.lower() == _REQUEST_ID_HEADER and header_value:
            return str(header_value)
    return None


# The path a redirect of this listener sends the client to:
# /__sim_redirect/<hop>/<request id>/<route verb>/<the path of the request>. The
# listener reads the hop, the request id and the verb of the route back from a
# followed hop, and serves the path after them as the request it repeats, under
# that route. The request id keeps a hop on the history rows of the request: a
# Location carries no query, where a caller may have put the id, so a query that a
# followed hop carries is one the client added itself. The route verb keeps a hop
# on its route when the client changes the verb: a 301, 302 or 303 makes an HTTP
# client send a POST again as a GET, and a POST-only route has no GET template.
#
# The listener reads such a path whatever its scenario, and not only under a
# redirect: the ``port`` of a redirect sends the hop to another provider, which has
# no redirect of its own, and a test can clear the redirect between two hops.
_REDIRECT_MARK = "/__sim_redirect/"


def _request_id_token(request_id: object) -> str:
    """The request id as one path segment: ``i`` and the number for the id that
    the simulator chose, ``s`` and the escaped text for the id of a caller, so the
    hop reads back the same type and value."""
    if isinstance(request_id, int) and not isinstance(request_id, bool):
        return f"i{request_id}"
    return "s" + quote(str(request_id), safe="")


def _request_id_of_token(token: str) -> "int | str | None":
    if token.startswith("i") and token[1:].isdigit():
        return int(token[1:])
    if token.startswith("s") and len(token) > 1:
        return unquote(token[1:])
    return None


def _split_redirect_mark(path: str) -> "tuple[int | None, int | str | None, str | None, str]":
    """``(hop, request id, route verb, path)`` of a path that a redirect of this
    listener sent the client to, or ``(None, None, None, path)`` for any other
    path."""
    if not path.startswith(_REDIRECT_MARK):
        return None, None, None, path
    hop_text, _, rest = path[len(_REDIRECT_MARK) :].partition("/")
    token, _, rest = rest.partition("/")
    verb, _, rest = rest.partition("/")
    if not hop_text.isdigit() or not verb.isalpha() or not verb.isupper():
        return None, None, None, path
    return int(hop_text), _request_id_of_token(token), verb, "/" + rest


def _host_and_port(request: RawRequest, default_port: int) -> "tuple[str, int | None]":
    """The host name and the port that the client sent the request to, from its
    ``Host`` header. A ``Host`` with no port names none: the client used the
    default port of its scheme, as a router that reaches a provider through the
    Gateway does, so the Location names none either. A request with no ``Host``
    header (HTTP/1.0) gets ``localhost`` and the port of the endpoint."""
    host = next((value for name, value in (request.headers or {}).items() if name.lower() == "host"), "")
    if not host:
        return "localhost", default_port
    parts = urlsplit(f"//{host}")
    hostname = parts.hostname or "localhost"
    if ":" in hostname:
        hostname = f"[{hostname}]"  # an IPv6 address
    try:
        port = parts.port
    except ValueError:
        port = default_port
    return hostname, port


def redirect_location(
    redirect: dict,
    request: RawRequest,
    path: str,
    request_id: object,
    next_hop: int,
    port: int,
    route_verb: str = "GET",
) -> str:
    """The ``Location`` of a redirect, for the request that arrived at ``port``.

    ``same_host`` keeps the host name and the port that the client used, over
    http, and names no port when the ``Host`` of the request named none.
    ``subdomain`` puts ``redirect.`` in front of that host name, and
    ``https`` keeps the host name and the port and asks for https: the listener
    speaks plain HTTP, so a client that follows it opens a TLS connection that the
    socket adapter records as a ``tls_handshake`` row and closes. ``off_site``
    points to ``off-site.invalid``, a name that never resolves. ``port`` in the
    setting replaces the port, for the first three. The path is the redirect
    mark, the hop, the request id, the verb of the route and the path of the
    request, with no query.
    """
    hostname, own_port = _host_and_port(request, port)
    to = redirect["to"]
    target_port = redirect.get("port") or own_port
    scheme = "https" if to == "https" else "http"
    if to == "off_site":
        netloc = OFF_SITE_HOST
    else:
        host = f"{SUBDOMAIN_LABEL}.{hostname}" if to == "subdomain" else hostname
        netloc = host if target_port is None else f"{host}:{target_port}"
    return f"{scheme}://{netloc}{_REDIRECT_MARK}{next_hop}/{_request_id_token(request_id)}/{route_verb}{path}"


def allowed_verbs(path: str) -> list[str]:
    """The HTTP verbs registered for ``path`` (for the OPTIONS response's
    ``Allow`` header). Empty when no route template matches."""
    verbs: list[str] = []
    for route_verb, regex, _template in _REST_ROUTES:
        if regex.match(path) and route_verb not in verbs:
            verbs.append(route_verb)
    return verbs


class RestListener(Listener):
    def serve(self, request: RawRequest, entry: dict | None = None) -> ServeResult:
        result = super().serve(request, entry=entry)
        # A HEAD pays for everything a GET pays for — the fault ladder, the
        # latency, the history row, the Content-Length — and then withholds the
        # bytes. Saying so on the plan keeps the socket adapter free of its own
        # notion of what HEAD means.
        if request.verb.upper() == "HEAD" and result.action == "respond":
            result.suppress_body = True
        return result

    def parse_request(self, request: RawRequest) -> dict:
        verb = request.verb.upper()
        # A followed hop of a redirect is served as the request it repeats: its
        # path, its request id and the verb of its route come from the path the
        # redirect named, so a POST that the client sends again as a GET (after
        # a 301, 302 or 303) is still served by its POST route.
        hop, hop_request_id, hop_route_verb, path = _split_redirect_mark(request.path)
        route_verb = hop_route_verb or _ROUTE_VERB.get(verb, verb)
        req_id = hop_request_id or _caller_request_id(request) or _next_request_id()

        template = None
        path_params: dict = {}
        for known_verb, regex, tmpl in _REST_ROUTES:
            if known_verb != route_verb:
                continue
            match = regex.match(path)
            if match is not None:
                template, path_params = tmpl, match.groupdict()
                break

        body = None
        if request.body:
            try:
                body = json.loads(request.body)
            except (ValueError, TypeError):
                body = None

        return {
            # ``verb`` is what the caller sent (history and the 404 body report
            # it); ``route_verb`` is the verb the route table was searched
            # under, which is what selects the stub and any per-route override.
            # They differ for HEAD, and for a followed hop whose client changed
            # the verb (the route verb comes from the redirect's path).
            "verb": verb,
            "route_verb": route_verb,
            "template": template,
            "path": path,
            "path_params": path_params,
            "query": request.query,
            "body": body,
            "request_id": req_id,
            "redirect_hop": hop,
        }

    def build_fault(self, verdict: fault_policy.Verdict, request: dict) -> ServeResult:
        if verdict.kind == "hang":
            return ServeResult(action="hang")
        if verdict.kind == "drop":
            return ServeResult(action="drop", drop_at=verdict.drop_at)
        # rate_limit / error — bare REST error object, no JSON-RPC envelope.
        return ServeResult(
            action="respond",
            status=verdict.status,
            body={"code": verdict.error_code, "message": verdict.error_message},
        )

    def build_success(self, status: int, body: object) -> ServeResult:
        return ServeResult(action="respond", status=status, body=body)

    def redirect_hop(self, parsed: dict) -> "int | None":
        return parsed.get("redirect_hop")

    def redirect_mark(self, request: RawRequest) -> "tuple[int, int | str | None] | None":
        hop, request_id, _verb, _path = _split_redirect_mark(request.path)
        return None if hop is None else (hop, request_id)

    def build_redirect(self, parsed: dict, redirect: dict, request: RawRequest, next_hop: int) -> ServeResult:
        location = redirect_location(
            redirect,
            request,
            parsed.get("path", "/"),
            parsed.get("request_id"),
            next_hop,
            self.endpoint.port,
            route_verb=parsed.get("route_verb") or parsed.get("verb") or "GET",
        )
        return ServeResult(
            action="respond",
            status=redirect["status"],
            body={"code": redirect["status"], "message": "redirect", "location": location},
            reply_headers={"Location": location},
        )

    def method_key(self, request: dict) -> object:
        # REST per-method fault overrides are keyed by the matched route:
        # the (verb, template) pair. Unmatched paths have no template and
        # therefore no override. A HEAD keys off the GET route it borrowed, so
        # a fault set on a GET path is felt by a HEAD to the same path.
        template = request.get("template")
        route_verb = request.get("route_verb") or request.get("verb")
        return (route_verb, template) if template else None

    def success_label(self, status: int, body: object, request: dict | None = None) -> str:
        # A 404 for a path that the simulator does not serve has no route
        # template, and reads ``not_found``. Any other reply outside 2xx, such as
        # a refusal that a test staged on a known route, reads ``error``.
        if status == 404 and not (request or {}).get("template"):
            return "not_found"
        if not 200 <= status < 300:
            return "error"
        return super().success_label(status, body, request)

    def body_for_history(self, request: RawRequest) -> bytes | None:
        # GET and HEAD carry no body. Every other verb records the bytes that
        # arrived, an empty body included, so a reader can tell a POST that sent
        # nothing from a request that cannot send a body.
        if request.verb.upper() in ("GET", "HEAD"):
            return None
        return request.body or b""

    def request_method(self, request: dict) -> str:
        template = request.get("template")
        return f"{request.get('verb', '*')} {template if template else request.get('path', '')}"

    def request_id(self, request: dict):
        return request.get("request_id")

    def response_id(self, body: object):
        return None  # REST bodies carry no id
