"""Control API — the port-19000 surface, keyed by ``pool:pid``.

Each route is a method that takes a parsed request (a dict body or a flat query
dict) and returns ``(http_status, response_dict)``. The HTTP serving of these
(an http.server handler on the control port) is the socket adapter's job at
cut-over; keeping the routes as pure methods over the Registry makes them
unit-testable without a socket.

Clean cut (no translator): provider keys are ``"pool:pid"`` only. An old-format
key (a bare pid, or a block carrying ``chain_family``) gets a 400 that names the
new format — a stale client fails loudly, never silently.
"""

import importlib.util
import json
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import fields

from provider_simulator import fault_policy
from provider_simulator.build_info import build_info
from provider_simulator.cache_sim import DEFAULT_MODE as DEFAULT_CACHE_MODE
from provider_simulator.cache_sim import CacheEntry, CacheSimRegistry, UnknownMode
from provider_simulator.chains import CHAINS, Chain
from provider_simulator.chains.base import reported_head
from provider_simulator.domain.call_log import decode_row_headers
from provider_simulator.domain.endpoint import INTERFACES, TRANSPORTS
from provider_simulator.domain.registry import Registry
from provider_simulator.domain.router_headers import ROUTER_HEADER_FAMILIES
from provider_simulator.listeners.ws import WsSubscriptions
from provider_simulator.port_gate import PortGate
from provider_simulator.resp_proxy import RespProxyRegistry

_MODES = {"success", "error", "rate_limit", "down", "hang", "drop_connection", "port_closed", "http2_slow_down"}
# A per-method override may not name "error" (error_stub and error say what the
# error is) or "port_closed" (a port is closed for the whole provider).
_PER_METHOD_MODES = _MODES - {"error", "port_closed", "http2_slow_down"}
# How long a call that closes or reopens a provider port waits for the port to
# change before it answers with an error instead of a 200.
_PORT_SETTLE_S = 5.0
# What a port that did not reach its state is not, by the value of PortGate.wanted().
_PORT_STATE_TEXT = {True: "accepting connections", False: "closed"}
# What "port_closed" cannot be combined with: the fields that act on one request,
# or on the reply to it, at an endpoint the block targets. Each is read only
# while such a request is being served (fault_policy.resolve_mode and ladder,
# Listener.serve), and a closed port serves none.
#   field -> (the value that means "not set", what the field does)
_NEEDS_A_REQUEST = {
    "fail_first_n": (0, "counts the requests that arrive"),
    "error_probability": (0.0, "is rolled once for each request that arrives"),
    "latency_ms": (0, "delays the reply to a request"),
    "corruption_mode": (None, "breaks the body of a reply"),
    "pause_at": (None, "holds a reply part way through"),
}
_CORRUPTION_MODES = {
    "truncated",
    "missing_field",
    "invalid_json",
    "empty_response",
    "wrong_type",
    "null_body",  # the whole wire body becomes the literal ``null``
    "invalid_proto",  # gRPC-only wire corruption; other listeners never emit it
}
_DROP_AT = {"before_headers", "after_headers", "mid_body"}
# Where a reply may be HELD and then finished. The same vocabulary as
# _DROP_AT minus "before_headers", which latency_ms already expresses.
_PAUSE_AT = _DROP_AT - {"before_headers"}
_LOGS_LAG_MODES = {"empty", "partial"}
# Two calls with the same (request_id, method) within this window are one group.
_CORRELATION_WINDOW_S = 0.050

_ENUMS = {
    "mode": _MODES,
    "corruption_mode": _CORRUPTION_MODES,
    "drop_at": _DROP_AT,
    "pause_at": _PAUSE_AT,
    "then_mode": _MODES,
    "logs_lag_mode": _LOGS_LAG_MODES,
    "slow_down_style": {"rst_stream", "goaway"},
    "unknown_method_mode": {"null", "error"},
}


def _bad_number(field_name: str, value: object) -> str:
    """Range/type validation for the numeric scenario fields, so a typo'd
    payload fails with a 400 instead of silently mis-configuring a provider.
    bool is rejected explicitly — it subclasses int and would masquerade as
    a number."""
    if field_name == "error_probability":
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0.0 <= value <= 1.0:
            return f"error_probability must be a number in [0.0, 1.0], got {value!r}"
    if field_name == "ports":
        # The list's own shape is ScenarioConfig's to judge and its contents are
        # _ports_the_provider_does_not_serve's. Named here so a reader does not
        # add a third, contradictory rule.
        return ""
    if field_name == "blocks_behind":
        # Negative is allowed: the provider is then ahead of the chain head.
        if isinstance(value, bool) or not isinstance(value, int):
            return f"blocks_behind must be an integer, got {value!r}"
    if field_name in ("latency_ms", "pause_ms", "fail_first_n", "blocks"):
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            return f"{field_name} must be a non-negative integer, got {value!r}"
    if field_name == "per_second":
        if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0:
            return f"per_second must be a non-negative number, got {value!r}"
    return ""


def _ports_the_provider_does_not_serve(provider: object, scenario_updates: dict) -> str:
    """Refuse a ``ports`` filter naming an address this provider does not serve.

    ScenarioConfig checks the SHAPE of the list and cannot check its contents: it
    holds no endpoints. Here the provider is in hand, so a port it does not serve
    is caught, and this is the only place it can be.

    Why it is refused rather than ignored: a filter matching no endpoint means no
    fault applies, so the provider answers normally. A test that mistyped a port
    would read a healthy provider and conclude the router recovered, which is the
    wrong conclusion drawn from a correct-looking run. The message lists the ports
    the provider does serve, because the mistake is nearly always a port belonging
    to its neighbour.
    """
    ports = scenario_updates.get("ports")
    if not ports:
        return ""
    if not isinstance(ports, (list, tuple)):
        # Shape is ScenarioConfig's to judge, and it runs a few lines below this,
        # inside the try/except that turns a ValueError into a 400. So DEFER —
        # returning "" here is not "this is fine", it is "not my question".
        #
        # Iterating it instead was a real bug and a REGRESSION. A bare int raised
        # TypeError from the comprehension below, which is not a ValueError, so
        # the try/except never saw it: it escaped do_POST and the client's
        # connection was dropped with no answer at all. That is precisely the
        # failure PR #125 measured and fixed for the transports rule, and the
        # comment further down this function's caller describes it. A string was
        # worse than a crash — iterable, so "18545" became ['1','8','5','4','5']
        # and the refusal named five single-character ports.
        return ""
    served = [ep.port for ep in provider.endpoints]  # type: ignore[attr-defined]
    unknown = [p for p in ports if p not in served]
    if unknown:
        return (
            f"ports {unknown} are not served by this provider; it serves {sorted(served)}. "
            "A filter that matches no endpoint applies no fault, so the provider would "
            "answer normally and the request would look like it had worked"
        )
    return ""


def _a_pause_no_named_port_can_serve(provider: object, scenario_updates: dict) -> str:
    """Refuse a pause whose ``ports`` filter names no address that could serve it.

    ``ScenarioConfig._validate_pause`` already refuses a pause paired with
    ``transports`` that lacks "http", because only the HTTP write path performs
    one. It cannot make the same check for ``ports``: a port's transport is a fact
    about the provider, and that class holds no endpoints.

    So the same intent had two spellings and opposite answers. Measured on
    eth-sim:1, whose ws endpoint is 18557:

        transports=["ws"]  + pause_at=mid_body  ->  400 refused
        ports=[18557]      + pause_at=mid_body  ->  200 accepted, and inert

    The accepted one stored a pause on an endpoint with no pause branch at all.
    That is the outcome scenario.py names as the worst of the three, and for the
    reason it gives: a paused reply is a CORRECT reply, so a test whose pause
    never armed reads a fast valid answer and concludes the router was fast.

    Both fields are read EFFECTIVELY, merged over what is already stored, because
    a POST merges rather than replaces — a pause armed in one call and a ports
    filter set in the next would otherwise slip past a check that only looked at
    one request.
    """
    stored = provider.scenario.snapshot()  # type: ignore[attr-defined]
    pause_at = scenario_updates.get("pause_at", stored.get("pause_at"))
    ports = scenario_updates.get("ports", stored.get("ports"))
    if not pause_at or not ports or not isinstance(ports, (list, tuple)):
        return ""
    http_ports = {ep.port for ep in provider.endpoints if ep.transport == "http"}  # type: ignore[attr-defined]
    if not http_ports & set(ports):
        return (
            f"pause_at={pause_at!r} cannot apply with ports={list(ports)!r}: a pause is "
            f"performed only on the HTTP write path, and none of those ports is an http "
            f"endpoint of this provider. Its http ports are {sorted(http_ports)}"
        )
    return ""


def _endpoints_text(endpoints: list) -> str:
    """The endpoints of a provider as text, for a refusal that names what the provider serves."""
    return ", ".join(f"{ep.interface}/{ep.transport} :{ep.port}" for ep in endpoints)


def _a_filter_scenario_config_refuses(effective: dict) -> bool:
    """True when the ``transports`` or ``ports`` filter of ``effective`` is one that
    ScenarioConfig refuses: a value that is not a list, or an empty ports list.

    A rule that reads which endpoints a block targets DEFERS on such a filter, as
    ``_ports_the_provider_does_not_serve`` does: ScenarioConfig refuses it a few
    lines below the caller, with the reason that fits every mode.
    """
    for filter_name in ("transports", "ports"):
        value = effective.get(filter_name)
        if value is not None and not isinstance(value, (list, tuple)):
            return True
    return effective.get("ports") is not None and not effective["ports"]


# The transports whose adapter writes each chosen field. Every adapter writes the
# chosen headers: as headers on 'http' and 'ws', as header metadata on 'http2'.
# Only the gRPC adapter writes trailing metadata.
_WRITERS_OF_CHOSEN = {
    "reply_headers": (TRANSPORTS, "every endpoint writes them"),
    "reply_trailers": (("http2",), "only a gRPC endpoint ('http2') writes them"),
    "reply_status_details": (("http2",), "only a gRPC endpoint ('http2') writes them"),
    "reply_encoding": (("http",), "only an HTTP endpoint ('http') compresses a body"),
}


def _chosen_metadata_no_endpoint_can_send(provider: object, scenario_updates: dict, field_name: str) -> str:
    """Refuse chosen reply headers or trailers when the block targets no endpoint that writes them.

    ``ScenarioConfig`` refuses a ``transports`` filter that names no writer, and
    it cannot judge a ``ports`` filter, a ``transports`` filter that names a wire
    the provider does not serve, or a provider with no gRPC endpoint for
    trailers: it holds no endpoints. Here the provider is in hand. Without this
    rule the values would be stored, ``GET /scenario`` would echo them, and no
    reply would carry them: a test would read their absence as the router
    dropping them.

    Every field is read EFFECTIVELY, merged over what is already stored, for the
    reason ``_a_pause_no_named_port_can_serve`` gives: a POST merges, so values
    set in one call and a filter moved off their endpoints in the next would
    slip past a rule that read one request.
    """
    stored = provider.scenario.snapshot()  # type: ignore[attr-defined]
    effective = {**stored, **scenario_updates}
    chosen = effective.get(field_name)
    if not chosen or not isinstance(chosen, (dict, list, str)):
        # None, {} and [] send nothing. A value of another shape is
        # ScenarioConfig's to refuse, a few lines below the caller.
        return ""
    if _a_filter_scenario_config_refuses(effective):
        return ""
    writers, who = _WRITERS_OF_CHOSEN[field_name]
    endpoints = list(provider.endpoints)  # type: ignore[attr-defined]
    if any(ep.transport in writers and fault_policy.targets(effective, ep) for ep in endpoints):
        return ""
    return (
        f"{field_name} cannot apply: {who}, and with transports={effective.get('transports')!r} and "
        f"ports={effective.get('ports')!r} this block targets none (the provider serves "
        f"{_endpoints_text(endpoints)}). They would be stored and would reach no reply"
    )


# The modes under which no reply with a body goes out, so nothing could be
# compressed: ``down`` sends a bodiless 503, ``hang`` and ``port_closed`` send
# nothing, and ``drop_connection`` cuts the reply.
_MODES_WITH_NO_BODY_TO_COMPRESS = ("down", "hang", "drop_connection", "port_closed")


def _a_reply_encoding_that_cannot_apply(provider: object, scenario_updates: dict) -> str:
    """Refuse ``reply_encoding="gzip"`` beside a setting that would defeat it.

    Everything is read EFFECTIVELY, merged over what is already stored, for the
    reason ``_a_pause_no_named_port_can_serve`` gives: a POST merges by field,
    so gzip set in one call and the other setting in the next would slip past a
    rule that read one request. Three settings defeat it:

    - a mode that sends no body, when the mode after a ``fail_first_n`` window
      sends none either. The value would be stored, echoed, and reach no reply;
    - ``pause_at``. A held reply is one decision of this simulator, and the
      compressed bytes of a body held part way are not a case a test asked for;
    - a chosen ``Content-Encoding`` in ``reply_headers``. A chosen header
      replaces the simulator's own header of that name, so the gzip bytes would
      go out under another label.
    """
    stored = provider.scenario.snapshot()  # type: ignore[attr-defined]
    effective = {**stored, **scenario_updates}
    if effective.get("reply_encoding") != "gzip":
        return ""
    # The modes that the provider can be in: its mode, and the mode after a
    # fail_first_n window. gzip is refused only when none of them sends a body.
    # With one that does, the replies of that mode are compressed, and a reply
    # with no body names no coding.
    modes = [effective.get("mode")]
    if effective.get("fail_first_n"):
        modes.append(effective.get("then_mode"))
    if all(mode in _MODES_WITH_NO_BODY_TO_COMPRESS for mode in modes):
        return (
            f"reply_encoding='gzip' cannot apply with mode={modes[0]!r}"
            + (f" and then_mode={modes[1]!r}" if len(modes) > 1 else "")
            + ": no reply with a body would go out, so nothing would be compressed. Set "
            "reply_encoding back to null, or use a mode that answers"
        )
    if effective.get("pause_at"):
        return (
            f"reply_encoding='gzip' cannot apply with pause_at={effective['pause_at']!r}: a held reply "
            "is written in two parts, and this simulator sends a compressed body whole"
        )
    headers = effective.get("reply_headers")
    if isinstance(headers, dict) and any(str(name).lower() == "content-encoding" for name in headers):
        return (
            "reply_encoding='gzip' cannot apply with a chosen Content-Encoding in reply_headers: "
            "the simulator writes that header for the coding it applied, and the chosen one would replace it"
        )
    return ""


# The most bytes of trailing metadata that a status with details may carry: the
# details, the chosen trailers and the status text together. A gRPC library
# refuses a share of the calls whose metadata is above 8,192 bytes, and it
# counts the whole metadata, not the details alone. Measured with the Python
# gRPC client: 8,473 bytes failed 1 call of 20, and 10,260 bytes failed 9 of 30.
# The limit is half of that size, so a router's own metadata has room too.
_STATUS_METADATA_MAX_BYTES = 4096
# The bytes that one detail adds to the trailer beside its type name and its
# value: the tags and the lengths of one ``google.protobuf.Any`` in a list.
_BYTES_AROUND_ONE_DETAIL = 12
# The bytes that a gRPC library counts for one metadata entry beside its name and its value.
_BYTES_AROUND_ONE_TRAILER = 32


def _status_details_too_large_to_arrive(provider: object, scenario_updates: dict) -> str:
    """Refuse status details that a caller's gRPC library would drop for their size.

    Everything is read EFFECTIVELY, merged over what is already stored: the
    details, the chosen trailers and the status text can each come in another
    call, and they share one limit. Details that are too large reach no caller,
    or reach it in some calls only, and the call then ends with another status
    than the one the history row names.
    """
    stored = provider.scenario.snapshot()  # type: ignore[attr-defined]
    effective = {**stored, **scenario_updates}
    details = effective.get("reply_status_details")
    if not details or not isinstance(details, list):
        return ""
    size = _BYTES_AROUND_ONE_TRAILER  # the trailer grpc-status-details-bin itself
    for entry in details:
        if not isinstance(entry, dict):
            return ""  # ScenarioConfig refuses the shape, a few lines below the caller
        type_url, value = entry.get("type_url"), entry.get("value_base64", "")
        if not isinstance(type_url, str) or not isinstance(value, str):
            return ""
        # Three base64 characters of four are one byte each; padding makes the count a little high.
        size += len(type_url.encode("utf-8", "replace")) + len(value) * 3 // 4 + _BYTES_AROUND_ONE_DETAIL
    # The status text goes out two times: inside the details, and as grpc-message, where the
    # gRPC library writes each byte outside plain ASCII as three. So each byte counts four
    # times. The longest text that a call can get is counted: the one of the provider, or the
    # one of a per-method entry.
    size += 4 * max((len(text.encode("utf-8", "replace")) for text in _error_texts(effective)), default=0)
    trailers = effective.get("reply_trailers")
    if isinstance(trailers, dict):
        size += sum(len(str(name)) + len(str(value)) + _BYTES_AROUND_ONE_TRAILER for name, value in trailers.items())
    if size <= _STATUS_METADATA_MAX_BYTES:
        return ""
    return (
        f"reply_status_details cannot apply: the details, the reply_trailers and the status text "
        f"count as about {size} bytes of trailing metadata together, and the limit is "
        f"{_STATUS_METADATA_MAX_BYTES}. The error_message counts four times, whatever the mode, "
        "and each trailer counts 32 bytes beside its name and value. A gRPC library refuses calls "
        "whose metadata is too large, so the details would not reach every caller"
    )


def _error_texts(effective: dict) -> list:
    """Each ``error_message`` of a block that is text: the one of the provider and the one of each per-method entry."""
    texts = [effective.get("error_message")]
    responses = effective.get("responses")
    if isinstance(responses, dict):
        texts.extend(entry.get("error_message") for entry in responses.values() if isinstance(entry, dict))
    return [text for text in texts if isinstance(text, str)]


def _an_error_text_a_grpc_status_cannot_carry(provider: object, scenario_updates: dict) -> str:
    """Refuse an ``error_message`` that UTF-8 cannot hold, for a block that reaches a gRPC endpoint.

    On gRPC the text goes out as the text of the status and inside its details.
    A text with a lone surrogate cannot be written there, so the call would end
    with another status than the one the history row names. On an ``http``
    endpoint the same text is written as a JSON escape and arrives, so a block
    that reaches no gRPC endpoint is not refused. The text of the provider and
    the text of each per-method entry are read, stored and sent together.
    """
    stored = provider.scenario.snapshot()  # type: ignore[attr-defined]
    effective = {**stored, **scenario_updates}
    if _a_filter_scenario_config_refuses(effective):
        return ""
    endpoints = list(provider.endpoints)  # type: ignore[attr-defined]
    if not any(ep.transport == "http2" and fault_policy.targets(effective, ep) for ep in endpoints):
        return ""
    for text in _error_texts(effective):
        try:
            text.encode("utf-8")
        except UnicodeEncodeError:
            return (
                f"error_message must be text that UTF-8 can hold for a gRPC endpoint, got {text!r}: "
                "a gRPC status cannot carry it, so the call would end with another status"
            )
    return ""


def _a_slow_down_style_no_endpoint_reads(provider: object, scenario_updates: dict) -> str:
    """Refuse a ``slow_down_style`` other than the default for a block that reaches no gRPC endpoint.

    Only a gRPC port reads the style, under ``mode="http2_slow_down"``. On a
    block that reaches none, a chosen style would be stored, echoed and read by
    nothing. The default is not refused: a client that sends every field on
    every call sends it to every provider.
    """
    stored = provider.scenario.snapshot()  # type: ignore[attr-defined]
    effective = {**stored, **scenario_updates}
    if effective.get("slow_down_style") in (None, "rst_stream") or _a_filter_scenario_config_refuses(effective):
        return ""
    endpoints = list(provider.endpoints)  # type: ignore[attr-defined]
    if any(ep.transport == "http2" and fault_policy.targets(effective, ep) for ep in endpoints):
        return ""
    return (
        f"slow_down_style={effective.get('slow_down_style')!r} cannot apply: only a gRPC endpoint "
        f"('http2') reads it, and this block targets none (the provider serves "
        f"{_endpoints_text(endpoints)}). It would be stored and read by nothing"
    )


def _an_invalid_json_no_endpoint_can_apply(provider: object, scenario_updates: dict) -> str:
    """Refuse ``corruption_mode="invalid_json"`` for a provider that has only
    gRPC endpoints.

    ``invalid_json`` breaks the bytes of a JSON body. A gRPC reply is a protobuf
    message or a status, so the gRPC listener has nothing to apply it to. Before
    this rule the value was stored, ``GET /scenario`` echoed it, and each call
    got a clean reply. That is the outcome this rule refuses: a fault that is
    accepted and does nothing reads as a router that recovered.

    The rule reads the endpoints of the provider and no filter. A provider with
    one endpoint of another interface can apply the corruption there, so its
    block is accepted.
    """
    if scenario_updates.get("corruption_mode") != "invalid_json":
        return ""
    endpoints = list(provider.endpoints)  # type: ignore[attr-defined]
    if endpoints and all(ep.interface == "grpc" for ep in endpoints):
        return (
            "corruption_mode 'invalid_json' cannot apply: it breaks the bytes of a JSON body, and "
            "this provider has only gRPC endpoints, whose replies are protobuf messages. The value "
            "would be stored and would corrupt no reply. Use 'invalid_proto' on a gRPC provider: "
            "it ends the call with the status UNKNOWN"
        )
    return ""


def _an_invalid_proto_no_endpoint_can_apply(provider: object, scenario_updates: dict) -> str:
    """Refuse ``corruption_mode="invalid_proto"`` for a provider that has no gRPC
    endpoint.

    ``invalid_proto`` ends a gRPC call with the status UNKNOWN, and only the gRPC
    listener applies it. A provider with no gRPC endpoint would store the value
    and answer each call cleanly: a fault that is accepted and does nothing
    reads as a router that recovered.

    The mirror of ``_an_invalid_json_no_endpoint_can_apply``, and like it the
    rule reads the endpoints of the provider and no filter.
    """
    if scenario_updates.get("corruption_mode") != "invalid_proto":
        return ""
    endpoints = list(provider.endpoints)  # type: ignore[attr-defined]
    if not any(ep.interface == "grpc" for ep in endpoints):
        return (
            "corruption_mode 'invalid_proto' cannot apply: it ends a gRPC call with the status UNKNOWN, "
            "and this provider has no gRPC endpoint. The value would be stored and would corrupt no "
            "reply. Use 'invalid_json' to break the bytes of a JSON body"
        )
    return ""


# The interfaces that serve a canned body kept under a method name.
_SERVES_A_CANNED_BODY_BY_METHOD_NAME = {"jsonrpc", "graphql", "tendermintrpc"}


def _a_canned_body_no_endpoint_can_serve(provider: object, scenario_updates: dict) -> str:
    """Refuse a canned ``body`` under a method name for a provider that has a gRPC
    endpoint and no endpoint that serves such a body.

    A JSON-RPC, GraphQL or Tendermint RPC endpoint serves a canned body kept under
    a method name. A REST endpoint reads a ``[verb, template]`` pair, and the gRPC
    listener builds its reply from ``result``, ``error`` or ``error_stub`` and never
    reads ``body``. Before this rule such a body was stored and each call got its
    normal reply: a reply that is accepted and changes nothing reads as a router
    that recovered. Like its neighbours, the rule reads the endpoints of the
    provider and no filter. A provider with no gRPC endpoint is left as it is: a
    REST provider stores a text key and matches no route, as the user guide says.
    """
    responses = scenario_updates.get("responses")
    if not isinstance(responses, dict):
        return ""
    endpoints = list(provider.endpoints)  # type: ignore[attr-defined]
    interfaces = {ep.interface for ep in endpoints}
    if "grpc" not in interfaces or interfaces & _SERVES_A_CANNED_BODY_BY_METHOD_NAME:
        return ""
    for method, cfg in responses.items():
        if isinstance(method, str) and isinstance(cfg, dict) and "body" in cfg:
            serves = _endpoints_text(endpoints)
            return (
                f"responses[{method!r}] holds a canned body under a method name, and no endpoint of "
                f"this provider serves one (it serves {serves}). A gRPC endpoint reads 'result', "
                "'error' and 'error_stub', and never 'body', and a REST endpoint reads a [verb, "
                "template] pair. The body would be stored and would change no reply"
            )
    return ""


def _a_filter_that_targets_no_endpoint(provider: object, effective: dict, field_name: str) -> str:
    """Refuse ``field_name`` when the filters of ``effective`` target none of the
    provider's endpoints: the value would be stored and would reach no reply."""
    if _a_filter_scenario_config_refuses(effective):
        return ""
    endpoints = list(provider.endpoints)  # type: ignore[attr-defined]
    if any(fault_policy.targets(effective, ep) for ep in endpoints):
        return ""
    return (
        f"{field_name} cannot apply: with transports={effective.get('transports')!r} and "
        f"ports={effective.get('ports')!r} this block targets no endpoint (the provider serves "
        f"{_endpoints_text(endpoints)}). It would be stored and would reach no reply"
    )


def _a_frozen_head_that_cannot_apply(provider: object, scenario_updates: dict) -> str:
    """Refuse a ``frozen_head`` that would be stored, echoed by GET /scenario, and
    reach no reply.

    Three cases need the provider, so ScenarioConfig cannot judge them: a
    ``blocks_behind`` beside it, because both choose the head that the provider
    reports and only one can apply; a chain that does not read it
    (``Chain.reads_frozen_head``); and a filter that targets none of the provider's
    endpoints. A provider that keeps answering the moving head reads, to a test, as
    a router that never saw the freeze.

    Every field is read EFFECTIVELY, merged over what is already stored, for the
    reason ``_a_pause_no_named_port_can_serve`` gives: a POST merges, so a value set
    in one call and a value set in the next would slip past a rule that read one
    request.
    """
    stored = provider.scenario.snapshot()  # type: ignore[attr-defined]
    effective = {**stored, **scenario_updates}
    frozen = effective.get("frozen_head")
    if frozen is None or isinstance(frozen, bool) or not isinstance(frozen, int):
        # None freezes nothing. A value of another type is ScenarioConfig's to
        # refuse, a few lines below the caller.
        return ""
    blocks_behind = effective.get("blocks_behind", 0)
    if blocks_behind != 0:
        return (
            f"frozen_head={frozen!r} and blocks_behind={blocks_behind!r} both choose the head that this "
            "provider reports, so only one of them can apply. Send blocks_behind=0 with the frozen head, "
            "or frozen_head=null with blocks_behind"
        )
    chain = provider.pool.chain  # type: ignore[attr-defined]
    if not provider.pool.chain_object.reads_frozen_head:  # type: ignore[attr-defined]
        return (
            f"frozen_head cannot apply: the {chain} chain does not read it, so the provider would keep "
            "answering the moving head"
        )
    return _a_filter_that_targets_no_endpoint(provider, effective, "frozen_head")


def _an_earliest_block_that_cannot_apply(provider: object, scenario_updates: dict, quirks_updates: dict) -> str:
    """Refuse an ``earliest_block`` that no node could have, or that reaches no reply.

    Two cases need the provider, so EthQuirks cannot judge them: a height above the
    head that the provider reports, because its ``earliest`` would then be higher
    than its ``latest``; and a filter that targets none of the provider's endpoints,
    because the provider would answer as an archive node where a test set a pruned
    one.

    Every field is read EFFECTIVELY, merged over what is already stored, for the
    reason ``_a_pause_no_named_port_can_serve`` gives. So a ``blocks_behind`` or a
    ``frozen_head`` that moves the head below a stored ``earliest_block`` is refused
    too. Only a write is checked: the time-to-live sweep can still lower the head
    below it, when it clears a ``blocks_behind`` or a ``frozen_head`` that had raised
    the head.
    """
    earliest = {**provider.quirks.snapshot(), **quirks_updates}.get("earliest_block")  # type: ignore[attr-defined]
    effective = {**provider.scenario.snapshot(), **scenario_updates}  # type: ignore[attr-defined]
    if earliest is None:
        return ""
    frozen = effective.get("frozen_head")
    heights = [earliest, effective.get("blocks_behind", 0)] + ([] if frozen is None else [frozen])
    if any(isinstance(height, bool) or not isinstance(height, int) for height in heights):
        return ""  # a value of another type is refused by the rule of its own field
    head = reported_head(provider.pool.chain_object.head.current(), effective)  # type: ignore[attr-defined]
    if earliest > head:
        return (
            f"earliest_block={earliest} is above {head}, the head that this provider reports. A pruned node "
            "holds its own head, so its earliest block is at the head or below it"
        )
    return _a_filter_that_targets_no_endpoint(provider, effective, "earliest_block")


# The fields that only the GraphQL listener reads, each with the value that it has
# when it is not set.
_GRAPHQL_ONLY_FIELDS = {"rate_limit_style": "status", "error_body": None, "unreadable_reply": None}


def _a_graphql_field_no_endpoint_can_apply(provider: object, scenario_updates: dict) -> str:
    """Refuse a field that only the GraphQL listener reads, for a provider that has
    no GraphQL endpoint.

    ``rate_limit_style``, ``error_body`` and ``unreadable_reply`` shape the reply
    to a GraphQL request. No other listener reads them, so a value on a provider
    of another interface was stored and each call got its normal reply: a fault
    that is accepted and does nothing reads as a router that recovered.

    The value that a field has when it is not set is accepted on every provider,
    because it changes no reply, and a caller that resets every field does not
    know the interface. Like its neighbours, the rule reads the endpoints of the
    provider and no filter.
    """
    endpoints = list(provider.endpoints)  # type: ignore[attr-defined]
    if any(ep.interface == "graphql" for ep in endpoints):
        return ""
    for field_name, default in _GRAPHQL_ONLY_FIELDS.items():
        if field_name in scenario_updates and scenario_updates[field_name] != default:
            serves = _endpoints_text(endpoints)
            return (
                f"{field_name} cannot apply: only the GraphQL listener reads it, and this provider has "
                f"no GraphQL endpoint (it serves {serves}). The value would be stored and would change "
                "no reply"
            )
    return ""


# The modes that are a state of a port and not an answer to a request: the loop
# of the port performs them, and no listener serves a request under them.
_MODES_THAT_ARE_A_STATE_OF_THE_PORT = ("port_closed", "http2_slow_down")


def _a_port_closed_that_cannot_happen(
    provider: object, scenario_updates: dict, port_gates: "dict[int, PortGate]"
) -> tuple[int, str]:
    """Refuse ``mode="port_closed"`` wherever the port would not really close.

    Returns ``(http_status, message)``; an empty message means the block is
    fine. Everything is read EFFECTIVELY, merged over what is already stored,
    for the reason ``_a_pause_no_named_port_can_serve`` gives: a POST merges, so
    a rule that looked only at this request would miss a ``port_closed`` set in
    one call and a filter moved onto another endpoint in the next.

    Each provider endpoint can close its port: gRPC, ``http`` and ``ws``. Two
    ways the port would stay open, each refused rather than accepted:

    - The block targets no endpoint at all.
    - The block targets an endpoint this process runs no listener for. Such a
      port has no gate, so there is no server to stop.

    An accepted fault that does nothing is the worst outcome of the three
    possible ones, and the reason is the same every time in this module: the
    provider answers normally, and a test reads a healthy provider as a router
    that recovered.

    The third refusal is a different kind. ``port_closed`` is a state of the
    port and not an answer to a request, so it cannot be combined with a field
    that acts on a request (``_NEEDS_A_REQUEST``).
    """
    stored = provider.scenario.snapshot()  # type: ignore[attr-defined]
    effective = {**stored, **scenario_updates}
    mode = effective.get("mode")
    if mode not in _MODES_THAT_ARE_A_STATE_OF_THE_PORT:
        return 200, ""
    if _a_filter_scenario_config_refuses(effective):
        return 200, ""

    endpoints = list(provider.endpoints)  # type: ignore[attr-defined]
    serves = _endpoints_text(endpoints)
    targeted = [ep for ep in endpoints if fault_policy.targets(effective, ep)]
    if not targeted:
        return 400, (
            f"mode {mode!r} targets no endpoint of this provider with "
            f"transports={effective.get('transports')!r} and ports={effective.get('ports')!r}; "
            f"it serves {serves}. A fault that closes nothing leaves the provider answering "
            "normally and the request would look like it had worked"
        )
    not_grpc = sorted(ep.port for ep in targeted if ep.transport != "http2")
    if mode == "http2_slow_down" and not_grpc:
        return 400, (
            f"mode 'http2_slow_down' cannot apply to port(s) {not_grpc}: only a gRPC endpoint "
            f"('http2') can tell a caller to slow down in HTTP/2, and this provider serves {serves}. "
            "Name the gRPC endpoint with transports=['http2'] or with ports"
        )
    if mode == "http2_slow_down" and importlib.util.find_spec("h2") is None:
        return 409, (
            "mode 'http2_slow_down' cannot apply: the package h2 is not installed in this simulator, "
            "so there is no server that tells callers to slow down. The port would be left with no "
            "server at all"
        )
    no_listener = sorted(ep.port for ep in targeted if ep.port not in port_gates)
    if no_listener:
        return 409, (
            f"mode {mode!r} cannot change port(s) {no_listener}: this simulator runs no "
            "listener there (the listeners were never started, or grpcio is not installed for a "
            "gRPC port), so there is no server to stop"
        )
    for field_name, (unset, does) in _NEEDS_A_REQUEST.items():
        value = effective.get(field_name, unset)
        if value != unset:
            return 400, (
                f"{field_name}={value!r} cannot apply with mode {mode!r}: {field_name} {does}, "
                f"and a port in that mode serves no request. {mode} is a state of the port, not a "
                f"fault on a request. Set {field_name} back to {unset!r}, or use a mode that answers"
            )
    return 200, ""


def _port_closed_per_method(method_name: object) -> str:
    return (
        f"per-method mode='port_closed' not allowed (method={method_name!r}): an override "
        "answers one method of a request that already arrived, and a closed port receives none. "
        "Set mode 'port_closed' on the provider itself"
    )


def _a_per_method_mode_the_simulator_does_not_know(method: object, cfg: dict) -> str:
    """Refuse a per-method ``mode`` that no listener applies.

    ``fault_policy.ladder`` answers a mode it does not name with no fault, so a
    misspelt value would be stored and the method would answer as if it had no
    override: a fault that is accepted and does nothing reads as a router that
    recovered. ``error`` and ``port_closed`` are refused before this, each with
    its own reason.
    """
    mode = cfg.get("mode")
    if mode is None or (isinstance(mode, str) and mode in _PER_METHOD_MODES):
        return ""
    return f"invalid mode {mode!r} for method {method!r}; a per-method mode is one of {sorted(_PER_METHOD_MODES)}"


def _normalise_responses(responses: object) -> object:
    """Normalise the ``responses`` override into the stored form.

    REST sends a list of ``[[verb, template], cfg]`` pairs (JSON has no tuple
    key); those re-tuple to ``{(verb, template): cfg}``. JSON-RPC / gRPC / TM
    send ``{method: cfg}`` already. Either shape rejects a per-method
    ``mode="error"`` — a per-method error must use ``error_stub`` / ``error``.
    """
    if isinstance(responses, list):
        out: dict = {}
        for pair in responses:
            if not (isinstance(pair, (list, tuple)) and len(pair) == 2):
                raise ValueError("REST responses must be [[verb, template], cfg] pairs")
            key, cfg = pair[0], pair[1]
            if not (isinstance(key, (list, tuple)) and len(key) == 2):
                raise ValueError("REST response key must be [verb, template]")
            if isinstance(cfg, dict) and cfg.get("mode") == "error":
                raise ValueError("per-method mode='error' not allowed; use error_stub or error")
            if isinstance(cfg, dict) and cfg.get("mode") == "port_closed":
                raise ValueError(_port_closed_per_method(list(key)))
            if isinstance(cfg, dict):
                err = _a_per_method_mode_the_simulator_does_not_know(list(key), cfg)
                if err:
                    raise ValueError(err)
            out[(key[0], key[1])] = cfg
        return out
    if isinstance(responses, dict):
        for method_name, cfg in responses.items():
            if not isinstance(cfg, dict):
                continue
            if cfg.get("mode") == "error":
                raise ValueError("per-method mode='error' not allowed; use error_stub or error")
            if cfg.get("mode") == "port_closed":
                raise ValueError(_port_closed_per_method(method_name))
            err = _a_per_method_mode_the_simulator_does_not_know(method_name, cfg)
            if err:
                raise ValueError(err)
            # Canned {status, body} override (entries keyed by a method name,
            # served on JSON-RPC, GraphQL and Tendermint RPC, and refused by
            # _a_canned_body_no_endpoint_can_serve for a gRPC provider that has
            # none of those — REST re-tupled entries own their body+status
            # semantics).
            # The body must be a JSON object, must not combine with a fault
            # mode (they describe different outcomes), and the status must be
            # 2xx or an error status from 400 to 599 — a 1xx is not a final
            # reply, and a 3xx is neither a success nor an error. Tendermint RPC
            # reads http_status as the status of a canned reply too, so both
            # keys get the rule.
            if isinstance(method_name, str) and "body" in cfg:
                if not isinstance(cfg["body"], dict):
                    raise ValueError(f"per-method body override must be a dict (method={method_name!r})")
                if "mode" in cfg:
                    raise ValueError(f"per-method body and mode are mutually exclusive (method={method_name!r})")
                for status_key in ("status", "http_status"):
                    status_val = cfg.get(status_key, 200)
                    if not (
                        isinstance(status_val, int)
                        and not isinstance(status_val, bool)
                        and (200 <= status_val <= 299 or 400 <= status_val <= 599)
                    ):
                        raise ValueError(
                            f"per-method body override {status_key} must be an int from 200 to 299 or from "
                            f"400 to 599 (method={method_name!r}), got {status_val!r}"
                        )
        return responses
    raise ValueError("responses must be an object (or a list of pairs for REST)")


class PoolLocks:
    """One lock for each pool, for everything that can move a port of that pool.

    A scenario write or a reset takes the lock of each pool it touches, so two
    calls that touch different pools never wait for each other. A call that
    takes more than one lock takes them in name order, so two such calls cannot
    each hold a lock that the other waits for. A pool gets its lock the first
    time a call asks for it.
    """

    def __init__(self) -> None:
        self._locks: dict[str, threading.Lock] = {}
        self._guard = threading.Lock()

    def _lock_of(self, pool: str) -> threading.Lock:
        with self._guard:
            return self._locks.setdefault(pool, threading.Lock())

    @contextmanager
    def of(self, pools: Iterable[str]) -> Iterator[None]:
        """Hold the lock of each of these pools. Waits as long as it takes for each one."""
        held: list[threading.Lock] = []
        try:
            for name in sorted(set(pools)):
                lock = self._lock_of(name)
                lock.acquire()
                held.append(lock)
            yield
        finally:
            for lock in reversed(held):
                lock.release()

    @contextmanager
    def within(self, pools: Iterable[str], timeout_s: float) -> Iterator[None]:
        """Hold the lock of each of these pools that is free soon enough.

        The wait is ``timeout_s`` in all, not for each lock. A lock that is still
        held when the time is up is left out, and the body runs without it.
        """
        deadline = time.monotonic() + timeout_s
        held: list[threading.Lock] = []
        try:
            for name in sorted(set(pools)):
                lock = self._lock_of(name)
                if lock.acquire(timeout=max(deadline - time.monotonic(), 0.0)):
                    held.append(lock)
            yield
        finally:
            for lock in reversed(held):
                lock.release()


class ControlApi:
    def __init__(
        self,
        registry: Registry,
        subscriptions: WsSubscriptions,
        caches: CacheSimRegistry | None = None,
        cache_ports: "dict[str, int] | None" = None,
        resp_proxies: "RespProxyRegistry | None" = None,
    ) -> None:
        self.registry = registry
        self.subscriptions = subscriptions
        # A simulator built without cache-sims answers the cache routes with a
        # 404 rather than pretending it has one. An empty registry is the same
        # thing as none for every read below.
        self.caches = caches if caches is not None else CacheSimRegistry()
        # Only the self-test below needs a port: it dials a cache-sim's own
        # listener. Every other cache route reads the sim object directly. A
        # cache with no port here is one whose listener never started, and the
        # self-test says so rather than dialling nothing.
        self.cache_ports = dict(cache_ports or {})
        # The RESP proxies, so a reset can put their gates back. A cut-off is
        # per-process state exactly like a staged cache entry, and it outlives a
        # test that dies before its teardown. See _perform_reset.
        self.resp_proxies = resp_proxies if resp_proxies is not None else RespProxyRegistry()
        # One gate per provider port that has a running listener, keyed by
        # port: a gRPC port, an http port and a ws port. The socket adapter
        # fills it when it starts the listeners, so an API built without
        # sockets holds none and refuses mode="port_closed" instead of storing
        # a fault nothing performs.
        self.port_gates: dict[int, PortGate] = {}
        # A lock for each pool, for everything that can move a provider port:
        # POST /scenario, the two scenario resets and the scenario time-to-live
        # sweep. A call holds the lock of each pool it touches from its first
        # check until its ports have settled, so the state a caller waits for is
        # the state its own write asked for, and no second writer to that pool
        # can change it meanwhile. A call on another pool does not wait for any
        # of this. /ready takes every lock for its read, so it never probes a
        # port part way through a change.
        self.port_locks = PoolLocks()

    # ── POST /scenario ──────────────────────────────────────────────────────
    def apply_scenario(self, body: object) -> tuple[int, dict]:
        with self.port_locks.of(self._pools_named_in(body)):
            return self._apply_scenario(body)

    def _pools_named_in(self, body: object) -> list[str]:
        """The pools of a scenario body, for the locks the write takes.

        A key that names no pool, and a body that is not a scenario, take no
        lock: the write refuses them before it changes anything.
        """
        providers = body.get("providers") if isinstance(body, dict) else None
        if not isinstance(providers, dict):
            return []
        named = {str(key).split(":", 1)[0] for key in providers}
        return sorted(name for name in named if name in self.registry.pools)

    def _pools_in_scope(self, pool: object) -> list[str]:
        """The pools of a reset, for the locks it takes: every pool, or the named one.

        A pool that does not exist takes no lock: the reset refuses it before it
        changes anything.
        """
        if pool is None:
            return list(self.registry.pools)
        return [pool] if isinstance(pool, str) and pool in self.registry.pools else []

    def _apply_scenario(self, body: object) -> tuple[int, dict]:
        if not isinstance(body, dict):
            return 400, {"error": "request body must be a JSON object"}
        providers = body.get("providers")
        if not isinstance(providers, dict):
            return 400, {"error": "missing 'providers' object; keys are 'pool:pid'"}

        staged = []  # (provider, scenario_updates, quirks_updates)
        for key, block in providers.items():
            if not isinstance(block, dict):
                return 400, {"error": f"scenario for {key!r} must be an object"}
            if ":" not in str(key):
                return 400, {
                    "error": (
                        f"provider key {key!r} must be 'pool:pid' — the old bare-pid + "
                        "chain_family format is no longer accepted"
                    )
                }
            pool, _, pid = str(key).partition(":")
            try:
                provider = self.registry.provider(pool, pid)
            except KeyError as exc:
                return 400, {"error": str(exc)}

            scenario_fields = {f.name for f in fields(provider.scenario)}
            quirks_fields = {f.name for f in fields(provider.quirks)}
            scenario_updates: dict = {}
            quirks_updates: dict = {}
            for field_name, value in block.items():
                if field_name == "responses":
                    try:
                        scenario_updates["responses"] = _normalise_responses(value)
                    except ValueError as exc:
                        return 400, {"error": f"{key}: {exc}"}
                elif field_name in scenario_fields:
                    err = _bad_enum(field_name, value) or _bad_number(field_name, value)
                    if err:
                        return 400, {"error": f"{key}: {err}"}
                    scenario_updates[field_name] = value
                elif field_name in quirks_fields:
                    err = _bad_enum(field_name, value)
                    if err:
                        return 400, {"error": f"{key}: {err}"}
                    quirks_updates[field_name] = value
                else:
                    return 400, {
                        "error": (
                            f"{key}: unknown field {field_name!r} — not a scenario field "
                            f"{sorted(scenario_fields)} nor a {provider.pool.chain} quirk "
                            f"{sorted(quirks_fields)} (chain_family is gone; use the pool + "
                            "transports filter)"
                        )
                    }
            err = (
                _ports_the_provider_does_not_serve(provider, scenario_updates)
                or _a_pause_no_named_port_can_serve(provider, scenario_updates)
                or _chosen_metadata_no_endpoint_can_send(provider, scenario_updates, "reply_headers")
                or _chosen_metadata_no_endpoint_can_send(provider, scenario_updates, "reply_trailers")
                or _chosen_metadata_no_endpoint_can_send(provider, scenario_updates, "reply_status_details")
                or _chosen_metadata_no_endpoint_can_send(provider, scenario_updates, "reply_encoding")
                or _a_reply_encoding_that_cannot_apply(provider, scenario_updates)
                or _status_details_too_large_to_arrive(provider, scenario_updates)
                or _an_error_text_a_grpc_status_cannot_carry(provider, scenario_updates)
                or _a_slow_down_style_no_endpoint_reads(provider, scenario_updates)
                or _an_invalid_json_no_endpoint_can_apply(provider, scenario_updates)
                or _an_invalid_proto_no_endpoint_can_apply(provider, scenario_updates)
                or _a_graphql_field_no_endpoint_can_apply(provider, scenario_updates)
                or _a_canned_body_no_endpoint_can_serve(provider, scenario_updates)
                or _a_frozen_head_that_cannot_apply(provider, scenario_updates)
                or _an_earliest_block_that_cannot_apply(provider, scenario_updates, quirks_updates)
            )
            if err:
                return 400, {"error": f"{key}: {err}"}
            status, err = _a_port_closed_that_cannot_happen(provider, scenario_updates, self.port_gates)
            if err:
                return status, {"error": f"{key}: {err}"}
            # The rules the configs hold themselves (ScenarioConfig._validate) are
            # asked here, with nothing written yet. Every block of the request is
            # checked before any block is written, so a request that answers 400
            # has changed no provider. Asked last, after the rules above, which
            # give the more exact reason when both apply.
            try:
                provider.scenario.check(scenario_updates)
                provider.quirks.check(quirks_updates)
            except ValueError as exc:
                return 400, {"error": f"{provider.key}: {exc}"}
            staged.append((provider, scenario_updates, quirks_updates))

        applied = {}
        wishes: list = []
        for provider, scenario_updates, quirks_updates in staged:
            # A fresh fail_first_n restarts the sequence counter.
            if "fail_first_n" in scenario_updates:
                provider.reset_fail()
            # A cross-field rule lives in ScenarioConfig._validate and raises
            # ValueError. Unguarded, that escapes the handler and the client sees
            # its connection dropped rather than an answer — which reads as the
            # simulator being broken rather than as the caller being refused.
            # Measured on the shipped transports rule: transports=["grpc"] gave
            # RemoteDisconnected, while an ordinary per-field error gave 400.
            #
            # The loop above asked the same rules for every block, so this guard
            # is the last line and not the place a request is refused: a refusal
            # here would leave the providers written before it changed.
            try:
                provider.apply_settings(scenario_updates, quirks_updates)
            except ValueError as exc:
                return 400, {"error": f"{provider.key}: {exc}"}
            wishes.extend(self._port_wishes(provider))
            # `responses` is write-only on the wire (REST entries re-tuple to
            # (verb, template) keys, which JSON cannot carry) — echo every
            # other resolved field.
            applied[provider.key] = {
                k: v for k, v in {**scenario_updates, **quirks_updates}.items() if k != "responses"
            }
        # Answer only once every port is where its scenario put it, so the
        # caller's next line can connect, or be refused, without a sleep.
        err = self._settle_ports(wishes)
        if err:
            return 500, {"error": err, "applied": applied}
        return 200, {"status": "ok", "applied": applied}

    # ── ports a scenario closes ──────────────────────────────────────────────
    def _port_wishes(self, provider: object) -> list:
        """``(gate, want_open)`` for each port of one provider that has a gate.

        Read straight after this call's own write, with the lock of the
        provider's pool held, so the state waited for is the one THIS call asked
        for. No second caller can change the scenario of that pool before this
        one has settled: it waits for the lock, and is then answered for its
        own write.
        """
        wishes = []
        for endpoint in provider.endpoints:  # type: ignore[attr-defined]
            gate = self.port_gates.get(endpoint.port)
            if gate is not None:
                wishes.append((gate, gate.wanted()))
        return wishes

    def _settle_ports(self, wishes: list) -> str:
        """Wait until each port is in the state wished for; "" when all are.

        The call does not ask a gate whose last report is the wished state. It
        asks for no pass and tries no connection for that gate, so a write that
        moves no port waits for no port. The call asks a gate that has no
        report: no pass finished, or a pass runs at that moment and can still
        move the port. It also asks a gate whose newest ask has no answer:
        after a call that got no answer for a port, the next call waits for
        that port again.

        The call first asks each gate that needs a pass. Then it waits for each
        one. So the ports change side by side, and one ``_PORT_SETTLE_S``
        bounds the whole call. A port that does not get there is named, with its
        pool and provider: a 200 for a state that was not reached would let a
        test connect to a port it believes closed.
        """
        asked = [(gate, want_open, gate.ask()) for gate, want_open in wishes if gate.last_report() != want_open]
        deadline = time.monotonic() + _PORT_SETTLE_S
        stuck = []
        for gate, want_open, ticket in asked:
            if gate.wait(ticket, want_open, max(deadline - time.monotonic(), 0.0)):
                continue
            provider, port = gate.provider, gate.endpoint.port
            stuck.append(
                f"pool {provider.pool.name!r} provider {provider.pid!r} port {port} is not "
                f"{_PORT_STATE_TEXT.get(want_open, 'telling callers to slow down (' + str(want_open) + ')')}"
            )
        if not stuck:
            return ""
        return (
            f"the scenario is stored, but after {_PORT_SETTLE_S:g}s " + "; ".join(stuck) + ". "
            "The listener did not reach the state the scenario asks for, so do not trust "
            "the port to be in it"
        )

    def settle_ports_of(self, providers: list) -> str:
        """Wait for every port of these providers; "" when each is where its
        scenario puts it.

        For a writer outside this class, which holds the lock of the pool of
        these providers around its write and this call: the scenario
        time-to-live sweep.
        """
        wishes: list = []
        for provider in providers:
            wishes.extend(self._port_wishes(provider))
        return self._settle_ports(wishes)

    def ports_closed_by_scenario(self) -> list[int]:
        """Every port a scenario closes at the time of the call (``mode="port_closed"``).

        The readiness check reads this: a port closed on purpose is not a
        listener that failed to bind.
        """
        return sorted(port for port, gate in self.port_gates.items() if gate.wants_closed())

    # ── resets ──────────────────────────────────────────────────────────────
    # Every reset takes an optional ``pool``. Without one it clears everything,
    # exactly as it always has. With one it touches that pool's providers only,
    # so one router's clean-up can no longer reach into another router's
    # providers.
    #
    # Block heads follow the same scope. A head belongs to a chain object, and
    # every pool holds a chain object of its own, so a reset that names a pool
    # rewinds the heads of that pool's object and no head of another pool. One
    # case reaches further than the pool: a pool that follows another (ln-sim
    # follows btc-sim, ``topology.FOLLOWS``) owns no head and reads the head of
    # the pool that it follows. A reset of the follower leaves that head where it
    # is, and the reply names both pools because they share a state.
    #
    # A chain object can own SEVERAL heads, one per interface, and a scoped
    # reset clears all of them — it cannot do otherwise, because the pool names
    # the object and the object owns the set. That includes the heads of
    # interfaces that the pool does not serve. No provider of the pool answers
    # those, and no other pool holds them.
    #
    # Only the scenario reset moves a head at all — clearing history leaves
    # every head alone.
    #
    # A scenario reset takes the lock of each pool it touches (see PoolLocks).
    # A reset of one pool waits for a write to that pool and for none to another
    # pool. A reset of every pool waits for a write to any pool. Clearing history
    # takes no lock, because it moves no port.
    #
    # An unknown pool name is a 400 that lists the pools that exist. Resetting
    # nothing and reporting success is the failure this scoping exists to
    # prevent: the test still runs, still passes, and measures the previous
    # test's leftovers.
    def reset(self, pool: str | None = None) -> tuple[int, dict]:
        with self.port_locks.of(self._pools_in_scope(pool)):
            return self._perform_reset(pool, scenario=True, history=False, status="scenario reset")

    def clear_history(self, pool: str | None = None) -> tuple[int, dict]:
        return self._perform_reset(pool, scenario=False, history=True, status="history cleared")

    def reset_all(self, pool: str | None = None) -> tuple[int, dict]:
        with self.port_locks.of(self._pools_in_scope(pool)):
            return self._perform_reset(pool, scenario=True, history=True, status="scenario reset and history cleared")

    def _perform_reset(self, pool: str | None, *, scenario: bool, history: bool, status: str) -> tuple[int, dict]:
        """Clear the requested state over the requested scope.

        The reply names the scope it actually cleared — the pool (``null`` for
        a whole-simulator reset), every provider key it touched and every chain
        whose head it moved. A caller can therefore check what happened rather
        than trust that the call meant what it asked for.

        The RESP proxy latency is the one exception to that promise: it is
        cleared on every call regardless of scope, so there is no scope for
        the reply to name.
        """
        providers, chains, error = self._scope(pool)
        if error:
            return 400, {"error": error}
        if scenario:
            for _, chain in chains:
                # Every head, not only a single ``head`` attribute. A chain
                # that speaks several protocols owns one head per interface,
                # and leaving the others un-reset would carry one test's
                # advance into the next.
                for _name, head in chain.iter_heads():
                    head.reset()
        wishes: list = []
        for provider in providers:
            if scenario:
                provider.reset_settings()
                provider.reset_fail()
                provider.forget_executed()
                wishes.extend(self._port_wishes(provider))
            if history:
                provider.log.clear()
        # Cache-sims reset with everything else. A staged entry that survived
        # into the next test would be served to a test expecting a cold cache,
        # which passes for the wrong reason and reports coverage it does not
        # have. They are not pool-scoped -- a cache has no pool -- so a
        # pool-scoped reset leaves them alone rather than clearing state the
        # caller did not ask about.
        cache_names: list = []
        if pool is None:
            for name in self.caches.names():
                sim = self.caches.get(name)
                if sim is None:
                    continue
                if scenario and history:
                    sim.reset()
                elif scenario:
                    sim.stage(mode=DEFAULT_CACHE_MODE)
                elif history:
                    sim.clear_calls()
                cache_names.append(name)
        # A cut-off RESP proxy is reset for the same reason a staged cache entry
        # is, and missing it is worse. A staged entry that survives makes the
        # next test pass for the wrong reason; a cut-off that survives leaves the
        # router unable to reach its store for the rest of the run, and every
        # later test STILL passes -- a router with no cache answers every request
        # correctly from the chain nodes. Nothing in any reply says the cache was
        # never consulted, so the contamination surfaces much later as an
        # unexplainable cache miss.
        #
        # Scenario-scoped, like a provider's fault settings: a history-only clear
        # leaves the gate alone. Not pool-scoped, because a store has no pool.
        resp_names: list = []
        if pool is None and scenario:
            resp_names = self.resp_proxies.names()
            self.resp_proxies.restore_all()
        # The gate is reopened only by a whole-simulator reset, above. The
        # latency is cleared by every reset, including a pool-scoped one. The
        # two differ on purpose: a gate left closed makes a later test read a
        # store it cannot reach, which its own checks catch, while a latency
        # left set only makes a later test slow — nothing reports that.
        self.resp_proxies.clear_latency_all()
        # Last, so everything else is already cleared whatever the ports do. A
        # reset is how a port closed by mode="port_closed" opens again, and the
        # caller's next line must be able to connect.
        err = self._settle_ports(wishes)
        if err:
            return 500, {"error": err}
        return 200, {
            "status": status,
            "pool": pool,
            "providers": sorted(p.key for p in providers),
            "chains": sorted({name for name, _ in chains}) if scenario else [],
            # The pool, and every pool that shares chain state with it: a pool that holds the same
            # chain object, a pool that follows it, and a pool that it follows. A reset rewinds the
            # heads of the chain objects in its scope, and the head of a pool that the reset pool
            # only follows is not one of them. So the list names the pools that are joined to the
            # reset pool, and a reader who needs to know which heads moved reads the heads. A reset
            # of every pool names every pool. A reset of the history alone rewinds no chain state,
            # so it names none.
            "pools": (
                self._pools_sharing_state([p.name for p in self.registry.pools.values()] if pool is None else [pool])
                if scenario
                else []
            ),
            "caches": sorted(cache_names),
            "resp_proxies": sorted(resp_names),
        }

    def _scope(self, pool: str | None) -> tuple[list, list, str]:
        """Resolve a pool name into the providers and chains a reset may touch.

        ``None`` means the whole simulator: every provider, the chain object of
        every pool and the registered chain objects. A pool name means that
        pool's providers and the single chain object the pool holds (a pool serves exactly one chain —
        ``build_registry`` refuses a pool that declares two). Chains come back
        as ``(name, chain)`` pairs so the reply can name them.

        Returns ``(providers, chains, error)``; a non-empty error means the
        pool does not exist and nothing was touched.
        """
        if pool is None:
            # Every chain object that something answers from: the object each pool holds, and the
            # registered object of each chain, which a request for a chain that no pool serves
            # moves. A chain object that two pools hold is reset once.
            objects = {id(chain): (name, chain) for name, chain in CHAINS.items()}
            for held in self.registry.pools.values():
                objects[id(held.chain_object)] = (held.chain, held.chain_object)
            return self.registry.all_providers(), list(objects.values()), ""
        if not isinstance(pool, str):
            return [], [], f"pool must be a string, got {type(pool).__name__}"
        if pool not in self.registry.pools:
            return [], [], f"no pool {pool!r}; pools are {sorted(self.registry.pools)!r}"
        resolved = self.registry.pools[pool]
        return list(resolved.providers.values()), [(resolved.chain, resolved.chain_object)], ""

    def _pools_sharing_state(self, names: list[str]) -> list[str]:
        """The pools of ``names`` and every pool that shares chain state with one of them, sorted."""
        return sorted({member for name in names for member in self.registry.state_group(name)})

    def _pools_by_chain_object(self, chain_name: str) -> list[tuple[Chain, list[str]]]:
        """The pools that serve a chain, grouped by the chain object each one holds.

        Two pools are in one group only when they hold the very same object. The
        test is identity, so two objects of one class are two groups. Names are
        sorted inside a group and the groups are ordered by their first name, so
        a reply and an error text read the same on every call.
        """
        by_object: dict[int, tuple[Chain, list[str]]] = {}
        for name, pool in self.registry.pools.items():
            if pool.chain == chain_name:
                by_object.setdefault(id(pool.chain_object), (pool.chain_object, []))[1].append(name)
        groups = [(chain_object, sorted(names)) for chain_object, names in by_object.values()]
        return sorted(groups, key=lambda group: group[1][0])

    # ── POST /advance ─────────────────────────────────────────────────────────
    def advance(self, body: object) -> tuple[int, dict]:
        """Move a chain's head, or read it back without moving it.

        A body naming neither ``blocks`` nor ``per_second`` moves nothing and
        still answers with the head, so this is also the read. That is what a
        test comparing the router's reported tip against the truth asks for.

        ``pool`` names the pool whose chain object the request reads or moves.
        The pools of one chain can hold several chain objects, each with heads
        of its own. While they hold one, the name is optional and the request
        uses that object; a chain that no pool serves uses the registered one.
        Once they hold several, a read and a move both need the name. A request
        without it is refused with the groups of pools that share an object,
        because there is no right object to pick and one request must never
        move more than one. A body that names a pool and no ``chain`` takes the
        chain of the pool. A named pool must exist and serve the chain, or the
        answer is a 400 that says so. The reply carries the pool that was named
        (null for none) and ``pools``, every pool that shares chain state with
        the object it used: the pools that hold it, the pools that follow it,
        and the pool that it follows.

        ``head`` names which one on a chain that serves several — lava answers
        a different height over REST, gRPC and Tendermint-RPC, so one name per
        interface.

        **A READ never needs that name; only a MOVE does.** Every head is in
        the reply either way, so a caller reading them has already been told
        all of them and has nothing to choose. A move is the ambiguous one:
        with several heads and no name there is no right one to pick, so it is
        refused rather than guessed. Requiring the name for a read as well
        would force every caller to carry a table of which chain has which
        heads, which is the kind of hand-written map that goes stale.
        """
        if not isinstance(body, dict):
            return 400, {"error": "request body must be a JSON object"}
        pool_name = body.get("pool")
        pool = None
        if pool_name is not None:
            # The checks and the texts of a reset: a name that is not a string, or
            # that no pool has, is a 400 that lists the pools.
            _, _, error = self._scope(pool_name)
            if error:
                return 400, {"error": error}
            pool = self.registry.pools[pool_name]
        # No chain in the body means the chain of the named pool, and eth when
        # no pool is named either.
        chain_name = body["chain"] if "chain" in body else (pool.chain if pool is not None else "eth")
        # A non-string chain reaches ``CHAINS.get`` as an unhashable key and
        # raises straight out of the handler: ``do_POST`` does not catch what
        # ``advance`` raises, so the caller gets a dropped connection rather
        # than a 400 naming the problem. Checked here for the same reason
        # ``_scope`` checks its pool.
        if not isinstance(chain_name, str):
            return 400, {"error": f"chain must be a string, got {type(chain_name).__name__}"}
        registered = CHAINS.get(chain_name)
        if registered is None:
            return 400, {"error": f"there is no chain {chain_name!r}. Chains: {sorted(CHAINS)}"}
        if pool is not None and pool.chain != chain_name:
            return 400, {"error": f"pool {pool_name!r} serves chain {pool.chain!r}, not chain {chain_name!r}"}

        # Which chain object the request uses, and which pools share it.
        groups = self._pools_by_chain_object(chain_name)
        if pool is not None:
            chain_object = pool.chain_object
            sharing_pools = next(names for held, names in groups if held is chain_object)
        elif len(groups) > 1:
            return 400, {
                "error": (
                    f'chain {chain_name!r} has {len(groups)} chain objects, so name the pool with "pool". '
                    f"Pools that share one object: {[names for _, names in groups]!r}"
                )
            }
        elif groups:
            chain_object, sharing_pools = groups[0]
        else:
            # No pool serves this chain, so no provider answers from an object of it.
            # The registered object takes the request.
            chain_object, sharing_pools = registered, []
        # The pools that hold the object, and the pools that follow it: a move or a read of the
        # head is a move or a read for every one of them.
        sharing_pools = self._pools_sharing_state(sharing_pools)
        heads = dict(chain_object.iter_heads())
        if not heads:
            return 400, {"error": f"chain {chain_name!r} has no advanceable head"}

        # Both numbers are checked BEFORE anything decides move-or-read.
        # Unchecked, a malformed value chose its own meaning: ``blocks: null``
        # and ``blocks: false`` are falsey, so a caller who meant to move was
        # answered with a read and told nothing, and ``blocks: "abc"`` got
        # past that to ``bump`` and raised ValueError out of the handler.
        for field_name in ("blocks", "per_second"):
            if field_name in body:
                err = _bad_number(field_name, body[field_name])
                if err:
                    return 400, {"error": err}

        # A move is a request that CHANGES something. ``blocks: 0`` changes
        # nothing, and callers send it as a read — testing for the key rather
        # than the value refused those with a 400 that named a move they had
        # not asked for. ``per_second`` counts even at 0, because setting the
        # rate to zero stops an advancing head, which is a real change.
        moving = "per_second" in body or body.get("blocks", 0) != 0
        head_name = body.get("head")
        if head_name is None:
            # One head means there is nothing to choose, whatever the caller
            # is doing. Several heads only force a choice when moving.
            if len(heads) == 1:
                head_name = next(iter(heads))
            elif moving:
                return 400, {
                    "error": (
                        f"chain {chain_name!r} serves several heads, so name the one to "
                        f"move with 'head'. Heads: {sorted(heads)}"
                    )
                }
        if head_name is not None and head_name not in heads:
            return 400, {"error": (f"chain {chain_name!r} has no head {head_name!r}. Heads: {sorted(heads)}")}
        # A chain that serves a head for each interface (lava) is read over one interface by a
        # pool that serves it. A request that NAMES a head of an interface that the pool does not
        # serve is refused, whether it moves that head or only reads it: no provider of the pool
        # answers it, so a move changes nothing that a test can see, and a read is a number that
        # no provider reports. A read that names no head returns every head of the chain object,
        # and the caller picks the one of the interface that it needs.
        if pool is not None and head_name is not None and len(heads) > 1 and head_name in INTERFACES:
            served = {endpoint.interface for provider in pool.providers.values() for endpoint in provider.endpoints}
            if head_name not in served:
                return 400, {
                    "error": (
                        f"pool {pool_name!r} serves no {head_name!r} interface, so no provider of it answers "
                        f"the head {head_name!r}. Heads it answers: {sorted(name for name in heads if name in served)}"
                    )
                }

        if head_name is not None:
            head = heads[head_name]
            if "per_second" in body:
                head.set_rate(body["per_second"])
            if "blocks" in body:
                head.bump(body["blocks"])

        current = {name: h.current() for name, h in sorted(heads.items())}
        return 200, {
            "status": "ok",
            "chain": chain_name,
            # The pool the request named, as a reset also echoes it: null when it named none.
            "pool": pool_name,
            # Every pool that shares the state this call read or moved: the pools that hold the
            # object, and the pools that follow it (the ln pool follows btc-sim, and answers
            # the height of its head). The list goes by object, not by head: a pool that holds a
            # lava object may serve no interface that reads the head that moved.
            "pools": sharing_pools,
            "head_name": head_name,
            # Always every head, so a reader never has to ask twice or know in
            # advance which names this chain uses.
            "heads": current,
            # The single head's value stays on ``head`` for a caller that asked
            # for one. A read of a many-headed chain names none, so this is
            # null there and ``heads`` is the answer.
            "head": None if head_name is None else current[head_name],
        }

    # ── GET /scenario, /stats, /topology ──────────────────────────────────────
    def get_scenario(self) -> tuple[int, dict]:
        providers = {}
        for provider in self.registry.all_providers():
            # Read together, so the reply never holds the scenario of one write
            # beside the quirks of another.
            snap, quirks = provider.settings()
            snap.pop("responses", None)  # write-only, like the flat /scenario (tuple keys, REST)
            # Quirks read back flat, exactly as they are written — one dict per
            # provider on the wire, no nesting.
            snap.update(quirks)
            # Beside the fault settings, so a reader of this reply sees the
            # name the router reports rather than only a pool and a slot.
            snap["name"] = provider.name
            providers[provider.key] = snap
        return 200, {"providers": providers}

    def get_stats(self) -> tuple[int, dict]:
        return 200, {"providers": {p.key: {**p.log.stats(), "name": p.name} for p in self.registry.all_providers()}}

    def get_providers(self, query: dict) -> tuple[int, dict]:
        """Every fact about every provider, keyed pool then colon then slot.

        A test could ask this simulator which ports a provider listens on and
        nothing else. Everything else it needed — what a provider is called,
        which pool a router uses, which cross-validation group a provider is
        in — was written by hand in the test code, and a written copy can be
        wrong while staying quiet.

        Four filters, in the style /history already accepts. A filter only ever
        narrows the set; the shape of an entry never changes, so a caller does
        not have to handle two shapes.

        ``name`` is the one a test actually needs: it reads a name out of a
        response header and has to learn which slot that was, so it can send
        that provider a fault. It matches case-insensitively, because the chart
        lowercases every name before the router sees it.

        An unknown pool is an error rather than an empty set. A pool name that
        does not exist is a typo, and answering nothing would let a test believe
        it had filtered correctly and found nothing — the exact silence this
        endpoint exists to end.
        """
        pool_filter = query.get("pool")
        if pool_filter is not None and pool_filter not in self.registry.pools:
            return 400, {"error": (f"no pool {pool_filter!r}; pools are {sorted(self.registry.pools)!r}")}

        pid_filter = query.get("pid")
        name_filter = query.get("name")
        backup_filter = query.get("is_backup")
        want_backup = None if backup_filter is None else str(backup_filter).lower() == "true"

        providers = {}
        for provider in self.registry.all_providers():
            if pool_filter is not None and provider.pool.name != pool_filter:
                continue
            if pid_filter is not None and provider.pid != str(pid_filter):
                continue
            if want_backup is not None and provider.is_backup is not want_backup:
                continue
            if name_filter is not None and provider.name.lower() != str(name_filter).lower():
                continue
            providers[provider.key] = {
                "pool": provider.pool.name,
                "pid": provider.pid,
                "chain": provider.pool.chain,
                "name": provider.name,
                "is_backup": provider.is_backup,
                "group_label": provider.group_label,
                "endpoints": [
                    {"interface": ep.interface, "transport": ep.transport, "port": ep.port} for ep in provider.endpoints
                ],
            }
        return 200, {"providers": providers}

    def get_topology(self) -> tuple[int, dict]:
        """Every pool, its chain, and each provider's endpoints — the
        validated Registry built at startup, read back as-is. Pure read: no
        parameters, no state, nothing to validate (build_registry already did
        that)."""
        topology = {}
        for pool_name, pool in self.registry.pools.items():
            providers = {
                pid: [
                    {"interface": ep.interface, "transport": ep.transport, "port": ep.port} for ep in provider.endpoints
                ]
                for pid, provider in pool.providers.items()
            }
            # `names` sits BESIDE `providers`, never inside it. Two readers in
            # the automation project read a per-slot value as a list of
            # endpoints, and one raises on purpose when it is not a list.
            # Nesting the name would break both.
            names = {pid: provider.name for pid, provider in pool.providers.items()}
            topology[pool_name] = {
                "chain": pool.chain,
                "providers": providers,
                "names": names,
                # The other pools whose chain state this pool shares. Empty for a pool that
                # answers from a chain object of its own.
                "shares_state_with": [other for other in self.registry.state_group(pool_name) if other != pool_name],
            }
        return 200, {"topology": topology}

    # ── GET /history ──────────────────────────────────────────────────────────
    def get_history(self, query: dict) -> tuple[int, dict]:
        # Filter first, copy second. ``pool`` and ``pid`` pick the providers, and
        # a provider they leave out is not read at all. Every other filter runs
        # on the stored rows, inside the log, so only a row that passes is
        # copied. Copying every row and filtering the copies made a read for one
        # request id cost as much as a read of the whole log.
        providers = [
            provider
            for provider in self.registry.all_providers()
            if ("pool" not in query or provider.pool.name == query["pool"])
            and ("pid" not in query or provider.pid == query["pid"])
        ]
        try:
            row_filter = self._history_row_filter(query)
        except ValueError as exc:
            return 400, {"error": str(exc)}
        entries: list[dict] = []
        for provider in providers:
            # The headers of a row stay a JSON text here. They are decoded at the
            # end, for the rows that ``last`` and ``max`` keep.
            entries.extend(provider.log.get_history(where=row_filter, decode_headers=False))

        entries.sort(key=lambda e: e.get("ts", 0.0))

        # call_order (1-based over the merged, ts-sorted timeline) + correlation.
        groups: dict = {}
        next_group = 0
        for order, entry in enumerate(entries, start=1):
            entry["call_order"] = order
            gkey = (_request_id_as_key(entry.get("request_id")), entry.get("method"))
            prev = groups.get(gkey)
            if prev is not None and entry.get("ts", 0.0) - prev[1] <= _CORRELATION_WINDOW_S:
                entry["correlation_group"] = prev[0]
            else:
                next_group += 1
                groups[gkey] = (next_group, entry.get("ts", 0.0))
                entry["correlation_group"] = next_group

        if "last" in query:
            tail = _as_int(query["last"], len(entries))
            # A slice of [-0:] is the WHOLE list — guard so last=0 means none.
            entries = entries[-tail:] if tail > 0 else []
        if "max" in query:
            cap = _as_int(query["max"], -1)
            if cap < 0:
                return 400, {"error": "max must be a non-negative integer"}
            # The cap keeps the TAIL — the most recent calls — and the kept
            # entries retain their full-timeline call_order.
            entries = entries[-cap:] if cap > 0 else []
        # Decode after the cut: a read that keeps 60 rows of a full log decodes
        # 60 texts, and not one text for each row of the log.
        for entry in entries:
            decode_row_headers(entry)
        return 200, {"count": len(entries), "history": entries}

    @staticmethod
    def _history_row_filter(query: dict) -> Callable[[dict], bool] | None:
        """The filters of GET /history that test a row, made once for the query
        into one test of a stored row. ``pool`` and ``pid`` are not here: they
        choose the providers to read. None when the query holds no other filter,
        so such a read copies every row and tests none."""
        equals = [(key, query[key]) for key in ("transport", "method", "status", "interface") if key in query]
        # A request id is a number or a string in a row and text in the query, so it is compared as text.
        wanted_id = str(query["request_id"]) if "request_id" in query else None
        # The body of a request is found by its SHA-256, in any letter case, and by its length.
        wanted_hash = str(query["body_sha256"]).lower() if "body_sha256" in query else None
        wanted_len = _strict_int("body_len", query["body_len"]) if "body_len" in query else None
        low = _as_float(query["from"], float("-inf")) if "from" in query else None
        high = _as_float(query["to"], float("inf")) if "to" in query else None
        # One (row field, header name, value) for each lava_header_<name> and
        # router_header_<name>. Header names are case-insensitive on the wire
        # (clients may title-case them) — match accordingly. The value is
        # compared as it is written.
        headers = [
            (family.row_field, key[len(family.filter_prefix) :].lower(), value)
            for key, value in query.items()
            for family in ROUTER_HEADER_FAMILIES
            if key.startswith(family.filter_prefix)
        ]
        if not (
            equals
            or wanted_id is not None
            or wanted_hash is not None
            or wanted_len is not None
            or low is not None
            or high is not None
            or headers
        ):
            return None

        def matches(row: dict) -> bool:
            for key, value in equals:
                if row.get(key) != value:
                    return False
            if wanted_id is not None and str(row.get("request_id")) != wanted_id:
                return False
            if wanted_hash is not None and row.get("body_sha256") != wanted_hash:
                return False
            if wanted_len is not None and row.get("body_len") != wanted_len:
                return False
            # "not >=" and not "<": a bound that is NaN keeps no row.
            if low is not None and not row.get("ts", 0.0) >= low:
                return False
            if high is not None and not row.get("ts", 0.0) <= high:
                return False
            for row_field, name, value in headers:
                if not any(
                    header.lower() == name and header_value == value
                    for header, header_value in row.get(row_field, {}).items()
                ):
                    return False
            return True

        return matches

    # ── /ws/emit, /ws/subscriptions ───────────────────────────────────────────
    def ws_emit(self, body: object) -> tuple[int, dict]:
        if not isinstance(body, dict):
            return 400, {"error": "request body must be a JSON object"}
        sub_id = body.get("subscription_id")
        if not sub_id:
            return 400, {"error": "missing 'subscription_id'"}
        outcome = self.subscriptions.emit(sub_id, body.get("event"))
        if outcome == "unknown":
            return 404, {"error": f"no active subscription {sub_id!r}"}
        if outcome == "full":
            return 503, {"error": f"subscription {sub_id!r} queue full"}
        return 200, {"status": "emitted", "subscription_id": sub_id}

    def ws_subscriptions(self) -> tuple[int, dict]:
        return 200, {"subscriptions": self.subscriptions.list()}

    # ── health / ready ────────────────────────────────────────────────────────
    def health(self) -> tuple[int, dict]:
        return 200, {"status": "ok"}

    def ready(self) -> tuple[int, dict]:
        # Registry built = every provider present. The live TCP-port check the
        # flat /ready did is the socket adapter's job at cut-over.
        return 200, {"status": "ready", "providers": len(self.registry.all_providers())}

    # ── version ───────────────────────────────────────────────────────────────
    def version(self) -> tuple[int, dict]:
        """Which build this is: release tag, commit, and which of the three
        states it is in. Stamped into the image at build time; see
        provider_simulator/build_info.py. Always 200: "I do not know what I am"
        is an answer, not a failure, and a probe should not treat it as one."""
        return 200, build_info()

    # ── cache-sims ────────────────────────────────────────────────────────────
    #
    # A cache is not a provider: it has no pool and no pid, so it is addressed
    # by name and a scenario set on a chain's providers can never reach it.
    #
    # An unknown name is a 404 that lists the names that exist, never a silent
    # success. Staging into a cache nothing serves would leave the test running
    # against an unstaged one, passing while measuring nothing — the same
    # failure the pool-scoped reset above exists to prevent.
    def _unknown(self, name: str) -> dict:
        return {"error": f"unknown cache-sim {name!r}", "caches": self.caches.names()}

    def cache_stage(self, name: str, body: object) -> tuple[int, dict]:
        """Decide what the named cache-sim answers the router's next lookups.

        ``mode`` picks one behaviour and ``entry`` supplies what a hit returns.
        Both a bad mode and a hit with no entry are refused here rather than
        answered — an entry-less hit would serve a reply with no data and read
        as a cache that answered.

        ``seen_block`` appears at two levels and they mean different things. At
        the top it is the CACHE's own view of the chain head, which a miss
        reports and which persists until it is set again or the cache is reset.
        Inside ``entry`` it is the value stored with that one entry. A real
        cache reports its own head on every lookup, so the top-level one is the
        faithful knob; the entry-level one stays because a test needs to offer
        a chain head the router is supposed to refuse.
        """
        if not isinstance(body, dict):
            return 400, {"error": "request body must be a JSON object"}
        sim = self.caches.get(name)
        if sim is None:
            return 404, self._unknown(name)

        entry = body.get("entry")
        if entry is not None and not isinstance(entry, dict):
            return 400, {"error": f"entry must be an object, got {type(entry).__name__}"}
        try:
            seen_block = _cache_head(body)
        except ValueError as exc:
            return 400, {"error": str(exc)}
        try:
            sim.stage(
                mode=str(body.get("mode", "hit")),
                entry=CacheEntry.from_dict(entry) if entry else None,
                latency_ms=_as_int(body.get("latency_ms"), 0),
                error_status=body.get("error_status"),
                error_message=body.get("error_message"),
                malformed_body=body.get("malformed_body"),
                seen_block=seen_block,
            )
        except (UnknownMode, ValueError) as exc:
            return 400, {"error": str(exc)}
        return 200, {"status": "staged", "cache": sim.state()}

    def cache_reset(self, name: str) -> tuple[int, dict]:
        """Back to answering misses, with the staged entry and call log dropped."""
        sim = self.caches.get(name)
        if sim is None:
            return 404, self._unknown(name)
        sim.reset()
        return 200, {"status": "reset", "cache": sim.state()}

    def cache_clear_calls(self, name: str) -> tuple[int, dict]:
        """Drop the call log, keeping whatever is staged.

        The same split the provider reset/history-clear pair keeps: a test that
        warms an entry and then wants a clean count needs one without the other.
        """
        sim = self.caches.get(name)
        if sim is None:
            return 404, self._unknown(name)
        sim.clear_calls()
        return 200, {"status": "calls cleared", "cache": sim.state()}

    def get_cache_calls(self, name: str) -> tuple[int, dict]:
        """Every lookup the router made against this cache-sim, oldest first.

        Neither cache tier names itself in the response, so this log and the
        router's own per-tier counter are the only two witnesses that the
        secondary was reached at all — and the only way to prove it was reached
        exactly once, or not at all.
        """
        sim = self.caches.get(name)
        if sim is None:
            return 404, self._unknown(name)
        calls = sim.calls()
        return 200, {"cache": name, "count": len(calls), "calls": calls}

    def cache_selftest_write(self, name: str) -> tuple[int, dict]:
        """Send one non-read call to this cache-sim, so its record can be trusted.

        A test that asserts "the router never wrote the second tier" is reading
        an absence. An absence is only evidence when the thing it rules out
        would have shown up, and for most of this simulator's life it would not
        have: the listener registered GetRelay alone, so gRPC answered every
        other method itself and the record stayed empty whatever arrived.

        This route puts a real non-read call through the real listener and
        reports what the record then holds. A test calls it first, checks the
        call is there, resets, and only then trusts the absence it measures.

        The call is refused, exactly as a router's write would be. Nothing is
        stored and no staged entry changes -- but the call log does grow by one,
        so a caller about to count calls should clear the log afterwards with
        ``POST /cache/<name>/calls/clear``. Use that rather than ``reset``,
        which also drops whatever the caller staged.
        """
        sim = self.caches.get(name)
        if sim is None:
            return 404, self._unknown(name)

        port = self.cache_ports.get(name)
        if port is None:
            return 409, {
                "error": (
                    f"cache-sim {name!r} has no listener port, so nothing can dial it. "
                    "This simulator was built without a gRPC listener for that cache."
                ),
                "cache": name,
                "ports": self.cache_ports,
            }

        # Imported here, not at module scope: this module must stay importable
        # on a machine without grpcio, the way server.py already guards the
        # listener import.
        try:
            from provider_simulator.listeners.cache_grpc import (
                NON_READ_PROBE_METHOD,
                CacheSimDidNotRefuse,
                CacheSimUnreachable,
                send_non_read,
            )
        except ImportError as exc:
            # grpcio is optional. Without it no cache listener ever started, so
            # there is nothing to dial -- but cache_ports is filled from the
            # constants regardless, so the port check above cannot notice.
            return 409, {
                "error": (
                    f"this simulator has no gRPC support ({exc}), so cache-sim "
                    f"{name!r} has no listener and nothing can dial it."
                ),
                "cache": name,
            }

        # records_total, NOT len(calls()). The call log is a ring buffer capped
        # at HISTORY_MAX, so on a cache-sim that has served that many lookups an
        # append evicts the oldest and the LENGTH does not move. Measuring by
        # length there reports a call that did arrive as missing -- and it does
        # it only on a busy cache-sim, which is the one whose record a test most
        # wants to trust.
        before = sim.records_total()
        try:
            refused_with = send_non_read(port)
        except CacheSimDidNotRefuse as exc:
            return 500, {
                "error": str(exc),
                "cache": name,
                "method": NON_READ_PROBE_METHOD,
                "fault": "this cache-sim served a method it must refuse",
            }
        except CacheSimUnreachable as exc:
            return 502, {
                "error": str(exc),
                "cache": name,
                "method": NON_READ_PROBE_METHOD,
                "fault": "the probe call never reached the cache-sim",
            }

        after = sim.records_total()
        recorded = [c for c in sim.calls() if c.get("method") == NON_READ_PROBE_METHOD]
        if after <= before or not recorded:
            return 500, {
                "error": (
                    f"cache-sim {name!r} refused the probe call, so its listener "
                    f"saw it, but the call record does not hold it. Recorded "
                    f"calls went from {before} to {after}, and the record holds "
                    f"{len(recorded)} row(s) under {NON_READ_PROBE_METHOD!r}. "
                    f"An absence of writes read off this record would prove "
                    f"nothing."
                ),
                "cache": name,
                "method": NON_READ_PROBE_METHOD,
                "refused_with": refused_with,
                "records_total_before": before,
                "records_total_after": after,
                "fault": "the listener refused the call but the record did not keep it",
            }

        return 200, {
            "status": "the call record can see a call that is not a read",
            "cache": name,
            "method": NON_READ_PROBE_METHOD,
            "refused_with": refused_with,
            "records_total_before": before,
            "records_total_after": after,
            "recorded": recorded,
        }

    def get_cache(self, name: str) -> tuple[int, dict]:
        sim = self.caches.get(name)
        if sim is None:
            return 404, self._unknown(name)
        return 200, sim.state()

    def get_caches(self) -> tuple[int, dict]:
        sims = [self.caches.get(n) for n in self.caches.names()]
        return 200, {
            "caches": [s.state() for s in sims if s is not None],
            "count": len(sims),
        }


def _bad_enum(field_name: str, value: object) -> str:
    # pause_at="before_headers" gets its own message instead of the generic
    # "allowed:" list, because the caller is not guessing — they want a delay
    # before the reply, and latency_ms is the field that gives it. Naming the
    # right field is what stops the next attempt being another wrong guess.
    if field_name == "pause_at" and value == "before_headers":
        return (
            "pause_at 'before_headers' is not accepted: latency_ms already delays the "
            "first byte. Use latency_ms for the delay before the reply starts, and "
            "pause_at 'after_headers' or 'mid_body' to hold a reply part way through"
        )
    # then_mode="port_closed" is a mode name the caller got right and a place it
    # cannot go, so it gets its reason rather than the generic list.
    if field_name == "then_mode" and value == "http2_slow_down":
        return (
            "then_mode 'http2_slow_down' is not accepted: then_mode is what a provider switches to "
            "after it answered fail_first_n requests, and a port in that mode answers none. Set mode "
            "'http2_slow_down' on the provider itself"
        )
    if field_name == "then_mode" and value == "port_closed":
        return (
            "then_mode 'port_closed' is not accepted: then_mode is what a provider switches to "
            "after fail_first_n requests have arrived, and port_closed is a state of the port, "
            "not an answer to a request. Set mode 'port_closed' in a later call when the port "
            "has to close"
        )
    allowed = _ENUMS.get(field_name)
    if allowed is not None and value is not None and value not in allowed:
        return f"invalid {field_name} {value!r}; allowed: {sorted(allowed)}"
    return ""


def _strict_int(name: str, value: object) -> int:
    """A query value that must be a whole number. Unlike ``_as_int`` it refuses
    anything else, because a filter that reads junk as a default would answer a
    different question than the one that was asked."""
    try:
        return int(str(value))
    except ValueError:
        raise ValueError(f"{name} must be an integer, got {value!r}") from None


def _as_int(value: object, default: int) -> int:
    try:
        return int(str(value))
    except (TypeError, ValueError):
        return default


def _request_id_as_key(request_id: object) -> object:
    """A request id that can be a dictionary key.

    A JSON-RPC client can send an id that is a list or an object, and the row
    keeps it as it came. Such a value cannot be a key. It is keyed by its JSON
    text, in a tuple that no text and no number equals, so the list ``[1]``, the
    text ``"[1]"`` and the number 1 stay three ids. The order of the keys of an
    object does not make another id.
    """
    try:
        hash(request_id)
    except TypeError:
        return ("json", json.dumps(request_id, sort_keys=True))
    return request_id


def _cache_head(body: dict) -> int | None:
    """Read a cache-sim's chain head out of a staging body, or None for "leave it".

    Not ``_as_int``, and the difference is the whole point of the function.
    ``_as_int`` answers 0 for anything it cannot read — ``None``, ``"banana"``,
    ``[]``, ``{}`` all become 0 — so a junk value would silently RESET the head
    an earlier call established, and the next miss would report 0 with nothing
    naming the cause. That is the shape of MAG-3562, where a staged field
    vanished in silence and three green suite runs never showed it.

    So the three cases are told apart rather than collapsed:

    ``seen_block`` absent
        Leave the head alone. A caller who is staging something else is not
        asking about the head.
    ``seen_block`` present and null
        Also leave it alone. JSON null is how a caller says "no value", and
        reading it as 0 would contradict the line above for the one client
        that spells its absent fields out.
    ``seen_block`` present and a whole number
        Set it. 0 is a real head -- a cache that has not seen one yet -- so it
        is accepted rather than treated as unset.

    Anything else refuses loudly, naming what arrived.
    """
    if body.get("seen_block") is None:
        return None
    value = body["seen_block"]
    # bool is an int in Python, and True would quietly become the head 1.
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(
            f"seen_block must be a whole number or null, got {value!r}. It is the "
            f"cache's own view of the chain head; omit it to leave the head alone."
        )
    if value < 0:
        raise ValueError(f"seen_block must not be negative, got {value!r}")
    return value


def _as_float(value: object, default: float) -> float:
    try:
        return float(str(value))
    except (TypeError, ValueError):
        return default
