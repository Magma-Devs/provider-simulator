"""The one place fault decisions are made.

``decide(scenario, endpoint, provider)`` returns a Verdict for a single request:
which fault to emit (down / hang / drop / rate_limit / error) or ``none`` to let
the chain build the success response. It replaces the copy-pasted fault ladders
in the flat handlers — every transport routes its decision through here, so a
change to the fault rules happens once.

Two rules the ladder folds in:

- **transports and ports filters.** A scenario block's ``transports`` list scopes
  its effect to specific wires of the provider, and its ``ports`` list to specific
  ADDRESSES. If set and this endpoint does not match, no fault applies — the
  endpoint serves success. ``None`` = every endpoint, for either. They AND
  together. Because provider state is per-provider (never shared across chains),
  a provider-wide ``down`` is just "no filter" — there is no universal-down
  special case to carry.

  ``ports`` is what makes a provider serving one interface and one transport at
  two addresses separable: ``transports`` cannot tell those two apart, so before
  this field a fault on such a provider always reached both.

- **fail_first_n sequence.** When set, the first N requests on a targeted
  endpoint get the fault ``mode``; every request after switches to ``then_mode``
  (default ``success``). The counter lives on the provider and is only advanced
  by endpoints the filter targets.

``decide`` is split into two reusable halves so a listener that layers
per-method overrides on top can consume the fail_first_n window exactly once:
``resolve_mode`` applies the filter + window (the stateful half), ``ladder``
maps a mode to a Verdict (the pure half). ``decide`` composes them.

Latency is NOT a Verdict — it modifies timing on both success and fault paths, so
the listener applies it, not the policy.

``mode="port_closed"`` is NOT a Verdict either, for a different reason: a Verdict
answers a request, and a closed port receives none. ``port_closed(scenario,
endpoint)`` is the decision for it. The loop of the port reads it, and not each
request. It goes through ``targets`` like everything else here. Each provider
port has such a loop: a gRPC port, an ``http`` port and a ``ws`` port.
"""

import random
from dataclasses import dataclass

from provider_simulator.domain.endpoint import Endpoint
from provider_simulator.domain.provider import Provider


@dataclass(frozen=True)
class Verdict:
    kind: str  # none | down | hang | drop | rate_limit | error
    status: int = 200
    # An integer for every interface but GraphQL, which reads a string (the
    # ``extensions.code`` of its error, or "" for an error with none).
    error_code: int | str = 0
    error_message: str = ""
    drop_at: str = "before_headers"
    # rate_limit kind only: the plain-text body the JSON-RPC listener sends.
    # REST/Tendermint/gRPC keep building their rate_limit shape from
    # error_code/error_message above — only jsonrpc.py reads this field.
    rate_limit_body: str = ""
    # rate_limit kind only, GraphQL listener only: "status" is the HTTP 429 with
    # plain text, and "body" is a 200 with a RESOURCE_EXHAUSTED error. The status
    # of the verdict stays 429 either way: the listener decides what to send.
    rate_limit_style: str = "status"
    # error kind only, GraphQL listener only: the whole reply body, or None for the
    # error that the listener builds.
    error_body: object = None


NONE_VERDICT = Verdict(kind="none")
_NONE = NONE_VERDICT  # backward-compatible module-private alias


def targets(scenario: dict, endpoint: Endpoint) -> bool:
    """Does this scenario block apply to this endpoint?

    The ONE answer to that question. Both filters AND together, and either one
    left as ``None`` means "no opinion", so a block with neither targets every
    endpoint exactly as it did before ``ports`` existed.

    Exported rather than inlined into ``resolve_mode`` because it is not the only
    caller: the control API asks it which endpoints a block names. The gRPC
    listener once asked it a second time for ``corruption_mode``, with a copy of
    the rule that read ``transports`` and never learned about ``ports``. Since
    gRPC went into ``Listener.serve``, one answer of ``resolve_mode`` gates the
    mode, the latency and the corruption of every interface.
    """
    transports = scenario.get("transports")
    ports = scenario.get("ports")
    return (transports is None or endpoint.transport in transports) and (ports is None or endpoint.port in ports)


def port_closed(scenario: dict, endpoint: Endpoint) -> bool:
    """Does this scenario block close this endpoint's port?

    ``port_closed`` is the one mode that is not a Verdict. A Verdict says what
    to answer a request that arrived, and a closed port receives none: the loop
    of the port reads this function and stops the endpoint's server instead (see
    ``provider_simulator/port_gate.py``). It honours the same ``transports`` and
    ``ports`` filters as every other mode, through ``targets``.

    ``ladder`` has no branch for the mode on purpose. A request can still reach
    a targeted endpoint in the moment between the scenario being written and the
    server stopping. That request arrived at a port that was still open, so it
    is answered as an open port answers.
    """
    return scenario.get("mode") == "port_closed" and targets(scenario, endpoint)


def slow_down(scenario: dict, endpoint: Endpoint) -> str | None:
    """The style of the HTTP/2 slow-down that this scenario block puts on this endpoint's port, or None.

    ``http2_slow_down`` is a state of a gRPC port, as ``port_closed`` is: the
    loop of the port reads this function and serves the port with a server that
    answers each call with the HTTP/2 error code ENHANCE_YOUR_CALM, in the style
    of ``slow_down_style``. It honours the ``transports`` and ``ports`` filters
    through ``targets``. Only a gRPC endpoint ('http2') can be slowed this way.
    """
    if scenario.get("mode") == "http2_slow_down" and endpoint.transport == "http2" and targets(scenario, endpoint):
        return str(scenario.get("slow_down_style") or "rst_stream")
    return None


def resolve_mode(scenario: dict, endpoint: Endpoint, provider: Provider) -> tuple[bool, str]:
    """Apply the transports filter and the fail_first_n window; return
    ``(targeted, effective_mode)``.

    This is the only stateful step of the policy: a targeted request under an
    active ``fail_first_n`` advances the provider's counter, so call it exactly
    once per request. An untargeted endpoint neither faults nor advances the
    window — its effective mode is always ``success``.
    """
    targeted = targets(scenario, endpoint)

    mode = scenario.get("mode", "success")
    fail_first_n = scenario.get("fail_first_n", 0)
    if fail_first_n > 0 and targeted:
        # Only targeted endpoints burn the window; once past N, switch to then_mode.
        if provider.consume_fail() > fail_first_n:
            mode = scenario.get("then_mode", "success")

    if not targeted:
        return False, "success"
    return True, mode


def ladder(mode: str, scenario: dict) -> Verdict:
    """Map an effective mode to its fault Verdict (pure — no window state).

    ``error_probability`` still rolls here: a ``success`` mode can turn into an
    error Verdict probabilistically, matching the legacy ladder order.
    """
    if mode == "down":
        return Verdict(kind="down")
    if mode == "hang":
        return Verdict(kind="hang")
    if mode == "drop_connection":
        return Verdict(kind="drop", drop_at=scenario.get("drop_at", "before_headers"))
    if mode == "rate_limit":
        return Verdict(
            kind="rate_limit",
            status=429,
            error_code=429,
            error_message="Too many requests",
            rate_limit_body=scenario.get(
                "rate_limit_body",
                "Rate limit exceeded. Reduce your request rate, or use an API key for a higher limit.",
            ),
            rate_limit_style=scenario.get("rate_limit_style", "status"),
        )
    if mode == "error" or random.random() < scenario.get("error_probability", 0.0):
        return Verdict(
            kind="error",
            status=scenario.get("http_status", 200),
            error_code=scenario.get("error_code", -32000),
            error_message=scenario.get("error_message", "Internal error"),
            error_body=scenario.get("error_body"),
        )
    return NONE_VERDICT


def decide(scenario: dict, endpoint: Endpoint, provider: Provider) -> Verdict:
    """Return the fault Verdict for one request on ``endpoint`` of ``provider``.

    ``scenario`` is a ScenarioConfig snapshot dict. Pure except for advancing the
    provider's fail_first_n counter on a targeted endpoint.
    """
    targeted, mode = resolve_mode(scenario, endpoint, provider)
    if not targeted:
        return NONE_VERDICT
    return ladder(mode, scenario)
