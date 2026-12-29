"""The ``redirect`` setting of a REST provider (MAG-6228).

A REST provider answers a targeted request with a redirect instead of its reply.
The Location names a path that the same listener serves: a followed hop is
answered as the request it repeats, after the number of redirects that ``hops``
asks for. The history row of each request says where it was sent, its query and
its hop, so a test can read what a client sent on each hop.

The first part drives ``RestListener.serve`` with no socket. The second part
sends real requests to the shared in-process simulator (see conftest.py): the
``Location`` header, a followed hop over HTTP, and the ``tls_handshake`` row of a
client that opens TLS on a provider port.
"""

import http.client
import json
import socket
import ssl
import time

import pytest

from provider_simulator.control_api import ControlApi
from provider_simulator.domain.endpoint import Endpoint
from provider_simulator.domain.provider import Pool
from provider_simulator.domain.registry import build_registry
from provider_simulator.domain.scenario import ScenarioConfig, redirect_error
from provider_simulator.listeners import RawRequest, RestListener
from provider_simulator.listeners.ws import WsSubscriptions
from provider_simulator.topology import port_of

REST = Endpoint("rest", "http", 18551)
_LATEST = "/cosmos/base/tendermint/v1beta1/blocks/latest"
_SIMULATE = "/cosmos/tx/v1beta1/simulate"
_HOST = {"Host": "provider-simulator:18551"}


def _listener():
    provider = Pool(name="lava-sim-rest", chain="lava").add_provider("1", [REST])
    return RestListener(provider, REST), provider


def _get(path, headers=None, query=None):
    return RawRequest(verb="GET", path=path, headers={**_HOST, **(headers or {})}, query=query or {})


def _hop_path(location: str) -> str:
    """The path of a Location, as the client sends it on the next hop."""
    return "/" + location.split("://", 1)[1].split("/", 1)[1]


# ── The plan: status, Location, hops ────────────────────────────────────────


@pytest.mark.parametrize("status", [301, 302, 303, 307, 308])
def test_a_redirect_answers_its_status_and_a_location_on_the_same_host(status):
    listener, provider = _listener()
    provider.scenario.update({"redirect": {"status": status, "to": "same_host"}})
    res = listener.serve(_get(_LATEST, headers={"X-Request-Id": "abc"}))
    assert res.action == "respond"
    assert res.status == status
    assert res.reply_headers["Location"] == f"http://provider-simulator:18551/__sim_redirect/1/sabc/GET{_LATEST}"
    row = provider.log.get_history()[0]
    assert (row["status"], row["redirect_hop"], row["location"]) == ("redirect", 0, res.reply_headers["Location"])
    assert row["path"] == _LATEST
    assert row["request_id"] == "abc"


@pytest.mark.parametrize(
    ("to", "port", "location_start"),
    [
        ("same_host", None, "http://provider-simulator:18551/"),
        ("same_host", 18552, "http://provider-simulator:18552/"),
        ("subdomain", None, "http://redirect.provider-simulator:18551/"),
        ("https", None, "https://provider-simulator:18551/"),
        ("off_site", None, "http://off-site.invalid/"),
    ],
)
def test_each_target_names_its_host(to, port, location_start):
    listener, provider = _listener()
    redirect = {"status": 302, "to": to, **({"port": port} if port else {})}
    provider.scenario.update({"redirect": redirect})
    res = listener.serve(_get(_LATEST))
    assert res.reply_headers["Location"].startswith(location_start)
    assert res.reply_headers["Location"].endswith(_LATEST)


def test_the_location_carries_no_query():
    """A query that a followed hop carries is one the client added itself, such as
    the auth-query of a router's url."""
    listener, provider = _listener()
    provider.scenario.update({"redirect": {"status": 302, "to": "same_host"}})
    res = listener.serve(_get(_LATEST, query={"key": ["secret"], "request_id": ["r1"]}))
    assert "?" not in res.reply_headers["Location"]
    row = provider.log.get_history()[0]
    assert row["query"] == {"key": ["secret"], "request_id": ["r1"]}
    assert row["request_id"] == "r1"


def test_a_followed_hop_is_served_as_the_request_it_repeats():
    listener, provider = _listener()
    provider.scenario.update({"redirect": {"status": 307, "to": "same_host"}})
    first = listener.serve(_get(_LATEST))
    hop = listener.serve(_get(_hop_path(first.reply_headers["Location"]), query={"key": ["secret"]}))
    assert hop.status == 200
    assert hop.body["block"]["header"]["chain_id"] == "lava-sim"
    rows = provider.log.get_history()
    assert [row["status"] for row in rows] == ["redirect", "success"]
    assert [row["redirect_hop"] for row in rows] == [0, 1]
    # The hop keeps the request id of the first request (one the simulator chose
    # here), and its row names the template of the path it repeats.
    assert rows[1]["request_id"] == rows[0]["request_id"]
    assert isinstance(rows[1]["request_id"], int)
    assert rows[1]["method"] == rows[0]["method"] == f"GET {_LATEST}"
    assert rows[1]["path"].startswith("/__sim_redirect/1/")
    assert rows[1]["query"] == {"key": ["secret"]}
    assert rows[1]["location"] is None


def test_hops_redirects_that_many_times_then_answers():
    listener, provider = _listener()
    provider.scenario.update({"redirect": {"status": 302, "to": "same_host", "hops": 3}})
    res = listener.serve(_get(_LATEST))
    statuses = [res.status]
    while res.status == 302:
        res = listener.serve(_get(_hop_path(res.reply_headers["Location"])))
        statuses.append(res.status)
    assert statuses == [302, 302, 302, 200]
    assert [row["redirect_hop"] for row in provider.log.get_history()] == [0, 1, 2, 3]


def test_a_post_hop_records_the_body_it_carried():
    listener, provider = _listener()
    provider.scenario.update({"redirect": {"status": 307, "to": "same_host"}})
    body = b'{"tx_bytes":"AQID"}'
    first = listener.serve(RawRequest(verb="POST", path=_SIMULATE, headers=dict(_HOST), body=body))
    listener.serve(RawRequest(verb="POST", path=_hop_path(first.reply_headers["Location"]), headers=_HOST, body=body))
    rows = provider.log.get_history()
    assert [row["status"] for row in rows] == ["redirect", "success"]
    assert rows[0]["body_sha256"] == rows[1]["body_sha256"]
    assert rows[1]["body_len"] == len(body)


def test_a_route_entry_redirects_that_route_only():
    """In a ``responses`` entry the redirect leaves every other route alone, so the
    head polls of a router keep their answer."""
    listener, provider = _listener()
    provider.scenario.update({"responses": {("POST", _SIMULATE): {"redirect": {"status": 308, "to": "same_host"}}}})
    assert listener.serve(_get(_LATEST)).status == 200
    res = listener.serve(RawRequest(verb="POST", path=_SIMULATE, headers=dict(_HOST), body=b"{}"))
    assert res.status == 308


def test_a_filter_that_leaves_the_endpoint_out_redirects_nothing():
    listener, provider = _listener()
    provider.scenario.update({"redirect": {"status": 302, "to": "same_host"}, "ports": [18552]})
    assert listener.serve(_get(_LATEST)).status == 200


def test_a_redirect_waits_for_the_latency():
    listener, provider = _listener()
    provider.scenario.update({"redirect": {"status": 302, "to": "same_host"}, "latency_ms": 40})
    assert listener.serve(_get(_LATEST)).latency_ms == 40


def test_the_chosen_headers_go_on_a_redirect_and_the_location_wins():
    listener, provider = _listener()
    provider.scenario.update(
        {"redirect": {"status": 302, "to": "off_site"}, "reply_headers": {"Location": "x", "X-Chosen": "1"}}
    )
    res = listener.serve(_get(_LATEST))
    assert res.reply_headers["X-Chosen"] == "1"
    assert res.reply_headers["Location"].startswith("http://off-site.invalid/")


def test_a_request_with_no_host_header_is_sent_to_localhost_and_its_own_port():
    listener, provider = _listener()
    provider.scenario.update({"redirect": {"status": 302, "to": "same_host"}})
    res = listener.serve(RawRequest(verb="GET", path=_LATEST))
    assert res.reply_headers["Location"].startswith("http://localhost:18551/")


def test_rows_outside_a_redirect_carry_none_of_its_fields():
    listener, provider = _listener()
    listener.serve(_get(_LATEST, query={"a": ["1"]}))
    row = provider.log.get_history()[0]
    assert (row["path"], row["query"], row["redirect_hop"], row["location"]) == (None, None, None, None)


# ── The setting is checked ──────────────────────────────────────────────────


@pytest.mark.parametrize(
    "redirect",
    [
        {"status": 300, "to": "same_host"},
        {"status": 304, "to": "same_host"},
        {"status": True, "to": "same_host"},
        {"status": 302, "to": "elsewhere"},
        {"status": 302},
        {"status": 302, "to": "same_host", "hops": 0},
        {"status": 302, "to": "same_host", "hop": 2},
        {"status": 302, "to": "same_host", "port": 70000},
        {"status": 302, "to": "off_site", "port": 18552},
        "same_host",
    ],
)
def test_a_redirect_that_cannot_be_sent_is_refused(redirect):
    assert redirect_error(redirect)
    with pytest.raises(ValueError):
        ScenarioConfig().update({"redirect": redirect})


def test_a_redirect_with_a_filter_that_leaves_out_http_is_refused():
    with pytest.raises(ValueError, match="only the REST listener"):
        ScenarioConfig().update({"redirect": {"status": 302, "to": "same_host"}, "transports": ["ws"]})


# ── Over a socket ───────────────────────────────────────────────────────────


def _post_json(url: str, body: dict) -> tuple[int, dict]:
    host, _, rest = url.removeprefix("http://").partition("/")
    conn = http.client.HTTPConnection(host, timeout=5)
    conn.request("POST", "/" + rest, body=json.dumps(body), headers={"Content-Type": "application/json"})
    resp = conn.getresponse()
    return resp.status, json.loads(resp.read() or b"{}")


def _history(sim, **query) -> list:
    qs = "&".join(f"{k}={v}" for k, v in query.items())
    host = sim["control"].removeprefix("http://")
    conn = http.client.HTTPConnection(host, timeout=5)
    conn.request("GET", f"/history?{qs}")
    return json.loads(conn.getresponse().read())["history"]


@pytest.fixture
def clean_rest(sim):
    _post_json(sim["control"] + "/reset/all", {})
    yield
    _post_json(sim["control"] + "/reset/all", {})


def test_over_http_a_redirect_carries_its_location_and_the_hop_is_answered(sim, clean_rest):
    port = port_of("lava-sim-rest", "1", "rest")
    status, err = _post_json(
        sim["control"] + "/scenario",
        {
            "providers": {
                "lava-sim-rest:1": {"responses": [[["GET", _LATEST], {"redirect": {"status": 302, "to": "same_host"}}]]}
            }
        },
    )
    assert status == 200, err
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    conn.request("GET", _LATEST + "?request_id=wire-1")
    resp = conn.getresponse()
    resp.read()
    location = resp.getheader("Location")
    assert resp.status == 302
    assert location == f"http://127.0.0.1:{port}/__sim_redirect/1/swire-1/GET{_LATEST}"
    conn.request("GET", _hop_path(location))
    hop = conn.getresponse()
    assert hop.status == 200
    assert json.loads(hop.read())["block"]["header"]["chain_id"] == "lava-sim"
    rows = _history(sim, request_id="wire-1")
    assert [(row["status"], row["redirect_hop"]) for row in rows] == [("redirect", 0), ("success", 1)]


def test_the_control_api_refuses_a_redirect_on_a_provider_with_no_rest_endpoint(sim, clean_rest):
    status, body = _post_json(
        sim["control"] + "/scenario", {"providers": {"eth-sim:1": {"redirect": {"status": 302, "to": "same_host"}}}}
    )
    assert status == 400
    assert "only a REST endpoint answers with a redirect" in body["error"]


def test_the_control_api_refuses_a_redirect_under_a_method_name(sim, clean_rest):
    status, body = _post_json(
        sim["control"] + "/scenario",
        {
            "providers": {
                "eth-sim:1": {"responses": {"eth_blockNumber": {"redirect": {"status": 302, "to": "same_host"}}}}
            }
        },
    )
    assert status == 400
    assert "under a method name" in body["error"]


def test_the_control_api_refuses_a_bad_redirect_in_a_route_entry(sim, clean_rest):
    status, body = _post_json(
        sim["control"] + "/scenario",
        {
            "providers": {
                "lava-sim-rest:1": {"responses": [[["GET", _LATEST], {"redirect": {"status": 302, "to": "x"}}]]}
            }
        },
    )
    assert status == 400
    assert "redirect.to" in body["error"]


@pytest.mark.timeout(10)
def test_a_tls_handshake_on_a_provider_port_is_recorded_and_closed(sim, clean_rest):
    """A client that follows a redirect from http to https opens TLS on the plain
    HTTP port. The port records a ``tls_handshake`` row and closes the connection
    at once, so the client fails its handshake instead of waiting."""
    port = port_of("lava-sim-rest", "1", "rest")
    context = ssl.create_default_context()
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    started = time.monotonic()
    with socket.create_connection(("127.0.0.1", port), timeout=5) as raw:
        with pytest.raises((ssl.SSLError, ConnectionError, OSError)):
            context.wrap_socket(raw, server_hostname="provider-simulator")
    assert time.monotonic() - started < 3
    rows = [row for row in _history(sim, provider="1") if row["pool"] == "lava-sim-rest"]
    assert [(row["status"], row["port"]) for row in rows] == [("tls_handshake", port)]
    # The port still answers plain HTTP afterwards.
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    conn.request("GET", _LATEST)
    assert conn.getresponse().status == 200


# ── Where a hop goes, and what its row keeps ────────────────────────────────


def test_a_host_with_no_port_gets_a_location_with_no_port():
    listener, provider = _listener()
    provider.scenario.update({"redirect": {"status": 302, "to": "same_host"}})
    res = listener.serve(RawRequest(verb="GET", path=_LATEST, headers={"Host": "rest.example.test"}))
    assert res.reply_headers["Location"].startswith("http://rest.example.test/__sim_redirect/")


def test_a_stored_redirect_and_a_later_filter_without_http_is_refused():
    config = ScenarioConfig()
    config.update({"redirect": {"status": 302, "to": "same_host"}})
    with pytest.raises(ValueError, match="only the REST listener"):
        config.update({"transports": ["ws"]})


def test_a_route_entry_redirect_with_a_filter_without_http_is_refused():
    with pytest.raises(ValueError, match="only the REST listener"):
        ScenarioConfig().update(
            {"transports": ["ws"], "responses": {("GET", _LATEST): {"redirect": {"status": 302, "to": "same_host"}}}}
        )


def test_a_chosen_lowercase_location_is_replaced():
    listener, provider = _listener()
    provider.scenario.update(
        {"redirect": {"status": 302, "to": "off_site"}, "reply_headers": {"location": "http://elsewhere/"}}
    )
    res = listener.serve(_get(_LATEST))
    assert [name for name in res.reply_headers if name.lower() == "location"] == ["Location"]


def test_a_302_on_a_post_route_is_followed_as_the_same_route():
    listener, provider = _listener()
    provider.scenario.update(
        {"responses": {("POST", _SIMULATE): {"redirect": {"status": 302, "to": "same_host", "hops": 2}}}}
    )
    res = listener.serve(RawRequest(verb="POST", path=_SIMULATE, headers=dict(_HOST), body=b"{}"))
    statuses = [res.status]
    while res.status == 302:
        res = listener.serve(_get(_hop_path(res.reply_headers["Location"])))
        statuses.append(res.status)
    assert statuses == [302, 302, 200]
    rows = provider.log.get_history()
    assert [row["redirect_hop"] for row in rows] == [0, 1, 2]
    assert [row["method"] for row in rows] == [f"POST {_SIMULATE}", f"GET {_SIMULATE}", f"GET {_SIMULATE}"]


def test_a_hop_to_a_provider_that_is_down_keeps_its_request_id_and_hop():
    listener, provider = _listener()
    provider.scenario.update({"redirect": {"status": 302, "to": "same_host"}})
    first = listener.serve(_get(_LATEST, headers={"X-Request-Id": "down-1"}))
    provider.scenario.update({"redirect": None, "mode": "down"})
    listener.serve(_get(_hop_path(first.reply_headers["Location"])))
    rows = provider.log.get_history()
    assert [(row["status"], row["request_id"], row["redirect_hop"]) for row in rows] == [
        ("redirect", "down-1", 0),
        ("down", "down-1", 1),
    ]


@pytest.mark.timeout(10)
def test_a_connection_that_sends_nothing_is_closed_after_one_timeout(sim, clean_rest, monkeypatch):
    import server

    monkeypatch.setattr(server._RestHttpHandler, "timeout", 1)
    port = port_of("lava-sim-rest", "1", "rest")
    started = time.monotonic()
    with socket.create_connection(("127.0.0.1", port), timeout=5) as raw:
        try:
            assert raw.recv(1) == b""
        except ConnectionError:
            pass
    assert time.monotonic() - started < 1.8


# ── How a redirect is delivered ─────────────────────────────────────────────


@pytest.mark.parametrize("pause_at", ["after_headers", "mid_body"])
def test_a_pause_holds_a_redirect(pause_at):
    listener, provider = _listener()
    provider.scenario.update({"redirect": {"status": 302, "to": "same_host"}, "pause_at": pause_at, "pause_ms": 500})
    res = listener.serve(_get(_LATEST))
    assert (res.status, res.pause_at, res.pause_ms) == (302, pause_at, 500)


def test_a_corruption_mode_reaches_a_redirect_and_its_row_still_reads_redirect():
    listener, provider = _listener()
    provider.scenario.update(
        {"redirect": {"status": 302, "to": "same_host"}, "corruption_mode": "missing_field", "missing_field": "code"}
    )
    res = listener.serve(_get(_LATEST))
    assert (res.status, res.corruption_mode, res.missing_field) == (302, "missing_field", "code")
    row = provider.log.get_history()[0]
    assert (row["status"], row["location"]) == ("redirect", res.reply_headers["Location"])


def test_over_http_a_paused_and_truncated_redirect_keeps_its_status_and_location(sim, clean_rest):
    """The corruption breaks the body and the pause splits it. The status line and the
    ``Location`` stay whole, so a client can still follow the redirect."""
    port = port_of("lava-sim-rest", "1", "rest")
    status, err = _post_json(
        sim["control"] + "/scenario",
        {
            "providers": {
                "lava-sim-rest:1": {
                    "redirect": {"status": 302, "to": "same_host"},
                    "corruption_mode": "truncated",
                    "pause_at": "after_headers",
                    "pause_ms": 300,
                }
            }
        },
    )
    assert status == 200, err
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    conn.request("GET", _LATEST)
    resp = conn.getresponse()
    headers_at = time.monotonic()
    raw = resp.read()
    assert time.monotonic() - headers_at >= 0.2
    assert resp.status == 302
    assert resp.getheader("Location").startswith(f"http://127.0.0.1:{port}/__sim_redirect/1/")
    with pytest.raises(ValueError):
        json.loads(raw)


# ── A redirect that could reach no reply ────────────────────────────────────


@pytest.mark.parametrize("redirect", [{}, [], "", 0, False])
def test_an_empty_redirect_under_a_method_name_is_refused(redirect):
    api = ControlApi(build_registry(), WsSubscriptions())
    status, body = api.apply_scenario(
        {"providers": {"eth-sim:1": {"responses": {"eth_blockNumber": {"redirect": redirect}}}}}
    )
    assert status == 400
    assert "redirect" in body["error"]


def test_a_null_redirect_under_a_method_name_is_no_redirect():
    api = ControlApi(build_registry(), WsSubscriptions())
    status, body = api.apply_scenario(
        {"providers": {"eth-sim:1": {"responses": {"eth_blockNumber": {"redirect": None}}}}}
    )
    assert status == 200, body


_REST_PORT, _TENDERMINT_PORT = 29551, 29552
_BOTH = "lava-sim-rest:both"


def _api_with_a_provider_of_two_interfaces():
    """No pool of the topology serves REST beside another interface, so the provider
    that a ``ports`` filter can split is added here."""
    api = ControlApi(build_registry(), WsSubscriptions())
    api.registry.pools["lava-sim-rest"].add_provider(
        "both", [Endpoint("rest", "http", _REST_PORT), Endpoint("tendermintrpc", "http", _TENDERMINT_PORT)]
    )
    return api


_PROVIDER_REDIRECT = {"redirect": {"status": 302, "to": "same_host"}}
_ROUTE_REDIRECT = {"responses": [[["GET", _LATEST], _PROVIDER_REDIRECT]]}


@pytest.mark.parametrize("block", [_PROVIDER_REDIRECT, _ROUTE_REDIRECT])
def test_a_redirect_whose_ports_filter_names_no_rest_port_is_refused(block):
    api = _api_with_a_provider_of_two_interfaces()
    status, body = api.apply_scenario({"providers": {_BOTH: {**block, "ports": [_TENDERMINT_PORT]}}})
    assert status == 400
    assert "only a REST endpoint answers with a redirect" in body["error"]
    assert str(_TENDERMINT_PORT) in body["error"]
    for ports in ([_REST_PORT], [_REST_PORT, _TENDERMINT_PORT], None):
        status, body = api.apply_scenario({"providers": {_BOTH: {**block, "ports": ports}}})
        assert status == 200, body


@pytest.mark.parametrize("block", [_PROVIDER_REDIRECT, _ROUTE_REDIRECT])
def test_a_stored_redirect_and_a_later_ports_filter_with_no_rest_port_is_refused(block):
    api = _api_with_a_provider_of_two_interfaces()
    assert api.apply_scenario({"providers": {_BOTH: block}})[0] == 200
    status, body = api.apply_scenario({"providers": {_BOTH: {"ports": [_TENDERMINT_PORT]}}})
    assert status == 400
    assert "only a REST endpoint answers with a redirect" in body["error"]
    # The same filter is accepted by the update that clears the redirect.
    cleared = {"redirect": None, "responses": {}, "ports": [_TENDERMINT_PORT]}
    status, body = api.apply_scenario({"providers": {_BOTH: cleared}})
    assert status == 200, body


def test_a_ports_filter_of_a_wrong_shape_gets_its_own_reason():
    api = _api_with_a_provider_of_two_interfaces()
    status, body = api.apply_scenario({"providers": {_BOTH: {**_PROVIDER_REDIRECT, "ports": []}}})
    assert status == 400
    assert "ports must not be empty" in body["error"]


# ── The marker path does not depend on the scenario ─────────────────────────


def test_a_hop_is_served_by_a_provider_that_has_no_redirect_of_its_own():
    """The ``port`` of a redirect sends the hop to another provider, whose scenario
    holds no redirect. So a listener reads the marker path whatever its scenario:
    a marker read only under a redirect would answer this hop with a 404."""
    pool = Pool(name="lava-sim-rest", chain="lava")
    endpoints = [Endpoint("rest", "http", port) for port in (18551, 18552)]
    providers = [pool.add_provider(str(i), [ep]) for i, ep in enumerate(endpoints, start=1)]
    first, second = (RestListener(provider, ep) for provider, ep in zip(providers, endpoints))
    providers[0].scenario.update({"redirect": {"status": 302, "to": "same_host", "port": 18552}})
    res = first.serve(_get(_LATEST, headers={"X-Request-Id": "cross-1"}))
    assert res.reply_headers["Location"].startswith("http://provider-simulator:18552/")
    assert second.serve(_get(_hop_path(res.reply_headers["Location"]))).status == 200
    row = providers[1].log.get_history()[0]
    assert (row["status"], row["redirect_hop"], row["request_id"]) == ("success", 1, "cross-1")


# ── Only a REST port looks for a TLS handshake ──────────────────────────────


@pytest.mark.timeout(10)
@pytest.mark.parametrize(
    ("pool", "interface"),
    [("eth-sim", "jsonrpc"), ("btc-sim", "jsonrpc"), ("lava-sim-tm", "tendermintrpc"), ("sui-graphql-sim", "graphql")],
)
def test_a_port_that_is_not_rest_reads_its_connection_as_before(sim, clean_rest, pool, interface):
    """Only a REST provider answers with a redirect, so only its port looks at the first
    byte of a connection. Every other port hands the connection to ``http.server`` at
    once: the bytes of a handshake are a bad request line, with no history row."""
    port = port_of(pool, "1", interface)
    with socket.create_connection(("127.0.0.1", port), timeout=5) as raw:
        raw.sendall(b"\x16\x03\x01\x00\x05hello\r\n")
        reply = b""
        while piece := raw.recv(65536):
            reply += piece
    assert b"400" in reply
    assert [row for row in _history(sim, status="tls_handshake") if row["pool"] == pool] == []
    # The port still answers a request, and a second one on the same connection.
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "status", "query": "{ chainIdentifier }"})
    for _ in range(2):
        conn.request("POST", "/", body=body, headers={"Content-Type": "application/json"})
        resp = conn.getresponse()
        resp.read()
        assert resp.status == 200
