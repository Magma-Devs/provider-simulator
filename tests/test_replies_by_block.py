"""
A list of replies for one method and one block height (MAG-6283).

A caller that reads the same block from a provider twice, with no wait between
the two reads, needs a provider whose answer changes from the first read to the
second. A test cannot change a canned reply in that time. A plain call counter
does not help either: a router calls the same method on every provider by
itself, and its own calls would use the count up.

So a ``responses`` entry can hold ``by_block``: for one block height, a list of
replies. The first call for that height gets the first reply, the second call
the second, and the last reply repeats from then on. A call for another height,
or for a named tag such as ``latest``, gets the normal reply of the method and
does not move the list.

What they cover
---------------
    1. the replies come in the order of the list, and the last one repeats.
    2. a call for another height, for a named tag, or of another method
       does not move the list.
    3. an empty entry is the normal reply of the method.
    4. an entry can be an error, with its own HTTP status.
    5. two heights have two lists, and two providers have two positions.
    6. a call that gets a fault does not move the list.
    7. a new ``responses`` write, and a reset, start the list again.
    8. a height is written in decimal or in hex, in any letter case.
    9. what the control API refuses, so a list that reaches no reply is
       never stored.

Runs against the shared in-process simulator (see conftest.py).

Run with:
  pytest tests/test_replies_by_block.py -v
"""

import json
import urllib.error
import urllib.request

import pytest

from provider_simulator.topology import port_of

_P1 = f"http://127.0.0.1:{port_of('eth-sim', '1')}"
_P2 = f"http://127.0.0.1:{port_of('eth-sim', '2')}"

_BLOCK = "0x1312CF8"  # 20_000_000 - 8: a block below the head of the chain
_OTHER_BLOCK = "0x1312CF7"
_HASH_A = "0x" + "a" * 64  # the hash of the block that every provider holds
_HASH_B = "0x" + "b" * 64
_HASH_C = "0x" + "c" * 64


def _block(block_hash: str) -> dict:
    return {"result": {"hash": block_hash}}


def _post(url: str, body: dict) -> tuple[int, dict | str]:
    data = json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            raw, status = resp.read(), resp.status
    except urllib.error.HTTPError as e:
        raw, status = e.read(), e.code
    try:
        return status, json.loads(raw) if raw else {}
    except json.JSONDecodeError:
        return status, raw.decode()


def _rpc(url: str, method: str, params: list | None = None) -> tuple[int, dict]:
    status, body = _post(url, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params or []})
    assert isinstance(body, dict), body
    return status, body


def _hash_at(url: str, block: str) -> str:
    """The hash that the provider answers for one block."""
    status, body = _rpc(url, "eth_getBlockByNumber", [block, False])
    assert status == 200 and "result" in body, body
    return body["result"]["hash"]


def _set(sim: dict, provider: str, scenario: dict) -> tuple[int, dict | str]:
    return _post(sim["control"] + "/scenario", {"providers": {provider: scenario}})


def _by_block(sim: dict, provider: str, by_block: dict, method: str = "eth_getBlockByNumber") -> None:
    status, body = _set(sim, provider, {"responses": {method: {"by_block": by_block}}})
    assert status == 200, body


@pytest.fixture(autouse=True)
def clean_state(sim):
    _post(sim["control"] + "/reset/all", {})
    yield
    _post(sim["control"] + "/reset/all", {})


class TestTheRepliesComeInOrder:

    @pytest.mark.timeout(10)
    def test_each_call_gets_the_next_reply_and_the_last_one_repeats(self, sim):
        _by_block(sim, "eth-sim:1", {_BLOCK: [_block(_HASH_B), _block(_HASH_C)]})

        assert [_hash_at(_P1, _BLOCK) for _ in range(4)] == [_HASH_B, _HASH_C, _HASH_C, _HASH_C]

    @pytest.mark.timeout(10)
    def test_the_reply_echoes_the_block_number_as_a_normal_reply_does(self, sim):
        _by_block(sim, "eth-sim:1", {_BLOCK: [_block(_HASH_B)]})

        _, body = _rpc(_P1, "eth_getBlockByNumber", [_BLOCK, False])

        assert body["result"] == {"hash": _HASH_B, "number": _BLOCK}

    @pytest.mark.timeout(10)
    def test_an_empty_entry_is_the_normal_reply(self, sim):
        """The node that differs on the first read and matches on the second."""
        _by_block(sim, "eth-sim:1", {_BLOCK: [_block(_HASH_B), {}]})

        first, second = _hash_at(_P1, _BLOCK), _hash_at(_P1, _BLOCK)

        assert (first, second) == (_HASH_B, _HASH_A)

    @pytest.mark.timeout(10)
    def test_an_entry_can_be_an_error_with_its_own_status(self, sim):
        refused = {"error": {"code": -32000, "message": "header not found"}, "http_status": 503}
        _by_block(sim, "eth-sim:1", {_BLOCK: [refused, {}]})

        status, body = _rpc(_P1, "eth_getBlockByNumber", [_BLOCK, False])
        assert (status, body.get("error")) == (503, refused["error"])
        assert "result" not in body

        assert _hash_at(_P1, _BLOCK) == _HASH_A

    @pytest.mark.timeout(10)
    def test_an_entry_can_be_a_block_the_provider_does_not_have(self, sim):
        _by_block(sim, "eth-sim:1", {_BLOCK: [{"result": None}, {}]})

        status, body = _rpc(_P1, "eth_getBlockByNumber", [_BLOCK, False])

        assert (status, body["result"]) == (200, None)
        assert _hash_at(_P1, _BLOCK) == _HASH_A


class TestOnlyACallForTheHeightMovesTheList:

    @pytest.mark.timeout(10)
    def test_a_call_for_another_height_gets_the_normal_reply_and_moves_nothing(self, sim):
        _by_block(sim, "eth-sim:1", {_BLOCK: [_block(_HASH_B), _block(_HASH_C)]})

        assert _hash_at(_P1, _OTHER_BLOCK) == _HASH_A
        assert _hash_at(_P1, _OTHER_BLOCK) == _HASH_A

        assert _hash_at(_P1, _BLOCK) == _HASH_B

    @pytest.mark.timeout(10)
    @pytest.mark.parametrize("tag", ["latest", "earliest", "pending", "safe", "finalized"])
    def test_a_call_for_a_named_tag_moves_nothing(self, sim, tag):
        """A router asks a provider for ``latest`` by itself, all the time."""
        _by_block(sim, "eth-sim:1", {_BLOCK: [_block(_HASH_B), _block(_HASH_C)]})

        assert _hash_at(_P1, tag) == _HASH_A

        assert _hash_at(_P1, _BLOCK) == _HASH_B

    @pytest.mark.timeout(10)
    def test_a_call_of_another_method_moves_nothing(self, sim):
        _by_block(sim, "eth-sim:1", {_BLOCK: [_block(_HASH_B), _block(_HASH_C)]})

        _rpc(_P1, "eth_blockNumber")
        _rpc(_P1, "eth_chainId")

        assert _hash_at(_P1, _BLOCK) == _HASH_B

    @pytest.mark.timeout(10)
    def test_two_heights_have_two_lists(self, sim):
        _by_block(
            sim,
            "eth-sim:1",
            {_BLOCK: [_block(_HASH_B), {}], _OTHER_BLOCK: [_block(_HASH_C), {}]},
        )

        assert _hash_at(_P1, _BLOCK) == _HASH_B
        assert _hash_at(_P1, _OTHER_BLOCK) == _HASH_C
        assert _hash_at(_P1, _BLOCK) == _HASH_A
        assert _hash_at(_P1, _OTHER_BLOCK) == _HASH_A

    @pytest.mark.timeout(10)
    def test_each_provider_has_its_own_place_in_its_own_list(self, sim):
        _by_block(sim, "eth-sim:1", {_BLOCK: [_block(_HASH_B), {}]})
        _by_block(sim, "eth-sim:2", {_BLOCK: [_block(_HASH_C), {}]})

        assert _hash_at(_P1, _BLOCK) == _HASH_B
        assert _hash_at(_P1, _BLOCK) == _HASH_A
        # Provider 2 was not called yet, so it is still at its first reply.
        assert _hash_at(_P2, _BLOCK) == _HASH_C

    @pytest.mark.timeout(10)
    def test_a_call_that_gets_a_fault_moves_nothing(self, sim):
        """The list moves when a reply is taken from it, and a fault takes none."""
        _by_block(sim, "eth-sim:1", {_BLOCK: [_block(_HASH_B), {}]})
        assert _set(sim, "eth-sim:1", {"mode": "rate_limit"})[0] == 200

        status, _ = _post(_P1, {"jsonrpc": "2.0", "id": 1, "method": "eth_getBlockByNumber", "params": [_BLOCK, False]})
        assert status == 429

        assert _set(sim, "eth-sim:1", {"mode": "success"})[0] == 200
        assert _hash_at(_P1, _BLOCK) == _HASH_B

    @pytest.mark.timeout(10)
    def test_the_rest_of_the_entry_of_the_method_still_applies(self, sim):
        """A ``result`` beside ``by_block`` is the reply for every other height,
        and what an empty entry of the list falls back to."""
        entry = {"result": {"hash": _HASH_C}, "by_block": {_BLOCK: [_block(_HASH_B), {}]}}
        assert _set(sim, "eth-sim:1", {"responses": {"eth_getBlockByNumber": entry}})[0] == 200

        assert _hash_at(_P1, _OTHER_BLOCK) == _HASH_C
        assert [_hash_at(_P1, _BLOCK) for _ in range(2)] == [_HASH_B, _HASH_C]


class TestTheListStartsAgain:

    @pytest.mark.timeout(10)
    def test_a_new_responses_write_starts_the_list_again(self, sim):
        _by_block(sim, "eth-sim:1", {_BLOCK: [_block(_HASH_B), {}]})
        assert _hash_at(_P1, _BLOCK) == _HASH_B

        _by_block(sim, "eth-sim:1", {_BLOCK: [_block(_HASH_C), {}]})

        assert [_hash_at(_P1, _BLOCK) for _ in range(2)] == [_HASH_C, _HASH_A]

    @pytest.mark.timeout(10)
    def test_a_write_of_another_field_keeps_the_place_in_the_list(self, sim):
        _by_block(sim, "eth-sim:1", {_BLOCK: [_block(_HASH_B), _block(_HASH_C)]})
        assert _hash_at(_P1, _BLOCK) == _HASH_B

        assert _set(sim, "eth-sim:1", {"latency_ms": 1})[0] == 200

        assert _hash_at(_P1, _BLOCK) == _HASH_C

    @pytest.mark.timeout(10)
    @pytest.mark.parametrize("route", ["/reset", "/reset/all"])
    def test_a_reset_removes_the_list_and_its_place(self, sim, route):
        _by_block(sim, "eth-sim:1", {_BLOCK: [_block(_HASH_B), _block(_HASH_C)]})
        assert _hash_at(_P1, _BLOCK) == _HASH_B

        assert _post(sim["control"] + route, {})[0] == 200
        assert _hash_at(_P1, _BLOCK) == _HASH_A

        # The same list again starts at its first reply.
        _by_block(sim, "eth-sim:1", {_BLOCK: [_block(_HASH_B), _block(_HASH_C)]})
        assert _hash_at(_P1, _BLOCK) == _HASH_B


class TestHowAHeightIsWritten:

    @pytest.mark.timeout(10)
    @pytest.mark.parametrize("key", ["0x1312CF8", "0x1312cf8", "19999992"])
    def test_the_key_is_decimal_or_hex_in_any_letter_case(self, sim, key):
        _by_block(sim, "eth-sim:1", {key: [_block(_HASH_B), {}]})

        # The request names the same height in each of the forms too.
        assert _hash_at(_P1, "0x1312cf8") == _HASH_B
        assert _hash_at(_P1, "0x1312CF8") == _HASH_A


class TestWhatTheControlApiRefuses:
    """A list that would be stored and reach no reply reads, to a test, as a
    provider that never changed its answer. So each of these is a 400, and the
    provider keeps answering as before."""

    def _refused(self, sim: dict, provider: str, method: str, entry: object, *, says: str) -> None:
        status, body = _set(sim, provider, {"responses": {method: entry}})
        assert status == 400, body
        assert isinstance(body, dict) and says in body["error"], body

    @pytest.mark.timeout(10)
    @pytest.mark.parametrize(
        "by_block, says",
        [
            ([_block(_HASH_B)], "must be an object"),
            ({_BLOCK: _block(_HASH_B)}, "must be a list"),
            ({_BLOCK: []}, "must hold one reply or more"),
            ({_BLOCK: ["0xbb"]}, "must be an object"),
            ({_BLOCK: [{"hash": _HASH_B}]}, "unknown key 'hash'"),
            ({_BLOCK: [{"mode": "down"}]}, "unknown key 'mode'"),
            ({_BLOCK: [{"result": {}, "error": {"code": 1, "message": "x"}}]}, "only one of"),
            ({_BLOCK: [{"http_status": 99}]}, "http_status"),
            ({"latest": [_block(_HASH_B)]}, "is not a block height"),
            ({"-1": [_block(_HASH_B)]}, "is not a block height"),
            ({"0x10": [_block(_HASH_B)], "16": [_block(_HASH_C)]}, "twice"),
        ],
    )
    def test_a_list_that_is_not_written_right(self, sim, by_block, says):
        self._refused(sim, "eth-sim:1", "eth_getBlockByNumber", {"by_block": by_block}, says=says)

        assert _hash_at(_P1, _BLOCK) == _HASH_A

    @pytest.mark.timeout(10)
    def test_a_list_beside_a_canned_body(self, sim):
        entry = {"body": {"jsonrpc": "2.0", "id": 1, "result": None}, "by_block": {_BLOCK: [_block(_HASH_B)]}}

        self._refused(sim, "eth-sim:1", "eth_getBlockByNumber", entry, says="'body' and 'by_block'")

    @pytest.mark.timeout(10)
    def test_a_method_that_names_no_block(self, sim):
        self._refused(
            sim,
            "eth-sim:1",
            "eth_blockNumber",
            {"by_block": {_BLOCK: [{"result": "0x1"}]}},
            says="eth_getBlockByNumber",
        )

    @pytest.mark.timeout(10)
    def test_a_chain_that_has_no_such_method_yet(self, sim):
        self._refused(
            sim,
            "btc-sim:1",
            "getblockhash",
            {"by_block": {"100": [{"result": "00" * 32}]}},
            says="btc",
        )

    @pytest.mark.timeout(10)
    def test_a_refused_write_changes_no_provider(self, sim):
        _by_block(sim, "eth-sim:1", {_BLOCK: [_block(_HASH_B), _block(_HASH_C)]})
        assert _hash_at(_P1, _BLOCK) == _HASH_B

        self._refused(sim, "eth-sim:1", "eth_getBlockByNumber", {"by_block": {_BLOCK: []}}, says="one reply or more")

        # The list of before is still there, and at the same place.
        assert _hash_at(_P1, _BLOCK) == _HASH_C
