import pytest

from provider_simulator.chains import CHAINS, chain_for
from provider_simulator.chains.eth import EthChain
from provider_simulator.domain.quirks import EthQuirks
from provider_simulator.domain.scenario import ScenarioConfig
from stubs import ETH_ERROR_STUBS, ETH_METHOD_DEFAULTS

BASE = int(ETH_METHOD_DEFAULTS["eth_blockNumber"], 16)


def _fresh():
    return EthChain(), ScenarioConfig().snapshot(), EthQuirks().snapshot()


def test_registry_resolves_eth():
    assert isinstance(chain_for("eth"), EthChain)
    assert CHAINS["eth"].name == "eth"
    assert CHAINS["eth"].quirks_type is EthQuirks


def test_chain_for_unknown_raises():
    try:
        chain_for("dogecoin")
    except ValueError as exc:
        assert "dogecoin" in str(exc)
    else:
        raise AssertionError("unknown chain must raise")


def test_block_number_default_is_base_head():
    chain, sc, q = _fresh()
    status, body = chain.build_success({"id": 1, "method": "eth_blockNumber"}, sc, q)
    assert status == 200
    assert body["result"] == "0x1312D00"  # == BASE, upper-hex, matches legacy


def test_block_number_shifts_by_blocks_behind():
    chain = EthChain()
    sc = ScenarioConfig()
    sc.update({"blocks_behind": 5})
    status, body = chain.build_success({"id": 1, "method": "eth_blockNumber"}, sc.snapshot(), EthQuirks().snapshot())
    assert body["result"] == "0x" + format(BASE - 5, "X")


def test_get_block_by_number_echoes_explicit_hex():
    chain, sc, q = _fresh()
    req = {"id": 1, "method": "eth_getBlockByNumber", "params": ["0x100", False]}
    _, body = chain.build_success(req, sc, q)
    assert body["result"]["number"] == "0x100"


def test_get_block_by_number_latest_resolves_to_head():
    chain, sc, q = _fresh()
    req = {"id": 1, "method": "eth_getBlockByNumber", "params": ["latest", False]}
    _, body = chain.build_success(req, sc, q)
    assert body["result"]["number"] == "0x1312D00"


def test_response_override_wins():
    chain = EthChain()
    sc = ScenarioConfig()
    sc.update({"responses": {"eth_call": {"result": "0xABC"}}})
    _, body = chain.build_success({"id": 7, "method": "eth_call"}, sc.snapshot(), EthQuirks().snapshot())
    assert body["result"] == "0xABC"
    assert body["id"] == 7


def test_error_stub_override():
    chain = EthChain()
    sc = ScenarioConfig()
    sc.update({"responses": {"eth_call": {"error_stub": "revert"}}})
    status, body = chain.build_success({"id": 1, "method": "eth_call"}, sc.snapshot(), EthQuirks().snapshot())
    assert status == 200
    assert body["error"] == ETH_ERROR_STUBS["revert"]


def test_raw_error_override():
    chain = EthChain()
    sc = ScenarioConfig()
    sc.update({"responses": {"eth_call": {"error": {"code": -32099, "message": "synthetic"}}}})
    _, body = chain.build_success({"id": 1, "method": "eth_call"}, sc.snapshot(), EthQuirks().snapshot())
    assert body["error"] == {"code": -32099, "message": "synthetic"}


def test_get_logs_empty_when_range_exceeds_indexed():
    chain = EthChain()
    q = EthQuirks()
    q.update({"logs_indexed_up_to": 100, "logs_lag_mode": "empty"})
    sc = ScenarioConfig()
    sc.update({"responses": {"eth_getLogs": {"result": [{"blockNumber": "0x200"}]}}})
    req = {"id": 1, "method": "eth_getLogs", "params": [{"toBlock": "latest"}]}
    _, body = chain.build_success(req, sc.snapshot(), q.snapshot())
    assert body["result"] == []


def test_get_logs_partial_keeps_only_indexed():
    chain = EthChain()
    q = EthQuirks()
    q.update({"logs_indexed_up_to": 0x150, "logs_lag_mode": "partial"})
    sc = ScenarioConfig()
    sc.update({"responses": {"eth_getLogs": {"result": [{"blockNumber": "0x100"}, {"blockNumber": "0x200"}]}}})
    req = {"id": 1, "method": "eth_getLogs", "params": [{"toBlock": "0x300"}]}
    _, body = chain.build_success(req, sc.snapshot(), q.snapshot())
    assert body["result"] == [{"blockNumber": "0x100"}]


def test_advancing_head_moves_block_number():
    chain, sc, q = _fresh()
    chain.head.bump(10)
    _, body = chain.build_success({"id": 1, "method": "eth_blockNumber"}, sc, q)
    assert body["result"] == "0x" + format(BASE + 10, "X")
    chain.head.reset()
    _, body = chain.build_success({"id": 1, "method": "eth_blockNumber"}, sc, q)
    assert body["result"] == "0x1312D00"


def test_http_status_from_scenario():
    chain = EthChain()
    sc = ScenarioConfig()
    sc.update({"http_status": 418})
    status, _ = chain.build_success({"id": 1, "method": "eth_blockNumber"}, sc.snapshot(), EthQuirks().snapshot())
    assert status == 418


# --- a provider answers null for a block it has not reached -------------------
# A node that is behind does not fail when asked for a block above its own head.
# It answers HTTP 200 with a null result and no error field, so nothing retries
# and the caller records a gap in the chain that is not there.


def _behind(blocks: int):
    """A chain plus the scenario snapshot of ONE provider that is `blocks` behind."""
    sc = ScenarioConfig()
    sc.update({"blocks_behind": blocks})
    return EthChain(), sc.snapshot(), EthQuirks().snapshot()


def _upper(n: int) -> str:
    return "0x" + format(n, "X")


def test_block_one_above_effective_head_is_null_when_provider_is_behind():
    chain, sc, q = _behind(100)  # effective head == BASE - 100
    req = {"id": 1, "method": "eth_getBlockByNumber", "params": [hex(BASE - 99), False]}
    status, body = chain.build_success(req, sc, q)
    assert status == 200
    assert body["result"] is None
    assert "error" not in body


def test_block_at_effective_head_still_returns_a_block_when_provider_is_behind():
    chain, sc, q = _behind(100)
    at_head = hex(BASE - 100)
    status, body = chain.build_success({"id": 1, "method": "eth_getBlockByNumber", "params": [at_head, False]}, sc, q)
    assert status == 200
    assert isinstance(body["result"], dict), "a block at the head must be a block, not null"
    assert body["result"]["number"] == at_head


def test_block_far_below_effective_head_still_returns_a_block_when_provider_is_behind():
    chain, sc, q = _behind(1_000_000)
    _, body = chain.build_success({"id": 1, "method": "eth_getBlockByNumber", "params": ["0x100", False]}, sc, q)
    assert body["result"]["number"] == "0x100"


def test_block_above_chain_head_still_echoes_when_provider_is_not_behind():
    """blocks_behind of zero is untouched: the echo is what it was before."""
    chain, sc, q = _fresh()
    above = hex(BASE + 5_000)
    _, body = chain.build_success({"id": 1, "method": "eth_getBlockByNumber", "params": [above, False]}, sc, q)
    assert isinstance(body["result"], dict), "blocks_behind of zero must not take the new path"
    assert body["result"]["number"] == above


# A provider can also be set AHEAD of the chain, with a negative
# ``blocks_behind``. That is how a lying provider is modelled: it claims a head
# it cannot back up. It still has a head, so a block above THAT does not exist
# either, and the answer is the same null result.


def _ahead(blocks: int):
    """A chain plus the scenario snapshot of ONE provider that claims to be
    `blocks` ahead of the chain. ``blocks_behind`` is signed, so this passes a
    negative value — the same field, the other direction.

    Pass a non-zero number. Python has no negative zero, so ``_ahead(0)`` is
    ``_behind(0)``, which is the provider at rest and takes the carve-out rather
    than the guard. Nothing calls it with zero, and this says why it must not.
    """
    return _behind(-blocks)


def test_block_one_above_effective_head_is_null_when_provider_is_ahead():
    chain, sc, q = _ahead(50)  # effective head == BASE + 50
    req = {"id": 1, "method": "eth_getBlockByNumber", "params": [hex(BASE + 51), False]}
    status, body = chain.build_success(req, sc, q)
    assert status == 200
    assert body["result"] is None, "a block above a provider's claimed head does not exist either"
    assert "error" not in body


def test_block_at_effective_head_still_returns_a_block_when_provider_is_ahead():
    chain, sc, q = _ahead(50)
    at_head = hex(BASE + 50)
    status, body = chain.build_success({"id": 1, "method": "eth_getBlockByNumber", "params": [at_head, False]}, sc, q)
    assert status == 200
    assert isinstance(body["result"], dict), "a block at the claimed head must be a block, not null"
    assert body["result"]["number"] == at_head


def test_block_below_chain_head_still_returns_a_block_when_provider_is_ahead():
    chain, sc, q = _ahead(50)
    below = hex(BASE - 10)
    _, body = chain.build_success({"id": 1, "method": "eth_getBlockByNumber", "params": [below, False]}, sc, q)
    assert body["result"]["number"] == below


def test_a_height_far_beyond_a_claimed_head_is_null_rather_than_fabricated():
    """The shape that showed the guard was one-sided.

    Ten million blocks beyond a provider's own inflated head is the clearest
    case there is: nothing could serve it. Before the sign was removed from the
    guard this returned a complete, real-looking block object.
    """
    chain, sc, q = _ahead(50)
    absurd = hex(BASE + 10_000_000)
    status, body = chain.build_success({"id": 1, "method": "eth_getBlockByNumber", "params": [absurd, False]}, sc, q)
    assert status == 200
    assert (
        body["result"] is None
    ), "a provider claiming to be ahead still fabricated a block far beyond its own claimed head"


def test_named_tags_still_return_a_block_when_provider_is_ahead():
    """The tags shift with the CLAIMED head, so each must serve the right block.

    The height matters as much as the block. Asserting only that a block came
    back would still pass if somebody mis-signed one tag's offset on the
    negative path alone — `pending` and `finalized` are the two that carry an
    offset, so they are the two a sign error would land on.
    """
    chain, sc, q = _ahead(50)
    for tag, expected in (
        ("latest", _upper(BASE + 50)),
        ("pending", _upper(BASE + 51)),
        ("safe", _upper(BASE + 50)),
        ("finalized", _upper(BASE + 49)),
        ("earliest", "0x0"),
    ):
        _, body = chain.build_success({"id": 1, "method": "eth_getBlockByNumber", "params": [tag, False]}, sc, q)
        assert isinstance(body["result"], dict), f"{tag} must resolve to a block, not null"
        assert body["result"]["number"] == expected, tag


def test_one_provider_being_behind_does_not_change_what_its_peers_answer():
    """The chain object is shared by the pool; the scenario is per provider."""
    chain = EthChain()
    behind = ScenarioConfig()
    behind.update({"blocks_behind": 100})
    peer = ScenarioConfig()
    q = EthQuirks().snapshot()
    asked = hex(BASE - 50)  # above the behind provider's head, below the peer's
    req = {"id": 1, "method": "eth_getBlockByNumber", "params": [asked, False]}
    _, behind_body = chain.build_success(req, behind.snapshot(), q)
    _, peer_body = chain.build_success(req, peer.snapshot(), q)
    assert behind_body["result"] is None
    assert isinstance(peer_body["result"], dict), "the peer is at the head and must answer a block"
    assert peer_body["result"]["number"] == asked


def test_named_tags_still_return_a_block_when_provider_is_behind():
    """`pending` resolves ABOVE the effective head and must still be a block."""
    chain, sc, q = _behind(100)
    for tag, expected in (
        ("latest", _upper(BASE - 100)),
        ("pending", _upper(BASE - 99)),
        ("safe", _upper(BASE - 100)),
        ("finalized", _upper(BASE - 101)),
        ("earliest", "0x0"),
    ):
        _, body = chain.build_success({"id": 1, "method": "eth_getBlockByNumber", "params": [tag, False]}, sc, q)
        assert isinstance(body["result"], dict), f"{tag} must resolve to a block, not null"
        assert body["result"]["number"] == expected, tag


def test_unparseable_block_parameter_still_echoes_when_provider_is_behind():
    chain, sc, q = _behind(100)
    _, body = chain.build_success({"id": 1, "method": "eth_getBlockByNumber", "params": ["not-a-block", False]}, sc, q)
    assert body["result"]["number"] == "not-a-block"


# --- a frozen head: one block while the chain head moves ------------------------
# blocks_behind keeps a distance from the head, so the provider moves with it.
# frozen_head names the block itself, so the provider stands still.


def test_a_frozen_head_answers_its_block_while_the_chain_head_moves():
    chain = EthChain()
    sc = ScenarioConfig()
    sc.update({"frozen_head": BASE + 2})
    frozen, q = sc.snapshot(), EthQuirks().snapshot()
    chain.head.bump(10)

    _, body = chain.build_success({"id": 1, "method": "eth_blockNumber"}, frozen, q)
    assert body["result"] == _upper(BASE + 2)
    _, body = chain.build_success({"id": 1, "method": "eth_getBlockByNumber", "params": ["latest", False]}, frozen, q)
    assert body["result"]["number"] == _upper(BASE + 2)
    above = {"id": 1, "method": "eth_getBlockByNumber", "params": [hex(BASE + 3), False]}
    _, body = chain.build_success(above, frozen, q)
    assert body["result"] is None, "a block above the frozen head does not exist for this provider"

    _, body = chain.build_success({"id": 1, "method": "eth_blockNumber"}, ScenarioConfig().snapshot(), q)
    assert body["result"] == _upper(BASE + 10), "a provider with no frozen head answers the moving head"


def test_a_provider_frozen_at_block_zero_answers_block_zero_for_every_named_tag_but_pending():
    """frozen_head=0 is a valid setting. The block before block 0 does not exist, so
    'finalized' is block 0 as well, never the quantity 0x-1."""
    sc = ScenarioConfig()
    sc.update({"frozen_head": 0})
    frozen, q = sc.snapshot(), EthQuirks().snapshot()
    chain = EthChain()
    for tag in ("latest", "safe", "finalized", "earliest"):
        request = {"id": 1, "method": "eth_getBlockByNumber", "params": [tag, False]}
        _, body = chain.build_success(request, frozen, q)
        assert body["result"]["number"] == "0x0", tag


# ── A pruned node: the earliest_block quirk ────────────────────────────────────

EARLIEST = BASE - 1_000  # a pruned node that keeps the last 1,000 blocks


def _pruned(earliest: int = EARLIEST):
    q = EthQuirks()
    q.update({"earliest_block": earliest})
    return EthChain(), ScenarioConfig().snapshot(), q.snapshot()


def test_earliest_resolves_to_the_earliest_block_of_a_pruned_node():
    """The router's archive check asks for `earliest` and expects block 0."""
    chain, sc, q = _pruned()
    _, body = chain.build_success({"id": 1, "method": "eth_getBlockByNumber", "params": ["earliest", False]}, sc, q)
    assert body["result"]["number"] == _upper(EARLIEST)


def test_a_pruned_node_answers_null_for_a_block_below_its_earliest_and_serves_the_rest():
    chain, sc, q = _pruned()
    for asked, held in ((hex(EARLIEST - 1), False), ("0x0", False), (hex(EARLIEST), True), (hex(BASE), True)):
        _, body = chain.build_success({"id": 1, "method": "eth_getBlockByNumber", "params": [asked, False]}, sc, q)
        if held:
            assert body["result"]["number"] == asked, asked
        else:
            assert body["result"] is None, f"{asked} is below the earliest block, so the node no longer holds it"
    for tag in ("latest", "safe", "finalized", "pending"):
        _, body = chain.build_success({"id": 1, "method": "eth_getBlockByNumber", "params": [tag, False]}, sc, q)
        assert isinstance(body["result"], dict), f"{tag} names the head, which a pruned node holds"


def test_a_pruned_node_fails_a_state_read_below_its_earliest_block():
    """Each state read, with its block parameter at its own position."""
    chain, sc, q = _pruned()
    old, recent = hex(EARLIEST - 1), hex(EARLIEST)
    address = "0x" + "a" * 40
    for method, prefix in (
        ("eth_getBalance", [address]),
        ("eth_getCode", [address]),
        ("eth_getTransactionCount", [address]),
        ("eth_call", [{"to": address, "data": "0x"}]),
        ("eth_estimateGas", [{"to": address, "data": "0x"}]),
        ("eth_getStorageAt", [address, "0x0"]),
        ("eth_getProof", [address, []]),
    ):
        _, body = chain.build_success({"id": 7, "method": method, "params": prefix + [old]}, sc, q)
        assert body == {"jsonrpc": "2.0", "id": 7, "error": ETH_ERROR_STUBS["pruned_state"]}, method
        for held in (recent, "latest", "earliest", {"blockNumber": recent}):
            _, body = chain.build_success({"id": 7, "method": method, "params": prefix + [held]}, sc, q)
            assert "error" not in body, f"{method} at {held!r} is a height the node holds"


@pytest.mark.parametrize("scenario", [{}, {"blocks_behind": 7}, {"frozen_head": BASE - 3}], ids=str)
@pytest.mark.parametrize("below_head", [0, 1, 2])
def test_a_tag_and_the_number_it_stands_for_answer_the_same_on_a_pruned_node(scenario, below_head):
    """`finalized` is one block below the head. On a node that keeps only its head that
    block is gone, by its tag as by its number, in a block read and in a state read."""
    head = scenario.get("frozen_head", BASE - scenario.get("blocks_behind", 0))
    earliest = head - below_head
    chain, _, q = _pruned(earliest)
    config = ScenarioConfig()
    config.update(scenario)
    sc = config.snapshot()

    def block(asked):
        _, body = chain.build_success({"id": 1, "method": "eth_getBlockByNumber", "params": [asked, False]}, sc, q)
        return None if body["result"] is None else int(body["result"]["number"], 16)

    def balance(asked):
        _, body = chain.build_success({"id": 1, "method": "eth_getBalance", "params": ["0x" + "a" * 40, asked]}, sc, q)
        return body.get("error")

    heights = {"latest": head, "safe": head, "finalized": head - 1, "earliest": earliest}
    for tag, height in heights.items():
        held = height >= earliest
        assert block(tag) == block(hex(height)) == (height if held else None), tag
        for asked in (tag, hex(height), {"blockNumber": tag}, {"blockNumber": hex(height)}):
            assert balance(asked) == (None if held else ETH_ERROR_STUBS["pruned_state"]), (tag, asked)
    # No block has this number yet, so only the tag has an answer.
    assert block("pending") == head + 1
    assert balance("pending") is None


def test_an_eip1898_block_object_below_the_earliest_block_is_pruned_too():
    chain, sc, q = _pruned()
    req = {"id": 1, "method": "eth_getBalance", "params": ["0x" + "a" * 40, {"blockNumber": hex(EARLIEST - 1)}]}
    _, body = chain.build_success(req, sc, q)
    assert body["error"] == ETH_ERROR_STUBS["pruned_state"]
    by_hash = {"id": 1, "method": "eth_getBalance", "params": ["0x" + "a" * 40, {"blockHash": "0x" + "b" * 64}]}
    _, body = chain.build_success(by_hash, sc, q)
    assert "error" not in body, "a block hash names no height the simulator can compare"


def test_a_per_method_error_still_wins_over_the_pruned_node():
    chain = EthChain()
    sc = ScenarioConfig()
    sc.update({"responses": {"eth_getBalance": {"error": {"code": -32005, "message": "limit exceeded"}}}})
    _, _, q = _pruned()
    req = {"id": 1, "method": "eth_getBalance", "params": ["0x" + "a" * 40, hex(EARLIEST - 1)]}
    _, body = chain.build_success(req, sc.snapshot(), q)
    assert body["error"]["code"] == -32005


def test_without_the_quirk_every_height_is_served_as_by_an_archive_node():
    chain, sc, q = _fresh()
    _, body = chain.build_success({"id": 1, "method": "eth_getBlockByNumber", "params": ["earliest", False]}, sc, q)
    assert body["result"]["number"] == "0x0"
    _, body = chain.build_success({"id": 1, "method": "eth_getBalance", "params": ["0x" + "a" * 40, "0x0"]}, sc, q)
    assert "error" not in body
