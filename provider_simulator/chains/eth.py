"""Ethereum chain — success-path response building plus the advancing head.

Reimplements the ETH success path (today in ``handlers_eth.handle``) against the
redesigned domain shapes: the per-method overrides, ``blocks_behind``,
``frozen_head`` and ``http_status`` come from the ScenarioConfig snapshot;
``logs_indexed_up_to`` and ``logs_lag_mode`` come from the EthQuirks snapshot; the
head lives on this chain instance instead of a module global.

The provider's own head is ``reported_head``: the block of ``frozen_head`` when one
is set, otherwise the chain head shifted by ``blocks_behind``.

Method-specific behaviour:
- ``eth_blockNumber`` — reports the provider's own head (unless a response
  override pins a result). Static head + blocks_behind 0 = ``0x1312D00``.
- ``eth_getBlockByNumber`` — echoes the requested block number so the router's
  pruning verification sees it; the named tags resolve to the provider's own
  head. A provider whose own head is not the chain head answers ``null`` for a
  numeric block above its own head. A real node that has not reached a block
  does not fail: it answers HTTP 200 with a null result and no error field, the
  router does not classify that as a failure and does not retry, and the caller
  records a gap in the chain that is not there. Reproducing that symptom is why
  this exists. ``blocks_behind`` is signed, so this covers both directions: a
  provider that is behind, and one set AHEAD with a negative value, which is how
  a provider that claims a head it cannot back up is modelled. Both have a head,
  and a block above either one does not exist.
  A provider on the chain head is left exactly as it was — the guard below is
  the first thing tested, so a provider at rest never takes the new path,
  because the router's pruning verification asks it for block 0 and must get a
  block.
- ``eth_getLogs`` — models head-fresh-but-logs-lagged: when the query's upper
  bound exceeds ``logs_indexed_up_to``, return no logs (``empty``) or only the
  indexed ones (``partial``).
- The ``earliest_block`` quirk models a pruned node. ``earliest`` resolves to
  that height instead of block 0, ``eth_getBlockByNumber`` answers ``null`` for
  a block below it, and a state read (``_STATE_READ_BLOCK_PARAM``) at a height
  below it answers geth's ``missing trie node``. A tag is compared by the height
  it stands for, so it answers as that number does. The router's archive
  check asks for ``earliest`` and expects block 0, so it fails. The base
  pruning check of the spec asks for a minimum distance between ``earliest``
  and the head (128 blocks on ETH1), so a height within that distance of the
  head fails that check too. Every other check, and every relay at a recent
  height, is answered as before. A
  per-method ``error`` still wins, and the quirk wins over a per-method
  ``result``: a pruned node has no state to answer an old height with.
"""

from provider_simulator.chains.base import AdvancingHead, Chain, reported_head
from provider_simulator.domain.quirks import EthQuirks
from stubs import ETH_ERROR_STUBS, ETH_METHOD_DEFAULTS


def _hex_upper(n: int) -> str:
    """Upper-case hex ("0x" + uppercase digits), matching the legacy stub values."""
    return "0x" + format(n, "X")


def _resolve_block_tag(params: list, key: str, head_int: int):
    """Resolve an eth_getLogs fromBlock/toBlock to an int, or None if unresolvable.
    Tags (latest/safe/finalized/pending) resolve to the current head."""
    if not params or not isinstance(params[0], dict):
        return None
    raw = params[0].get(key, "latest")
    if isinstance(raw, str):
        if raw in ("latest", "safe", "finalized", "pending"):
            return head_int
        try:
            return int(raw, 16) if raw.startswith("0x") else int(raw)
        except (ValueError, TypeError):
            return None
    if isinstance(raw, int):
        return raw
    return None


def _parse_block_number(raw: object) -> int | None:
    """Parse an eth_getBlockByNumber block parameter to an int, or None when it is
    not a number at all (a named tag, or anything unparseable). Same parsing as
    ``_resolve_block_tag`` above, on a bare parameter instead of a filter dict."""
    if isinstance(raw, bool):  # bool is an int subclass; a bool is not a height
        return None
    if isinstance(raw, int):
        return raw
    if isinstance(raw, str):
        try:
            return int(raw, 16) if raw.startswith("0x") else int(raw)
        except (ValueError, TypeError):
            return None
    return None


# The position of the block parameter of each state read. A pruned node no longer
# holds the state of an old block, so it fails these reads below its earliest block.
_STATE_READ_BLOCK_PARAM = {
    "eth_getBalance": 1,
    "eth_getCode": 1,
    "eth_getTransactionCount": 1,
    "eth_call": 1,
    "eth_estimateGas": 1,
    "eth_getStorageAt": 2,
    "eth_getProof": 2,
}


def _tag_heights(head: int, earliest: int | None) -> dict[str, int]:
    """The height that each named block tag stands for, on a provider at ``head``.

    ``earliest`` is the earliest block of a pruned node, or None for an archive
    node. A block reply and a state read both take their tags from here, so a tag
    cannot name one height in the one and another height in the other."""
    return {
        "latest": head,
        "earliest": 0 if earliest is None else earliest,
        "pending": head + 1,
        "safe": head,
        # No block comes before block 0, so a provider frozen at block 0
        # reports block 0 as finalized too.
        "finalized": max(head - 1, 0),
    }


def _block_param_height(raw: object, tags: dict[str, int]) -> int | None:
    """The height a block parameter names, or None when it names none.

    ``tags`` gives the height of a named tag. An EIP-1898 object names a height
    through its ``blockNumber``; one with a ``blockHash`` names none that this
    chain can read."""
    if isinstance(raw, dict):
        raw = raw.get("blockNumber")
    if isinstance(raw, str) and raw in tags:
        return tags[raw]
    return _parse_block_number(raw)


def _entry_blocknum_le(entry: dict, threshold: int) -> bool:
    """True if entry["blockNumber"] parses to an int <= threshold (defensive)."""
    if not isinstance(entry, dict):
        return False
    raw = entry.get("blockNumber")
    if isinstance(raw, int):
        return raw <= threshold
    if isinstance(raw, str):
        try:
            return int(raw, 16) <= threshold
        except (ValueError, TypeError):
            return False
    return False


class EthChain(Chain):
    name = "eth"
    quirks_type = EthQuirks
    reads_frozen_head = True

    def __init__(self) -> None:
        self.head = AdvancingHead(int(ETH_METHOD_DEFAULTS["eth_blockNumber"], 16))

    def error_stub(self, name: str) -> dict:
        return ETH_ERROR_STUBS[name]

    def build_success(self, request: dict, scenario: dict, quirks: dict, interface: str = "") -> tuple[int, dict]:
        req_id = request.get("id", 1)
        method = request.get("method", "unknown")
        params = request.get("params", [])
        responses = scenario.get("responses") or {}
        method_cfg = responses.get(method) or responses.get("default", {})

        # Per-method error override (named catalogue or raw envelope).
        err = None
        if "error_stub" in method_cfg:
            err = self.error_stub(method_cfg["error_stub"])
        elif "error" in method_cfg:
            err = method_cfg["error"]
        if err is not None:
            return method_cfg.get("http_status", 200), {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": err,
            }

        # One read of the head per request, so every method of the reply sees the
        # same height while the head advances at a rate.
        head = self.head.current()
        effective_head = reported_head(head, scenario)
        earliest = quirks.get("earliest_block")
        tags = _tag_heights(effective_head, earliest)

        position = _STATE_READ_BLOCK_PARAM.get(method)
        if earliest is not None and position is not None and isinstance(params, list) and len(params) > position:
            height = _block_param_height(params[position], tags)
            if height is not None and height < earliest:
                return 200, {"jsonrpc": "2.0", "id": req_id, "error": self.error_stub("pruned_state")}

        result = method_cfg.get("result", ETH_METHOD_DEFAULTS.get(method, "0x1"))

        if method == "eth_blockNumber" and "result" not in method_cfg:
            result = _hex_upper(effective_head)

        if method == "eth_getBlockByNumber" and isinstance(result, dict) and params:
            named = {tag: _hex_upper(height) for tag, height in tags.items()}
            # Only a NUMERIC parameter can be above the head. Every named tag is
            # already resolved against the shifted height, so "latest" on a
            # provider that is behind means that provider's latest, not the
            # chain's, and asking for it must still return a block. No tag needs
            # excluding by name: none of the five parses as a number, so
            # _parse_block_number returns None for each. That is what keeps them
            # out, so a test covers every tag rather than trusting this comment.
            # A provider that claims to be AHEAD still has a head, and a block
            # above it does not exist either. ``blocks_behind`` is signed: a
            # negative value moves the provider's head UP, so effective_head
            # already carries the right boundary for both directions and the
            # comparison below needs no sign of its own. A frozen head is a
            # head too: a block above it does not exist for this provider.
            #
            # A provider on the chain head is the one case left alone, and that
            # is deliberate. It keeps answering for any height, because the
            # router's pruning verification asks for block 0 and must receive a
            # block. A provider frozen at the chain head is on the chain head
            # until the head moves, so it answers as its peers do until then.
            above_head = False
            if effective_head != head and isinstance(params[0], (str, int)):
                requested = _parse_block_number(params[0])
                above_head = requested is not None and requested > effective_head
            # A pruned node no longer holds a block below its earliest one. A tag is
            # compared by its height, as in a state read: ``finalized`` is one block
            # below the head, so it is gone from a node that keeps only its head.
            pruned = False
            if earliest is not None and isinstance(params[0], (str, int)):
                requested = _block_param_height(params[0], tags)
                pruned = requested is not None and requested < earliest
            if above_head or pruned:
                # HTTP 200, no error field. Above the head that is the false-gap
                # symptom; below a pruned node's earliest block the block is gone.
                result = None
            else:
                result = dict(result)
                result["number"] = named.get(params[0], params[0])

        if method == "eth_getLogs":
            logs_indexed = quirks.get("logs_indexed_up_to")
            if logs_indexed is not None:
                to_block = _resolve_block_tag(params, "toBlock", effective_head)
                if to_block is not None and to_block > logs_indexed:
                    mode = quirks.get("logs_lag_mode", "empty")
                    if mode == "partial" and isinstance(result, list):
                        result = [e for e in result if _entry_blocknum_le(e, logs_indexed)]
                    else:
                        result = []

        return scenario.get("http_status", 200), {"jsonrpc": "2.0", "id": req_id, "result": result}
