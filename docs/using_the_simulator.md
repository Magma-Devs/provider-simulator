# Using the Provider Simulator

This doc covers **how to drive the simulator once it's deployed**. For first-time deploy / verification, see [`new_server_setup.md`](new_server_setup.md). For the exhaustive JSON-RPC curl catalogue, see [`curl_reference.md`](curl_reference.md). For the gRPC quickstart, see [`using_grpc.md`](using_grpc.md).

## URLs

```bash
# replace with the BASE_DOMAIN of your server (config/base-domain.env)
export SIM_CONTROL_URL="https://sim-control.victoria.magmadevs.com"
export SIM_ROUTER_URL="https://eth-sim-jsonrpc.victoria.magmadevs.com"
export SIM_GRPC_URL="lava-sim-grpc.victoria.magmadevs.com:443"
```

Local (port-forwarded) equivalents:

```bash
export SIM_CONTROL_URL="http://localhost:19000"
# Primary tier (pids 1-3, shared ProviderState across surfaces):
#   JSON-RPC      : 18545 / 18546 / 18547
#   gRPC          : 18548 / 18549 / 18550
#   REST          : 18551 / 18552 / 18553
#   Tendermint-RPC: 18554 / 18555 / 18556
#   WebSocket     : 18557 / 18558 / 18559
# Backup tier (distinct pid per surface, independent ProviderState):
#   JSON-RPC      : pids  4- 6 → 18560 / 18561 / 18562
#   gRPC          : pids  7- 9 → 18563 / 18564 / 18565
#   REST          : pids 10-12 → 18566 / 18567 / 18568
#   Tendermint-RPC: pids 13-15 → 18569 / 18570 / 18571
#   WebSocket     : pids 16-18 → 18572 / 18573 / 18574
```

## Primary vs backup pools

Primary provider ids `1-3` are wired to the smart-router as **primary** providers across every surface (one `ProviderState` per pid backs JSON-RPC + gRPC + REST + TM + WS at the same time — a `/scenario` POST on pid `1` reconfigures every primary transport). Backup pids `4-18` are wired with `is_backup: true` and form **per-surface backup pools** — each surface gets its own pid range and its own independent `ProviderState` per pid so the backup tiers can be configured without colliding with each other or with the primary.

| Surface | Primary pids | Primary ports | Backup pids | Backup ports |
|---|---|---|---|---|
| JSON-RPC | 1, 2, 3 | 18545-18547 | 4, 5, 6 | 18560-18562 |
| gRPC | 1, 2, 3 | 18548-18550 | 7, 8, 9 | 18563-18565 |
| REST | 1, 2, 3 | 18551-18553 | 10, 11, 12 | 18566-18568 |
| Tendermint-RPC | 1, 2, 3 | 18554-18556 | 13, 14, 15 | 18569-18571 |
| WebSocket | 1, 2, 3 | 18557-18559 | 16, 17, 18 | 18572-18574 |

From the simulator's point of view every pool is identical — same handler module per surface, same `ProviderState` shape, same `/scenario` payload shape. Tier is a router-side concept: the smart-router consults a surface's backup pool only after that surface's primary pool is exhausted on a given request (`PairingListEmptyError` → backup fallback in `consumer_session_manager.go:826`). The simulator's job is to expose listeners that the router-side `is_backup: true` flag in `values_sim.yml` can route to.

This means `sim_control.set_scenario({"4": {"mode": "down"}, ...})` works exactly the same way as for primaries — set fault modes per backup pid to drive that surface's backup-tier resilience tests.

```bash
# all JSON-RPC primaries down, all JSON-RPC backups healthy
# → drives a JSON-RPC backup-tier activation
curl -s -X POST "$SIM_CONTROL_URL/scenario" -H "Content-Type: application/json" \
  -d '{"providers":{"1":{"chain_family":"eth","mode":"down"},"2":{"chain_family":"eth","mode":"down"},"3":{"chain_family":"eth","mode":"down"},
                    "4":{"chain_family":"eth","mode":"success"},"5":{"chain_family":"eth","mode":"success"},"6":{"chain_family":"eth","mode":"success"}}}'

# gRPC-specific backup activation — primaries down on pid 1 (which also takes
# down the JSON-RPC/REST/TM/WS primaries on pid 1 because they share state),
# backup gRPC pool (pids 7-9) responds healthy.
curl -s -X POST "$SIM_CONTROL_URL/scenario" -H "Content-Type: application/json" \
  -d '{"providers":{"1":{"chain_family":"eth","mode":"down"},"2":{"chain_family":"eth","mode":"down"},"3":{"chain_family":"eth","mode":"down"},
                    "7":{"chain_family":"grpc","mode":"success"},"8":{"chain_family":"grpc","mode":"success"},"9":{"chain_family":"grpc","mode":"success"}}}'

# REST-only backup activation (pids 10-12).
curl -s -X POST "$SIM_CONTROL_URL/scenario" -H "Content-Type: application/json" \
  -d '{"providers":{"10":{"chain_family":"rest","mode":"success"},"11":{"chain_family":"rest","mode":"success"},"12":{"chain_family":"rest","mode":"success"}}}'
```

## Set a scenario

`POST /scenario` reconfigures one or more providers. Only the fields you send are updated; everything else is preserved. The same call works whether the provider is serving JSON-RPC (ETH/BTC) or gRPC — `chain_family` selects the success-branch handler.

### Minimal — one provider down

```bash
curl -si -X POST "$SIM_CONTROL_URL/scenario" -H "Content-Type: application/json" -d '{"providers":{"1":{"chain_family":"eth","mode":"down"}}}'
```

### Full body shape

```json
{
  "providers": {
    "1": {
      "chain_family": "eth",
      "mode": "success",
      "latency_ms": 0,
      "error_probability": 0.0,
      "error_code": -32000,
      "error_message": "Internal error",
      "http_status": 200,
      "corruption_mode": null,
      "missing_field": null,
      "blocks_behind": 0,
      "drop_at": "before_headers",
      "pause_at": null,
      "pause_ms": 0,
      "responses": { "eth_blockNumber": {"result": "0xdeadbeef"} }
    },
    "2": { "chain_family": "btc", "mode": "success" },
    "3": { "chain_family": "grpc", "mode": "rate_limit" }
  }
}
```

Every field is optional. Defaults match `ProviderState.reset_scenario()`.

## Reset state

Three reset endpoints — pick based on what you need to clear:

| Endpoint | Scenario config | History + counters |
|---|---|---|
| `POST /reset` | reset to defaults | preserved |
| `POST /history/clear` | preserved | cleared |
| `POST /reset/all` | reset to defaults | cleared |

```bash
# typical between-test cleanup
curl -s -X POST "$SIM_CONTROL_URL/reset/all"
```

> The smart-router exposes its own QoS-score reset on the debug domain (`POST https://debug.<BASE_DOMAIN>/debug/reset-scores`). The two are independent — reset both between simulator tests for proper isolation.

## Read history

`GET /history` returns the merged, time-sorted ring buffer across all providers. Every entry carries `call_order` (1 = first attempted), `correlation_group` (groups calls within a 50ms window with the same request id + method), `lava_headers` and `router_headers`.

Every row also says what the provider received:

| Field | What it holds | When it is empty |
|---|---|---|
| `headers` | Every request header, with its name as it came. A name that the request repeats keeps its last value, and two spellings that differ in case are two names. For gRPC it is the metadata of the call, and a `bytes` value of a `-bin` key is base64 text. A WebSocket frame has no headers of its own, so its row holds the headers of the upgrade request. | `{}` on the row of a pushed WebSocket event |
| `lava_headers` | The headers of `headers` whose name starts with `lava-`, in any letter case, with the same values. A router before v1.7.0 sends these. | `{}` |
| `router_headers` | The headers of `headers` whose name starts with `router-`, in any letter case, with the same values. A router of v1.7.0 or later sends these. | `{}` |
| `deadline_remaining_ms` | gRPC only: the milliseconds that the deadline of the caller had left when the call arrived. The gRPC library reports it, and the value can be some milliseconds above the deadline that the caller set. | `null` on every other interface, and on a gRPC call with no deadline |
| `grpc_status` | gRPC only: the name of the status that the simulator sent, `OK` for a reply | `null` on every other interface. On a gRPC row it is `null` in three cases: the provider still holds the call, the caller went away during the wait, or the simulator could not build the reply message |
| `body_len` | REST and GraphQL: the length in bytes of the request body. On REST it is set for a verb other than GET and HEAD. On GraphQL it is set for every request, a request with no body and a body that cannot be read included. An empty body gives 0. | `null` on every other interface, and on a REST GET or HEAD |
| `body_sha256` | REST and GraphQL: the SHA-256 of the request body, as hexadecimal text. A test hashes the bytes that it sent and compares. The row holds it from the moment the request arrives, so a test can read it while the provider still holds the request. | `null` on every other interface, and on a REST GET or HEAD |
| `path` | GraphQL only: the URL path that the request was sent to. A GraphQL provider answers at any path, so a test reads which one the router used. | `null` on every other interface |

`grpc_status` says what the simulator sent. It does not say that the caller received it.

On REST the `status` of a row reads `error` for any reply outside 2xx, including a refusal that a test staged on a known route with `http_status` and `body`. A 404 for a path that the simulator does not serve reads `not_found`.

The control API has no authentication. So a secret that a request carries in a header can be read from `GET /history`.

```bash
# clean isolation pattern — clear, fire, read
curl -s -X POST "$SIM_CONTROL_URL/history/clear"
curl -s -X POST "$SIM_ROUTER_URL" -H "Content-Type: application/json" -d '{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}'
curl -s "$SIM_CONTROL_URL/history" | python3 -m json.tool
```

Filters (all combinable):

```bash
curl -s "$SIM_CONTROL_URL/history?last=60"
curl -s "$SIM_CONTROL_URL/history?provider=2&status=error"
curl -s "$SIM_CONTROL_URL/history?method=eth_getBlockByNumber"
curl -s "$SIM_CONTROL_URL/history?request_id=1"
curl -s "$SIM_CONTROL_URL/history?last=120&lava_header_lava-stateful-api=true"      # a router before v1.7.0
curl -s "$SIM_CONTROL_URL/history?last=120&router_header_router-stateful-api=true"  # a router of v1.7.0 or later
curl -s "$SIM_CONTROL_URL/history?pool=<pool>&pid=1&body_sha256=<the SHA-256 of the body that you sent>&body_len=<its length>"
```

`lava_header_<name>=<value>` keeps the rows whose `lava_headers` holds `<name>` with that value, and `router_header_<name>=<value>` the rows whose `router_headers` does. `<name>` is the header name as it is written, matched in any letter case (an underscore is not read as a hyphen); the value is compared as it is written. Several such filters, of one family or of both, AND together.

`body_sha256` (hexadecimal, in any letter case) and `body_len` find the rows of one request body: a row must equal each filter that the query gives. A `body_len` that is not an integer gets HTTP 400. Only a row that holds a body has a hash and a length: a REST request that carries a body, and each GraphQL request.

### Read the rows of one request

A caller chooses a request id. `GET /history?request_id=<id>&pool=<pool>` then returns the rows of that one request: one row for each provider that received it.

| Interface | Where the caller puts the id |
|---|---|
| `jsonrpc` | The `id` of the body. |
| `tendermintrpc`, POST | The `id` of the body. |
| `rest` | The query parameter `request_id`. The smart-router passes it on to the provider. The header `X-Request-Id`, in any letter case, works only for a caller that talks to the simulator directly: the router passes a header only when the chain spec declares it. |
| `grpc` | The field `address` of `cosmos.bank.v1beta1.Query/AllBalances`. `GetLatestBlock` and `GetNodeInfo` have an empty request, so their rows have no request id. |

Three rules:

- On REST and on gRPC, the id must not be a plain number. A REST call with no id gets a counter value of the simulator (1, 2, 3 and so on), and so does a Tendermint RPC call in the URL form. The filter compares text. So the filter for `request_id=1` matches the caller id `1` and the counter value 1. On JSON-RPC and on a Tendermint RPC POST the id is the `id` of the body, and it can be a number: choose a value that no other caller sends.
- The row of a provider-wide `down` has the method `*` and no request id on a JSON-RPC, REST, Tendermint RPC or gRPC call. The provider does not read the request. The row records `latency_ms` 0, and so does a `hang` row: the provider did not wait for the latency. Count those calls with `GET /stats`. A `down` from a `responses` entry is different: the request was read to find the entry, so its row has the method, the request id and the configured `latency_ms`.
- To prove that NO provider received a request, first send a control request with its own id and require one row or more for that id. That proves that the id travels. Then send the request under test and require zero rows for its id. This proof holds only while no provider of the pool is in the mode `down`: the row of a provider-wide `down` has no request id, so a request that reached only a `down` provider also gives zero rows for its id. With a `down` provider in the pool, the history cannot give this proof. The row of a provider-wide `down` has the method `*` on each of the five interfaces, and the smart-router polls each provider all the time, so the `down` row of the request and the `down` row of a poll look the same. Do not filter the rows of a provider-wide `down` by a method name: the filter finds no row and proves nothing.

```bash
# REST: the id is in the query string
curl -s "http://localhost:18551/cosmos/bank/v1beta1/balances/lava1probe?request_id=mytest-9c1d"
curl -s "$SIM_CONTROL_URL/history?request_id=mytest-9c1d&pool=lava-sim-rest"

# gRPC: the id is the address of AllBalances
grpcurl -plaintext -d '{"address":"mytest-7f3a"}' localhost:18548 cosmos.bank.v1beta1.Query/AllBalances
curl -s "$SIM_CONTROL_URL/history?request_id=mytest-7f3a&pool=lava-sim-grpc"
```

For the full filter catalogue and example responses, see [`curl_reference.md`](curl_reference.md#history).

## Read the provider name from a reply

Each HTTP reply of a provider names that provider in its `Content-Type` header, as the parameter `sim-provider`. The name is the one that `GET /providers` reports.

```bash
curl -si -X POST "http://localhost:18545" -H "Content-Type: application/json" -d '{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}' | grep -i '^content-type'
# Content-Type: application/json; sim-provider=EthPrimaryProvider1
```

A smart-router keeps this header value, on a reply from its cache too. So a caller behind a router can read which provider produced the reply. The reply body does not change. A reply with no `Content-Type` (`mode=down`), a gRPC reply and a WebSocket frame carry no name.

## Read aggregate stats

```bash
curl -s "$SIM_CONTROL_URL/stats" | python3 -m json.tool
# → per-provider total_calls + calls_by_status (all-time, survives ring-buffer rollover)
```

## Fault primitives across chain families

The 6 primitives below apply to every provider regardless of `chain_family`. The JSON-RPC handler dispatches via `JSONRPCHandler.do_POST`; the gRPC handler dispatches via `_apply_grpc_fault` in `handlers_grpc.py`. Behaviour is parallel by design.

| Primitive | JSON-RPC effect | gRPC effect |
|---|---|---|
| `mode=down` | HTTP 503, body never parsed | abort `UNAVAILABLE` |
| `mode=hang` | accept request, sleep 30s, close | accept, `await asyncio.sleep(30)`, abort `CANCELLED` |
| `mode=drop_connection` | close socket at `drop_at` point | initial metadata (the chosen `reply_headers`, else empty) then abort `UNAVAILABLE` (unary collapses `mid_body` to `after_headers`) |
| `mode=rate_limit` | HTTP 429 + JSON-RPC error body | abort `RESOURCE_EXHAUSTED` |
| `mode=error` | `http_status` + JSON-RPC error body using `error_code` / `error_message` | abort with `grpc.StatusCode` matched from `error_message` (symbolic name) or `error_code` (int) — falls back to `UNKNOWN` |
| `corruption_mode` | byte-/structural-level corruption of the JSON body (truncated / invalid_json / empty_response / missing_field / wrong_type / null_body — the whole body becomes the JSON literal `null`) | `missing_field` clears the proto field; `truncated` / `empty_response` / `invalid_proto` / `null_body` abort `UNKNOWN`; `wrong_type` aborts `INTERNAL`; `invalid_json` is refused with HTTP 400 for a provider that has only gRPC endpoints |
| `blocks_behind` | shifts `eth_blockNumber` head and named-tag block numbers; on Solana it shifts the head that the slot of each commitment sits below | decrements `block.header.height` in `GetLatestBlockResponse` |
| `frozen_head` | `eth_blockNumber` and the named-tag block numbers report this block while the head moves, and a numeric block above it is `null`. On Solana this block is the head that the slot of each commitment sits below, and no `slot_offset` moves it. Reaches only the endpoints that `transports` and `ports` target | `block.header.height` in `GetLatestBlockResponse` is this block |
| `latency_ms` | `time.sleep` before responding | `await asyncio.sleep` before responding |
| `pause_at` / `pause_ms` | send the reply's start, hold, then send the rest, with the whole body's `Content-Length` throughout. `mid_body` splits the body in half; `after_headers` holds before any body. A body-less reply (`empty_response`, or a REST `HEAD`) has no midpoint, so `mid_body` degrades to `after_headers` rather than doing nothing | **not supported.** gRPC has its own performer with no pause branch. A pause scoped away from the `http` transport is REFUSED rather than ignored, so this cannot be reached by accident |
| `error_probability` | random `mode=error` per request | random gRPC abort per request |
| `reply_headers` | adds the chosen headers to each reply that has a status line: a success, a fault, the bodiless 503 of `down`, and the headers that `drop_connection` sends before it cuts. On a WebSocket endpoint, the answer to the upgrade carries them (the 101 reply or a refusal), and a frame does not. A chosen header replaces the simulator's own header of the same name, such as `Date` | the header metadata of each reply, with the names in lowercase. A status with them comes as two HEADERS frames, the header metadata and then the trailer, instead of one |
| `reply_trailers` | **not supported.** Only the gRPC adapter writes trailing metadata. A block that reaches no gRPC endpoint is REFUSED rather than ignored | the trailing metadata of each reply, with the names in lowercase. A status with no `reply_headers` is one HEADERS frame, so its trailing metadata is all that it carries |
| `reply_status_details` | **not supported.** Only the gRPC adapter writes the details of a status. A block that reaches no gRPC endpoint is REFUSED rather than ignored | the details of the status of a fault: a list of `{"type_url": text, "value_base64": text}`, each one `google.protobuf.Any` whose bytes go out as they are written. They go in the trailer `grpc-status-details-bin`, inside one `google.rpc.Status` with the code and the text of the status. A reply that is a message carries none. Refused: an entry with another key, a `type_url` that is empty or that UTF-8 cannot hold, a value that is not base64, and details that are too large to arrive (the details, the `reply_trailers` and four times the longest `error_message` count as about 4,096 bytes together). An `error_message` that UTF-8 cannot hold is refused for a block that reaches a gRPC endpoint |
| `reply_encoding` | `http` only: `"gzip"` sends the body of each reply that has a body compressed, as the last step after `corruption_mode`, with `Content-Encoding: gzip` and the length of the compressed bytes. A reply with no body names no coding. A WebSocket frame does not change. Refused, also when the two settings come in two calls: a mode that sends no body (`down`, `hang`, `drop_connection`, `port_closed`) when the mode after a `fail_first_n` window sends none either, `pause_at`, a chosen `Content-Encoding` header, and a block that reaches no `http` endpoint | **not supported.** A gRPC reply does not change. A block that reaches no `http` endpoint is REFUSED rather than ignored |

The fault ladder is evaluated in the order above (first match wins). Only `latency_ms` does not short-circuit — it sleeps and then continues to the next branch.

### `mode=port_closed` is not in that table

It is not a reply, so it has no rung on the ladder. It works on each provider endpoint: `http`, `ws` and `http2`. With no `transports` filter and no `ports` filter, each port of the provider closes.

| | JSON-RPC, REST, Tendermint-RPC, WebSocket | gRPC |
|---|---|---|
| `mode=port_closed` | the simulator stops the server of the endpoint: it closes the listening socket, and it refuses a new TCP connection. Each open connection ends: a request that the provider holds gets no reply, a reply in progress is cut, and a WebSocket connection ends with no close frame. The subscriptions of a closed `ws` port leave `GET /ws/subscriptions` when their connection ends. The history gets no row, and the row of a request in flight stays as the simulator wrote it | the endpoint's gRPC server is stopped: the listening socket and every open connection are closed, and a new TCP connection is refused. No status is sent and nothing is recorded in the history |
| `mode=http2_slow_down` | **not supported.** A block that targets an endpoint that is not gRPC is REFUSED | the simulator stops the gRPC server of the endpoint and serves the port with a server that answers each call with the HTTP/2 error code ENHANCE_YOUR_CALM and no gRPC status: a RST_STREAM of the call (`slow_down_style="rst_stream"`, the default), or a GOAWAY with the text `too_many_pings` and a closed connection (`slow_down_style="goaway"`). Every call on the port is cut, reflection included, and no history row is stored. A gRPC client reports RESOURCE_EXHAUSTED for the reset and UNAVAILABLE for the GOAWAY, each with error code 11 in its text |

`mode=down` answers on an open connection: HTTP 503 on JSON-RPC, REST and Tendermint-RPC, and the status `UNAVAILABLE` on gRPC. So a router gets an answer from it. `port_closed` refuses the connection: it is the mode to use when the router must get no answer. A test chooses. The control call returns after the port has changed, in both directions, so no sleep is needed after it. A control call that asks for the state that the port already has makes no new connection check. The full list of what is refused is in the README, under `port_closed`.

## Common recipes

### Failover — one provider down

```bash
curl -s -X POST "$SIM_CONTROL_URL/reset/all"
curl -s -X POST "$SIM_CONTROL_URL/scenario" -H "Content-Type: application/json" -d '{"providers":{"1":{"chain_family":"eth","mode":"down"}}}'
curl -si -X POST "$SIM_ROUTER_URL" -H "Content-Type: application/json" -d '{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}'
curl -s "$SIM_CONTROL_URL/history" | python3 -m json.tool
```

### A pruned node — provider 1 keeps only recent history (Ethereum)

The quirk `earliest_block` makes an Ethereum provider a pruned node. `earliest` resolves to that height instead of block 0. `eth_getBlockByNumber` answers `null` for a block below it. A state read below it (`eth_getBalance`, `eth_getCode`, `eth_getTransactionCount`, `eth_call`, `eth_estimateGas`, `eth_getStorageAt`, `eth_getProof`) answers `{"code": -32000, "message": "missing trie node"}`. A tag is read as the height it stands for, so `finalized` (one block below the head) is gone from a node that keeps only its head. Every recent height is answered as before, and so is every other method, such as `eth_getLogs`, `eth_getBlockReceipts` and `debug_traceTransaction`. The router's archive check asks for `earliest` and expects block 0, so a router that verifies the provider refuses its archive extension and keeps it for everything else. A height within the base check's minimum distance of the head (128 blocks on ETH1) fails that check too. `null` turns the quirk off, and so does a reset.

A height above the head that the provider reports is refused with 400, because `earliest` would be higher than `latest`. The head itself is allowed. `blocks_behind` and `frozen_head` choose that head, so one that moves it below a stored `earliest_block` is refused too.

```bash
curl -s -X POST "$SIM_CONTROL_URL/scenario" -H "Content-Type: application/json" -d '{"providers":{"eth-sim:1":{"earliest_block":19999000}}}'
curl -s -X POST "http://127.0.0.1:18545" -H "Content-Type: application/json" -d '{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["earliest",false],"id":1}'
# → "number": "0x1312918"
```

The `transports` and `ports` filters of the block name the endpoints that are pruned, `http` and `ws` alike. Each other endpoint of the provider stays an archive node. With no filter, every endpoint is pruned. A filter that names no endpoint of the provider is refused with 400. `eth-failover-twoaddr-sim:1` serves two addresses, and this makes the first one alone a pruned node:

```bash
curl -s -X POST "$SIM_CONTROL_URL/scenario" -H "Content-Type: application/json" -d '{"providers":{"eth-failover-twoaddr-sim:1":{"earliest_block":19999000,"ports":[18638]}}}'
curl -s -X POST "http://127.0.0.1:18638" -H "Content-Type: application/json" -d '{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["earliest",false],"id":1}'
# → "number": "0x1312918"
curl -s -X POST "http://127.0.0.1:18639" -H "Content-Type: application/json" -d '{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["earliest",false],"id":1}'
# → "number": "0x0"
```

A provider has one pair of filters, and they scope its fault mode and its pruned node together. A later call that changes `ports` moves both. To turn the pruned node off and clear its filter, send `{"earliest_block":null,"ports":null}`.

The TTL sweep resets the scenario of an idle provider and never its quirks. It skips a provider whose `mode` is `success`, so a pruned node with no fault mode keeps its quirk and its filters as long as a test needs them, past the router's 15-minute epoch. A provider that also has a fault mode is reverted: the mode and the filters are gone and `earliest_block` stays, so the provider is then pruned at every address.

### Two providers down — only provider 3 healthy

```bash
curl -s -X POST "$SIM_CONTROL_URL/reset/all"
curl -s -X POST "$SIM_CONTROL_URL/scenario" -H "Content-Type: application/json" -d '{"providers":{"1":{"chain_family":"eth","mode":"down"},"2":{"chain_family":"eth","mode":"down"}}}'
```

### Mixed chain families on the same pod

```bash
curl -s -X POST "$SIM_CONTROL_URL/scenario" -H "Content-Type: application/json" -d '{"providers":{"1":{"chain_family":"eth"},"2":{"chain_family":"btc"},"3":{"chain_family":"grpc"}}}'
```

The JSON-RPC handler on port 18545 will dispatch ETH; port 18546 will dispatch BTC; the gRPC servicer on 18550 will serve Cosmos. The same `ProviderState` row drives both transports — fault primitives set on `"3"` apply to both port 18547 (JSON-RPC) and port 18550 (gRPC), but only the gRPC port serves Cosmos traffic for that provider.

### Forced error with a custom code

```bash
curl -s -X POST "$SIM_CONTROL_URL/scenario" -H "Content-Type: application/json" -d '{"providers":{"1":{"chain_family":"eth","mode":"error","error_code":-32601,"error_message":"Method not found"}}}'
```

### 40% random errors

```bash
curl -s -X POST "$SIM_CONTROL_URL/scenario" -H "Content-Type: application/json" -d '{"providers":{"1":{"chain_family":"eth","mode":"success","error_probability":0.4}}}'
```

### Per-method response override

```bash
curl -s -X POST "$SIM_CONTROL_URL/scenario" -H "Content-Type: application/json" -d '{"providers":{"1":{"chain_family":"eth","responses":{"eth_blockNumber":{"result":"0xdeadbeef"}}}}}'
```

A `responses` entry can also hold a fault for one method: `mode`, `latency_ms`, `error_probability`, `error_code`, `error_message`, `http_status` or `drop_at`. The fault reaches the requests of that method only. It works on JSON-RPC, REST, Tendermint RPC and gRPC. `http_status` has no effect on gRPC, because a gRPC status has no HTTP status. It has no effect on a WebSocket frame, because a frame has no HTTP status. The key of the entry is the method name. On REST the key is the `[verb, template]` pair, and `responses` is then a list of pairs: `"responses": [[["GET", "/cosmos/base/tendermint/v1beta1/blocks/latest"], {"mode": "rate_limit"}]]`. An object with a text key is stored for a REST provider and matches no route. The control API refuses `mode=error` and `mode=port_closed` in an entry. On REST an entry can also hold a canned reply: `body` is the body of the reply and `http_status` is its status. On JSON-RPC and GraphQL an entry can hold a canned reply too: `body` is the body of the reply and `status` is its status, 200 when left out. On Tendermint RPC `body` becomes the `result` of the reply, and `status` or `http_status` is its status. In an entry keyed by a method name, the control API refuses a `body` that is not a JSON object, a `status` or an `http_status` outside 2xx and 400 to 599, and an entry that holds both `body` and `mode`. On JSON-RPC, GraphQL and Tendermint RPC the history records a canned reply as `success` inside 2xx and `error` outside it, whatever the body holds. On REST a canned reply outside 2xx reads `error` as well. On Tendermint RPC, as on REST and GraphQL, every reply outside 2xx reads `error`, also one whose status a provider-wide `http_status` sets; on JSON-RPC a reply that the chain builds is labelled by its body. A gRPC endpoint serves no canned body, because its listener reads only `result`, `error` and `error_stub`: the control API refuses a `body` under a method name on a provider that has a gRPC endpoint and no JSON-RPC, GraphQL or Tendermint RPC endpoint.

A WebSocket subscribe frame and a WebSocket unsubscribe frame go through the same request flow as each other request. Three results of that:

- A `corruption_mode` reaches the reply of a subscribe frame. The caller gets the corrupted reply, the simulator registers the subscription, and `GET /ws/subscriptions` shows it.
- A canned `body` in the `responses` entry of a subscribe method answers the frame with that body. The simulator registers no subscription.
- The content keys `result`, `error_stub` and `error` of a `responses` entry do not reach a subscribe frame or an unsubscribe frame. The entry `default` does not reach them either. The listener asks no chain for these two frames.

### Per-method error override (named catalogue)

`stubs.ERROR_STUBS` keeps a single named-error catalogue. Use `error_stub` to inject one without re-typing the envelope:

```bash
curl -s -X POST "$SIM_CONTROL_URL/scenario" -H "Content-Type: application/json" -d '{"providers":{"1":{"chain_family":"eth","responses":{"eth_call":{"error_stub":"revert"}}}}}'
```

## REST surface

The REST listener serves the Cosmos REST routes that `stubs_rest.py` lists in `REST_METHOD_DEFAULTS`, keyed by verb and path template. A provider serves REST on the ports that `provider_simulator/topology.py` lists for its `rest` endpoint. A verb and path that the table does not hold answers `not_found`.

The route `POST /cosmos/tx/v1beta1/txs` accepts a broadcast by default and answers a `tx_response` with `code` 0. To make one provider refuse it, set `http_status` and `body` for the key `["POST", "/cosmos/tx/v1beta1/txs"]` in `responses`. A `latency_ms` delays the answer, and `mode` `hang` holds the request for 30 seconds and then closes the connection. The simulator never reads the body of a REST request, so the answer does not depend on the transaction that was sent.

## Solana surface

A Solana provider answers JSON-RPC over `http`. `getSlot`, `getLatestBlockhash` and `getBalance` report a slot: `getSlot` as a bare number, the other two as `result.context.slot`. `getHealth` answers `"ok"`, and `getVersion` the version of the node. Any other method answers `null`, or the error `-32601` when the quirk `unknown_method_mode` is `error`.

The slot of a reply is the slot of a COMMITMENT. The request names the commitment in the config object of its params, which is the last param of `getSlot` and `getLatestBlockhash` and the one after the address for `getBalance`: `{"commitment": "confirmed"}`. A request that names none, or a `commitment` of `null`, gets the `finalized` slot. So does a request that names a commitment that is none of `processed`, `confirmed` and `finalized`: on 2026-11-10, in one JSON-RPC batch to Solana mainnet, `getSlot` with no commitment answered 467685357, with `finalized` 467685357, with `confirmed` 467685357, with `processed` 467685358, and with `{"commitment": "bogus"}` 467685357, with no error. A second batch the same day gave `getSlot` the finalized slot, and no error, for `finalised`, `Finalized` and an empty name too. `getLatestBlockhash` and `getBalance` were not measured, because the public RPC refused them with HTTP 429; the simulator answers them the same way. A mistyped commitment name therefore reads the finalized slot, and no error tells the test so.

The provider has one head: the chain head shifted by the quirk `slot_offset`, then `blocks_behind` or `frozen_head`. Each commitment answers below that head by its lag, and never below slot 0. A `frozen_head` is the head itself, and no `slot_offset` moves it.

What a test sets on one provider:

| Setting | Effect |
|---|---|
| quirk `processed_lag_slots`, `confirmed_lag_slots`, `finalized_lag_slots` | How many slots below the head a reply at that commitment sits. The defaults are 0, 0 and 0: no lag, so every commitment answers the head. A test that wants the shape of a real network sets 0, 1 and 1, which were measured on 2026-11-10: on Solana mainnet (a public RPC) processed minus confirmed had a median of 1 slot (1 to 6) and confirmed minus finalized was 0 in all 30 rounds, and on Solana testnet (a QuickNode node) the medians were 1 and 0 (each 0 to 1). Each lag is a setting of its own, so a write that names one keeps the other two, and a reset restores the defaults. A value that is not an integer of 0 or more is refused with HTTP 400, as is a lag on a provider of another chain. Lags that fall from processed to finalized after the write, such as a `processed_lag_slots` above the `confirmed_lag_slots`, are refused with HTTP 400 too, because no node answers so. |
| quirk `slot_offset` | This provider's distance from the chain head, in slots. It adds to `blocks_behind`. |
| quirk `slot_block_gap` | The distance between `context.slot` and `lastValidBlockHeight` in a `getLatestBlockhash` reply, at the commitment of the request. |
| `blocks_behind` | The head of the provider is the chain head minus this number, and each commitment sits below it. `POST /advance` with `"pool": "<pool>"` moves the head of that pool. A request that names only `"chain": "solana"` is refused with a 400, because several pools serve it. |
| `frozen_head` | The head of the provider is this slot while the chain head moves, and each commitment sits below it. |

The router polls the finalized slot and takes the slot of a relay at the commitment of its client. A frozen node that answers one slot for every commitment, as a provider does at the default lags, never shows it two different slots. To make one that does, freeze the provider and set `finalized_lag_slots` apart from `confirmed_lag_slots`: a `getLatestBlockhash` at `finalized` and a `getBalance` at `confirmed` then answer two slots, and neither moves while the chain head advances.

## GraphQL surface (Sui)

The `graphql` interface is served over `http`: one POST, at any path. Its chain is `sui`, which imitates Sui mainnet, or `suit`, which imitates Sui testnet (the pool `sui-testnet-graphql-sim`). The two chains answer the same root fields, and each keeps a head of its own. A provider answers six root fields: `chainIdentifier`, `serviceConfig` (the head poll of the router), `checkpoint` (the block lookup), `epoch`, `transaction` and `executeTransaction`. Every other root field answers `null`. A reply holds only the fields that the request asks for, under the aliases that it gives, and `@skip` and `@include` remove fields as the real server does. `executeTransaction` answers the real digest of the bytes that it receives. The real server also refuses a request body of more than 5,000 bytes. The simulator does not.

The simulator reads a document (its syntax, its fragments, its directives, its operation name and the 300-node limit) and does not check it against the Sui schema. A root field that it has no stub for answers `null`, and so does a nested field that a stub lacks. An argument of the wrong type, or a variable that the document does not declare, is read as an argument that is absent: `checkpoint(sequenceNumber: "abc")` answers `null`, `checkpoint(sequenceNumber: $n)` with no `$n` answers the latest checkpoint, and `epoch` answers the same epoch whatever `epochId` asks. The GraphQL specification requires a server to refuse a document with a field that its schema lacks, an argument of the wrong type or an undeclared variable, so a real server answers differently. A test that needs that refusal arms it, with `error_body` (the whole reply) or with a `responses` entry (one root).

The name of a request is the names of its root fields, joined with `&`, in document order. An alias never counts. That name is the `method` of its history row and the key of a `responses` entry. In a URL the `&` is written `%26`: `GET /history?pool=<pool>&method=epoch%26chainIdentifier`. A bare `&` starts the next parameter, and the filter reads `method=epoch`. The request id is `variables.request_id`.

What a test sets on one provider:

| Setting | Effect |
|---|---|
| `mode=error` with a text `error_code` | `data` null and one error whose `extensions.code` is the text. The empty text gives an error with no `extensions`. An integer gives `INTERNAL_SERVER_ERROR`. `http_status` is the status of the reply. |
| `mode=rate_limit` with `rate_limit_style` `body` | HTTP 200, `data` null, and one error with the code `RESOURCE_EXHAUSTED`. The default, `status`, is the HTTP 429 with plain text. |
| `error_body` | With `mode=error`, the whole reply, of any shape, sent with `http_status`. |
| `unreadable_reply` | `{"status": 502, "body": "..."}`: the reply to every request body that cannot be read. The default imitates Sui. The status and the code of each fault below match what Sui answered, and so does the message, except for two kinds: a body that is not JSON (Python's JSON reader words the message) and a document with a syntax error (`graphql-core` words it). Sui sends no content type on its HTTP 400 replies, and the simulator adds `text/plain; charset=utf-8`. A test that needs the text of Sui for those two kinds sets this field. A body that is not JSON, a batch, and a body whose `query`, `variables` or `operationName` has the wrong type get HTTP 400 and plain text. A document that cannot be answered gets HTTP 200 and `data` null with the code `GRAPHQL_PARSE_FAILED` or `GRAPHQL_VALIDATION_FAILED`. A document of more than 300 nodes gets `GRAPHQL_VALIDATION_FAILED` with the message `Query has over 300 nodes`: each field, each fragment spread and each inline fragment is one node, and a fragment counts again at each spread. Two operations with no name, and an unknown operation name, get HTTP 200 and an error with no code. |
| a `responses` entry, keyed by a root field name | `result` replaces the value of that root. `error_stub` (the name of one of the seven Sui codes, in small letters or in capitals) or `error` fails that root only, so the reply holds `data` beside `errors`. `body` is a canned reply: that whole reply, sent with `status`, 200 when left out, a 2xx or an error status from 400 to 599. |
| `blocks_behind` | The tip of the provider is the head minus this number, and a checkpoint above the tip is `null`. `POST /advance` with `"pool": "<pool>"` moves the head of that pool. A request that names only `"chain": "sui"` is refused with a 400, because several pools serve it, and `"chain": "suit"` alone is accepted, because one pool serves it. |
| `frozen_head` | The tip of the provider is this checkpoint while the head moves, and a checkpoint above the tip is `null`. |
| quirk `chain_id` | The answer of `chainIdentifier`. The default is the id of Sui mainnet on the chain `sui`, and the id of Sui testnet on the chain `suit`. A reset puts the default back. |
| quirk `transaction_index_lag_ms` | Above 0, `transaction` finds only a digest that this provider executed, and only after the delay has passed. 0 finds any digest. A scenario reset forgets the executed transactions. |
| quirk `digest_salt` | This provider answers other checkpoint digests than its peers, as a provider that lies about the chain does. |

`rate_limit_style`, `error_body` and `unreadable_reply` are refused with HTTP 400 on a provider that has no `graphql` endpoint, because no other listener reads them. Their default values are accepted on every provider.

Limits of the GraphQL surface:

- A request target that starts with two slashes is recorded with one. Python's HTTP server reads `//graphql` as `/graphql` before the simulator sees it, so a history row cannot tell the two apart.
- A transaction counts as executed only when the reply of `executeTransaction` was built. A write that meets a fault (`down`, `hang`, `drop_connection` or an error) is not remembered, so a node that ran the write and lost the reply cannot be played.
- An `error_stub` that names no code raises an error when a request reaches that root. The request gets no reply, and its history row stays `in_flight`. The other chains have the same gap.
- A body of any size is read before it is answered. A body of several megabytes costs the simulator seconds of processor time, in the one process that serves every port.

## Backup-tier listeners per surface

Each surface boots an additional pool of listeners on dedicated ports above the JSON-RPC backup at 18560-18562. The handler binding is identical to the matching primary — only the router-side `is_backup: true` flag in `values_sim.yml` and the pid (which selects a distinct `ProviderState`) differ:

```
Surface         Primary range   Backup range   Backup pids
─────────────   ─────────────   ─────────────  ───────────
JSON-RPC        18545-18547     18560-18562    4, 5, 6
gRPC            18548-18550     18563-18565    7, 8, 9
REST            18551-18553     18566-18568    10, 11, 12
Tendermint-RPC  18554-18556     18569-18571    13, 14, 15
WebSocket       18557-18559     18572-18574    16, 17, 18
```

Per-surface backups give each tier its own pid range so a `/scenario` POST can address a single surface's backup pool without accidentally configuring another surface's backup. The primary tier remains pid-shared across all surfaces (pid `1` reconfigures every primary at once), but every backup pid maps to exactly one surface's backup listener.
