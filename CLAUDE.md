# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A multi-transport JSON-RPC / BTC RPC / REST / gRPC / WebSocket simulator used to test smart-router behavior. Legacy runtime modules are flat top-level Python; the redesigned core lives in the `provider_simulator/` package (domain model, topology, registry — being wired in story by story). Two C-extension deps (`grpcio`, `protobuf`) are required only for the gRPC transport. Runs many `HTTPServer` instances plus three asyncio gRPC servers in daemon threads from a single process, all sharing one in-memory state map:

- ETH JSON-RPC providers on `18545`/`18546`/`18547` (dispatch always handlers_eth).
- BTC JSON-RPC providers on `18575`/`18576`/`18577` (dispatch always handlers_btc — MAG-2089 gave BTC its own dedicated listener pool, the handler is port-derived).
- LN JSON-RPC providers on `18578`/`18579`/`18580` (dispatch always handlers_lnd — MAG-2089 ditto for LN).
- gRPC providers on `18548`/`18549`/`18550` (chain_family="grpc"; cosmos-tendermint servicer in handlers_grpc).
- REST providers on `18551`/`18552`/`18553` (chain_family="rest"; handlers_rest).
- WebSocket providers on `18557`/`18558`/`18559` (the `ws` endpoint of the providers `eth-sim:1` to `eth-sim:3`; `JsonRpcWsListener` — supports the subscribe/unsubscribe lifecycle plus request/response over a single frame; each other method gets the content of the chain, as on the http endpoint).
- GraphQL: the `graphql` interface on `http` (`GraphQLListener` in `provider_simulator/listeners/graphql.py`) and the `sui` chain (`provider_simulator/chains/sui.py`) answer a Sui GraphQL provider. No pool serves them yet: the pools and the routers come with the next change.
- Control API on `19000` (scenario config, reset, history, /ws/emit, /ws/subscriptions).

## Common commands

```bash
# Run locally (no deps to install)
python -u run.py

# Run the test suite — boots all four servers in-process on test ports 28545-28547 / 29000
pytest tests/test_simulator.py -v

# Run a single test class or test
pytest tests/test_simulator.py::TestHistory -v
pytest tests/test_simulator.py::TestHistory::test_filter_method_returns_matching_only -v

# Deploy to the MicroK8s server (builds image, imports, applies manifests, rollout-restarts)
bash scripts/deploy.sh
```

Lint/format/type-check are configured in `pyproject.toml` and CI-enforced (`black --check .`, `ruff check .`, `mypy .` — see `.github/workflows/lint-and-test.yml`); run all three before pushing. Runtime layout: legacy modules are flat `*.py` at the repo root; the redesigned core lives in the `provider_simulator/` package. The Dockerfile copies both (`COPY *.py ./` + `COPY provider_simulator/ ./provider_simulator/`) — a new runtime module goes in the package unless it must interoperate with the flat legacy modules.

## Architecture

The whole simulator is intentionally one process sharing one in-memory state map.

- **`server.py`** — `main()` constructs `states = {pid: ProviderState() for pid in PROVIDER_PORTS}` once, then attaches the same dict to every server: each `JSONRPCHandler` server gets a single `state` plus a `provider_id`, while the `ControlHandler` server gets the full `provider_states` dict. Control API mutations are therefore immediately visible to JSON-RPC handlers without any IPC.
- **`ProviderState`** — owns a `threading.Lock`. All field reads/writes go through `snapshot()` / `update()` / `reset_scenario()` / `clear_history()` / `push_call_to_buffer()` so handlers always operate on a stable snapshot even if a request mutates state mid-flight. The lock is also why `field(default_factory=...)` is used for `lock` and `history` (they must not be shared across instances).
- **`JSONRPCHandler.do_POST`** — fixed decision order: `down` (503, body never parsed) → `latency_ms` sleep → `rate_limit` (429) → forced/probabilistic `error` → custom per-method `responses` → `METHOD_DEFAULTS` from `stubs.py`. Every branch ends with `push_call_to_buffer()`, so history is the source of truth for what happened.
- **`ControlHandler`** — four POST routes (`/scenario`, `/reset`, `/history/clear`, `/reset/all`) and four GET routes (`/health`, `/scenario`, `/stats`, `/history`). The reset/clear split is load-bearing: `/reset` zeros scenario config but keeps history; `/history/clear` does the inverse; `/reset/all` does both. Tests rely on this distinction.
- **Provider ports and `mode="port_closed"`** — `port_closed` is the one fault that is not a reply: the loop of a provider port closes the port, and it opens the port again when the mode is gone. Each gRPC port has its own `grpc.aio` server on its own thread and event loop (`_run_grpc_in_thread` in `server.py`). Every gRPC fault but this one is a status reply that `Listener.serve()` decides and the gRPC adapter sends. For `port_closed` the serve loop on that thread stops the server with `server.stop(grace=None)`, which closes the listening socket and every open connection, and it starts a new server on the same port when the mode is gone. Each `http` port and each `ws` port has one `_HttpPortLoop` on its own thread (`server.py`). `_ProviderHTTPServer.close_port()` shuts down and closes the listening socket and ends each open connection, and a new server object on the same port, with the same listener, opens the port. An adapter drops a request, an upgrade request or a frame that it reads after `close_port()` began (`_port_is_closed`), so a closed port stores no history row. The wish is read from the provider's scenario (`fault_policy.port_closed`); `provider_simulator/port_gate.py` holds one `PortGate` per provider port, which the loop reports to and the control API waits on, so `POST /scenario` and the resets return only after the port has changed. A control call waits only for a gate whose last report differs from the wish, and a gate gives no report while a pass runs. The scenario time-to-live sweep waits for the port the same way. These calls hold the lock of each pool they touch (`ControlApi.port_locks`, one lock for each pool), so a call on one pool never waits for a write to another pool, and `/ready` takes every pool's lock for its read. The loop's own pass is what tries a failed bind again: every 0.2s for a gRPC port, and every 1.0s for an `http` port or a `ws` port. The control API refuses the mode for a port with no listener, and `/ready` leaves a port closed this way out of its check. The control port, the cache simulator ports and the RESP ports have no gate. `mode="http2_slow_down"` is the second state of a port that is not a reply, and only a gRPC port has it: the same serve loop stops the `grpc.aio` server and serves the port with `start_slow_down_server` (`provider_simulator/listeners/grpc.py`, built on the `h2` package), which answers each call with the HTTP/2 error code ENHANCE_YOUR_CALM in a RST_STREAM or a GOAWAY (`slow_down_style`) and stores no history row. The gate reports that state as `SLOWED`, so a control call waits for the swap as it waits for a closed port.
- **`_WsHandler` (server.py) and `JsonRpcWsListener` (provider_simulator/listeners/ws.py)** — RFC 6455 transport on ports 18557/18558/18559. `_WsHandler` is the socket adapter: it owns the socket, the frame bytes, and for each connection a reader thread (parses frames) and a writer thread (drains an outbound queue → `sendall`). `JsonRpcWsListener` decides the upgrade request and writes the history row of a refused upgrade. The adapter gives each JSON text frame to `Listener.serve`, which writes the row of the frame: the listener answers a subscribe frame and an unsubscribe frame from the registry `WsSubscriptions`, and each other frame gets the content of the chain. Two kinds of frame do not reach `serve`: the adapter closes the connection for a frame whose `method` is a list or an object, and for a frame that it reads after `mode="port_closed"` closed the port. `WsSubscriptions` maps `sub_id → Subscription`; `POST /ws/emit` on the control server puts the event frame on the queue of the right connection, and the registry writes the row of the pushed event.
- **`/history`** — merges all three providers' ring buffers, sorts by `ts`, then assigns two derived fields per entry: `correlation_group` (groups calls sharing `(request_id, method)` within a 50ms window — i.e. one router relay) and `call_order` (1-based position in the merged timeline). Each row holds every request header in `headers`, the ones whose name starts with `lava-` in `lava_headers`, and the ones whose name starts with `router-` in `router_headers` (any letter case; both fields on every row, `{}` when empty). The `lava-*` family serves routers before v1.7.0, the `router-*` family v1.7.0 and later; `provider_simulator/domain/router_headers.py` holds the one table of the two. Filters: `from`/`to`/`last`/`provider`/`method`/`status`/`request_id`/`lava_header_*`/`router_header_*`. The last two are dynamic prefixes that read `lava_headers` and `router_headers`: the rest of the parameter is the header name as it is written, matched in any letter case (`?router_header_router-stateful-api=true` matches the `Router-Stateful-Api` header; an underscore is not read as a hyphen), and several AND together.
- **`HISTORY_MAX`** in `constants.py` is the per-provider ring-buffer cap — `2000` by default, overridable via the `SIM_HISTORY_MAX` env var. All-time counters in `ProviderState.stats()` are separate and never reset by the ring rollover; only `clear_history()` resets them.
- **`stubs.py`** — `METHOD_DEFAULTS` provides default JSON-RPC results. `eth_getBlockByNumber` is special: `JSONRPCHandler.do_POST` rewrites `result["number"]` from `params[0]` (with `latest`/`earliest`/`pending`/`safe`/`finalized` mapped to fixed hex blocks) so the router's pruning verification sees a matching block number.

## Deployment

`scripts/deploy.sh` reads `BASE_DOMAIN` from `config/base-domain.env`, renders `k8s/httproute-control.yml` (substituting `__CONTROL_HOSTNAME__`), then `docker build` → `microk8s ctr image import` → `kubectl apply` → `kubectl rollout restart`. The restart is required because the image tag is always `latest` with `imagePullPolicy: IfNotPresent` — without it, the pod keeps the old image. The Kubernetes deployment is intentionally one replica (history and counters are in-memory; multiple pods would split state).

`config/values_sim.yml` is a separate artifact: it is the smart-router Helm values file that wires the simulator's three ports into the router as `eth-sim` nodes. It is not consumed by anything in this repo — it is meant to be copied to the smart-router repo.

## Tests

`tests/test_simulator.py` boots the same `JSONRPCHandler` and `ControlHandler` classes against an isolated `_PROVIDER_PORTS = {"1": 28545, "2": 28546, "3": 28547}` / `_CONTROL_PORT = 29000`. A module-scoped `sim` fixture starts the servers; an autouse `clean_state` fixture calls `/reset/all` before and after every test. There is no background traffic in tests, so `/history` returns exactly the calls a test made — unlike the deployed environment, where router scoring/pruning continuously fills the buffer with `eth_blockNumber` / `eth_getBlockByNumber` and method-filtering becomes the primary isolation tool.