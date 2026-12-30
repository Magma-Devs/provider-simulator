# Provider Simulator

The provider simulator pretends to be the blockchain nodes that a smart router
talks to. Tests script its behaviour, then watch what the router does. This file
is the glossary for that work: one word, one meaning.

## Identity

**Pool**:
One router's own set of providers. Its name equals the router id, such as
`eth-sim` or `lava-sim-rest`.

A new pool is named `<chain>-<what makes it different>-sim`. The middle part is
left out when nothing distinguishes the pool, which is why `eth-sim`, `btc-sim`,
`ln-sim` and `solana-sim` are two words. It is filled in when something does:
`eth-solo-sim`, `eth-duo-sim`, `eth-cv-sim`, `solana-solo-sim`.

Three pools predate the rule and put the distinguishing word last instead:
`lava-sim-grpc`, `lava-sim-rest` and `lava-sim-tm`. They are staying as they
are. Renaming them would touch about eighty files across three repositories and
change four public hostnames, and nothing is wrong with them beyond the word
order. Follow the rule for anything new; leave those three alone.

The pool name is not only a label. The same string is the simulator's pool key,
the router id in the values file, the base of the deployment name once `-router`
is added, and part of the public hostname. One word decides all four, so it is
worth a moment.
_Avoid_: provider group, chain, router, cluster

**Provider**:
One named node entry in one router's config — the same unit the router scores
and blocks. It owns its own fault settings, quirks, call log and endpoints.
_Avoid_: node, upstream, backend, server, instance

**Pool slot**:
A provider's position inside its own pool. It starts at `1` in every pool. It is
the second half of the provider key, and it is the only number the control API
accepts.
_Avoid_: provider id, global id, provider number, index

**Provider key**:
The address of one provider, written `pool:slot` — for example `eth-sim:1`. Two
pools may both hold slot `1`; the pool name is what keeps them apart.
_Avoid_: provider address, provider name, pid string

**Provider name**:
What the router calls one provider. It lives in the topology table now, not
only in a values file. The router reports it in the `Router-Provider-Address`
response header (`Lava-Provider-Address` on a router before v1.7.0). It is not an address: the control API will not accept it.
Use the provider key for that.

The form is `<Pool><Role>Provider<slot>`, for example `EthPrimaryProvider1` and
`LavaRestBackupProvider4`. Three rules go with it:

- **The number is the pool slot**, so the number in the name is the same number
  the control API accepts. A test that reads a name from a header already knows
  the address to send a fault to.
- **No word is said twice.** Some pool names already contain their own role
  word. `eth-solo-sim` plus the role `Solo` would read `EthSoloSolo`, so the
  pool word is dropped and the name is `EthSoloProvider1`, not
  `EthSoloSoloProvider1`.
- **A name must be unique per chain and api-interface.** Two providers on one
  chain and interface cannot share a name or the router exits at startup. The
  chart lowercases every name first, so two names that differ only in case
  arrive identical and collide.

The chart lowercases the name and turns spaces into hyphens before the router
reads it, so `EthPrimaryProvider1` reaches a test as `ethprimaryprovider1`. The
template is `charts/smart-router/templates/routers_configmap.yaml` in the
smart-router-helm-chart repository, and it renders
`{{ $node.name | lower | replace " " "-" }}`. Compare lowercased, always.

The simulator also writes the name on each HTTP reply of the provider, as the
parameter `sim-provider` of the `Content-Type` header:
`Content-Type: application/json; sim-provider=EthPrimaryProvider1`. A
smart-router keeps the `Content-Type` of a provider's reply, on a reply from its
cache too. So a test behind a router can read which provider produced a reply.
The value has the spelling of the table, not the lowercased spelling of the
router's header. A reply with no `Content-Type` has no name, and neither has a
gRPC reply or a WebSocket frame.

After the name the simulator writes the address of the process that called the
provider, as the parameter `sim-caller`:
`Content-Type: application/json; sim-provider=EthPrimaryProvider1; sim-caller=10.42.0.26`.
Behind a smart-router the caller is the router pod, and each pod has an address
of its own. So a test reads from a reply which pod of a router sent the request.
A reply that a router serves from its cache carries the address of the pod that
fetched the entry.

The form also works backwards. A test that has read a name out of a header can
ask `GET /providers?name=<name>` which slot that was, and the filter lowercases
both sides for exactly the reason above.

**Ask with the pool, never with the name alone.** A name is unique across every
pool today, and that is a fact about today rather than a rule. Under the scheme
this table replaced, `SimProvider1` was the name of slot 1 in three pools at
once: `eth-sim`, `lava-sim-rest` and `lava-sim-tm`. All three were correct. The
names became unique only when they moved into the table on 2026-08-18. A test
that named a provider without saying which pool was right by luck, and would
have gone wrong at the next rename. Pass `pool` and `name` together.
_Avoid_: using a name to address a provider through the control API

**Role**:
The middle part of a provider's name, between the pool and the word `Provider`.
The full list: `Primary`, `Backup`, `Solo`, `DuoHigh`, `DuoLow`, `Best`,
`Priority`, `Precedence`.

It exists to tell a person what that provider is for, so it is chosen rather
than derived. That it cannot be worked out from the slot number is the point of
the field, not a gap in it.

**Every provider carries one, and an empty role is not allowed.** A pool with
nothing to tell its providers apart, such as `btc-sim`, uses `Primary`. A row
with no role is a row someone did not finish, so it is rejected rather than
quietly building a name with a hole in it.

The role is the middle part of the name. It is not a column of its own. It is
visible inside the `name` column of the topology table. In `EthBackupProvider4`,
the role is Backup, but nothing stores that word separately, which also means
nothing can check it. The whole name is checked twice, against a hand-written
list in `tests/test_domain_topology.py` and against the router's values file in
`tests/test_values_sim_matches_topology.py`. Neither reads the role out of it.
_Avoid_: type, kind, label, category

**Group**:
The cross-validation group a provider was put in, held in the `group_label`
column of the topology table. Cross-validation is the router asking several
providers the same question and only answering when enough of them agree. A
router policy can also demand that the agreeing answers come from different
groups, so a test that checks group diversity has to know which provider sits
in which group.

The deployment chooses it, not the simulator. The router's values file gives
each node a `group_label` and the table copies it. No simulator behaviour
depends on it: the only code here that reads it serves it on `GET /providers`,
so a caller can ask instead of writing it down.

That values file, `config/values_sim.yml`, exists in both repositories. The copy
here blanks every real-node URL that carries a key, leaving a placeholder such
as `YOUR_LAVA_GATEWAY_KEY`, and it carries fewer real-node routers. Every
simulated-router section is identical in both, group labels included. Only the
comments differ.

The label is written `voting-group-<n>`. Cross-validation is a vote: providers
answer, matching answers are counted, and a threshold wins. Providers sharing a
label are one bloc that would cast the same wrong vote together, because they
share a source, so the router only counts agreement that spans different blocs.
The number identifies the bloc and means nothing else. A cross-validation policy
never names a label. It only counts groups, through `min_groups` and
`per_group_quorum` in the router's values file. Tests write the labels out only
to pin the table: `tests/test_control_api_providers.py` checks that
`GET /providers` serves it as written, and the pool tests in
`tests/test_domain_registry.py` pin the labels of the cross-validation pools
they cover.

Nine pools carry a label today, and 39 providers between them. Read the count
rather than trusting this sentence, which said "only two" for months after the
fourth pool gained one:

    python3 -c "from provider_simulator.topology import TOPOLOGY; \
      print(len({r[0] for r in TOPOLOGY if r[5]}))"

Three shapes are in use. `eth-sim`, `lava-sim-grpc`, `lava-sim-rest` and
`lava-sim-tm` each split their providers across TWO blocs. `eth-cv-sim`,
`lava-cv-rest-sim`, `lava-cv-tm-sim` and `sui-cv-graphql-sim` each use THREE,
with six providers in blocs of two. `eth-failover-cv-sim` has three providers,
each in a bloc of its own. Every other row carries the empty string, which means
the deployment put that provider in no group at all.

A pool named for cross-validation does not automatically carry labels. A label
with no policy names a bloc nothing counts, so the labels arrive with the policy,
in every copy of the values file that carries the router, at once. It is an empty
string and not a missing value, so a caller grouping by label gets one bucket of unlabelled
providers instead of a key that is not there.
_Avoid_: tier, class, provider set

**Endpoint**:
One door a provider listens on: an interface, the transport that carries it, and
a TCP port. A JSON-RPC provider has two, one for http and one for ws.
_Avoid_: port, listener, socket, URL

**Interface**:
The application protocol an endpoint speaks: `jsonrpc`, `rest`, `grpc`,
`tendermintrpc` or `graphql`.
_Avoid_: protocol, API type, surface

**Transport**:
What carries the interface: `http`, `ws` or `http2`.
_Avoid_: scheme, connection type

**Chain**:
The blockchain a pool imitates: `eth`, `btc`, `ln`, `solana`, `lava`, `sui` or `suit`.
`suit` is Sui testnet. A testnet is a chain of its own here, because it answers its own
chain id and keeps its own head. One pool serves exactly one chain.
_Avoid_: network, chain id, chain family

## The table and the live objects

**Topology**:
The table in `provider_simulator/topology.py`. It is the one place that says what
exists — every pool, every provider, every endpoint. Each row also carries the
provider's `name`, its `is_backup` flag and its `group_label`. That makes seven
fields per row:

    (pool, chain, pid, name, is_backup, group_label, endpoints)

Four of them, pool, chain, pid and endpoints, decide what the simulator runs.
The other three, `name`, `is_backup` and `group_label`, are only recorded. A
caller reads them instead of guessing.

Widening this row is never a one-line change. Every place that unpacks it has to
be rewritten, including test bodies that build their own rows and never mention
`TOPOLOGY`. The places that read a row by position do not break, which is worse:
they quietly read the wrong field. The endpoints tuple has already moved from
index 3 to 5 to 6 as the row grew.
_Avoid_: config, port map, provider list

**Registry**:
The live objects built from the topology when the server starts. It refuses a
table that would break at run time, such as one port used twice.
_Avoid_: container, factory, world

**Chain object**:
The record that holds the state of one chain: its head, or its heads when the chain has
one for each interface. Every pool holds a chain object of its own, and its providers
answer from it, so a move or a reset through one pool never shows in another pool.
`POST /advance` names the pool whose chain object it reads or moves, and it must name the
pool when the pools that serve the chain hold more than one chain object. Its reply lists
the pools that share chain state with the object it used: the pools that hold it, the
pools that follow it, and the pool that it follows. A pool can answer from a head that it
does not hold: the `ln-sim` pool follows `btc-sim` and reports the height of the `btc-sim`
head through a chain object of its own, so a move or a reset of `btc-sim` shows in
`ln-sim`, and a reply that names one of the two names the other.
_Avoid_: chain state, chain instance, chain (the name of the blockchain, not the record)

**Provider record**:
Everything the simulator knows about one provider, served by `GET /providers`
and keyed by the provider key: pool, pool slot, chain, name, backup flag, group,
and every endpoint it listens on. Four filters narrow the set, `pool`, `pid`,
`name` and `is_backup`. The `name` filter ignores case, because the chart
lowercases every name before the router sees it. An unknown pool is a 400 and
never an empty set.

It exists so a test can ask instead of writing the answer down. A name written
into test code can be wrong, and a wrong name raises nothing: the router reports
the name the deployment gave the provider, the test looks for the name it wrote
down, and the two never meet. The test then compares two empty sets and passes
green while checking nothing.
_Avoid_: provider info, provider details, the /topology reply

## Faults

**Scenario**:
The fault settings that every provider understands, whatever its chain: outage,
latency, errors, rate limits, corruption, dropped connections, a closed port,
and the fail-first-N sequence.
_Avoid_: config, state, fault config

**Quirks**:
The extra settings only some chains need, kept out of the scenario. Ethereum
models a lagging log index (`logs_indexed_up_to`) and a pruned node
(`earliest_block`); Solana models the slot gap, the slot offset and the lag of
each commitment (how many slots below its head a reply at `processed`,
`confirmed` or `finalized` sits). A quirk reaches every address of its provider,
except `earliest_block`, which obeys the `transports` and `ports` filters of the
scenario.
_Avoid_: chain config, extras, options

**Mode**:
The one fault shape a provider is in. Exactly one applies at a time: `success`,
`error`, `rate_limit`, `down`, `drop_connection`, `hang`, `port_closed` or
`http2_slow_down`.
_Avoid_: state, status, behaviour

**Port closed**:
The mode in which the port of a provider endpoint is really closed. It works on
each provider endpoint: `http`, `ws` and `http2`. With no filter each port of
the provider closes, and `transports` and `ports` name fewer. In every other
mode the provider receives the request: `down` answers on an open connection,
with HTTP 503 on JSON-RPC, REST and Tendermint-RPC, and with the status
`UNAVAILABLE` on gRPC. With `port_closed` the simulator stops the server of the
endpoint and closes the listening socket, so it refuses a new TCP connection.
Each open connection ends, and a WebSocket connection ends with no close frame.
A request that the provider holds gets no reply, and a reply in progress is
cut. Nothing reaches the provider, so its history gets no row. The row of a
request in flight stays as the simulator wrote it. A request that the provider
did not read before the close gets no row.

It is a state of the port and not a fault on a request. That is why the control
API refuses it in every place that needs a request to arrive: a per-method
override, `then_mode`, and together with `fail_first_n`, `error_probability`,
`latency_ms`, `corruption_mode` or `pause_at`. The control API also refuses it
for a block that targets no endpoint, and for a port with no listener. No
scenario closes the control port, a cache simulator port or a RESP port: they
have no gate.

The control call returns after the port has changed, in both directions. A call
that asks for the state that the port already has makes no new connection
check. The scenario time-to-live reopens the port too: the sweep that reverts
the scenario waits for the port, as a control call does. The subscriptions of a
closed `ws` port leave `GET /ws/subscriptions` when their connection ends.
_Avoid_: unreachable, dead, offline, connection refused (that is what the client
sees, not the name of the mode)

**Orthogonal field**:
A setting that composes with whichever mode is active, because it changes the
content or the timing rather than the shape: `latency_ms`, `responses`,
`blocks_behind`, `corruption_mode`, `http_status`.
_Avoid_: modifier, option, extra

**Chain family**:
A retired word. It used to be a field on a scenario, and it decided whether a
content fault fired on an endpoint. The control API no longer takes it: a
scenario block carrying `chain_family` gets a 400 that points at the pool and
the `transports` filter instead.

Two things replaced it. Which chain's handler serves a call is decided by the
port the call arrived on, so the pool a provider sits in already says which
chain it speaks. Which of a provider's endpoints a fault reaches is decided by
the scenario's `transports` list, and `down` obeys that list like every other
mode. With no list set, `down` still reaches every endpoint the provider has.
_Avoid_: chain, chain type

## The request flow

**Request flow**:
The fixed order of steps that answers one request, from the first fault check to
the history row.
_Avoid_: pipeline, handler chain, request path

**Listener**:
The request flow of one endpoint. An endpoint is the door a provider listens on;
a listener is what answers a request that comes through that door.
_Avoid_: handler, servicer, endpoint (the endpoint is the door, not the flow)

**Ability**:
Something that a test can make an interface do or read. The request id is an
ability.
_Avoid_: feature, capability, option

## Telemetry

**Call log**:
One provider's record of the calls it served — a ring buffer of recent calls plus
counters that never reset.
_Avoid_: log, telemetry, journal

**History**:
The recent calls from the ring buffer. Read it per request, filtered by request
id.
_Avoid_: log, trace, calls

**History row**:
One call in the history of a provider. It holds every request header in
`headers`, the ones whose name starts with `lava-` in `lava_headers` too, and the
ones whose name starts with `router-` in `router_headers`, in any letter case. A
router before v1.7.0 sends the `lava-*` headers; v1.7.0 and later sends the
`router-*` ones. Both fields are on every row, `{}` when empty. A
gRPC row also holds `deadline_remaining_ms`, the time that the deadline of the
caller had left, and `grpc_status`, the name of the status that the simulator
sent.
_Avoid_: entry, record, log line

**Request id**:
The value that says which request a history row belongs to. The caller chooses
it, and each interface names where the caller puts it.
_Avoid_: correlation id, trace id, call id

**Stats**:
The counters that never reset, covering the whole session. The router's own
background block-height probes land here too.
_Avoid_: metrics, counts, totals

## Router-side words that appear here

**Tier**:
Primary or backup. A router decides which providers it tries first. The simulator
treats every pool the same way, so a tier is never a simulator behaviour.
`Primary` and `Backup` are two of the values a Role can take.
_Avoid_: level, priority, rank
