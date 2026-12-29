"""Provider identity: pools, providers, and how a pool builds its providers.

A provider is one named node entry in one router's config — the same unit the
router scores and blocks. It owns its fault config, its chain-specific quirks,
its telemetry log, and the endpoints it listens on. State is never shared
between providers, so a fault on one can never leak to another. Two chains that
happen to number their providers the same (eth-sim:1 and btc-sim:1) are
different objects in different pools.

Construction goes through Pool.add_provider, which builds, duplicate-checks,
and registers atomically — a provider cannot exist half-attached to a pool.

Pool and Provider are identity objects (eq=False): two providers are "equal"
only if they are the same object. Dataclass-generated equality would recurse
through the Pool<->Provider cycle and make both types unhashable.
"""

import threading
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from provider_simulator.domain.call_log import CallLog
from provider_simulator.domain.endpoint import Endpoint
from provider_simulator.domain.quirks import Quirks, quirks_for
from provider_simulator.domain.scenario import ScenarioConfig

if TYPE_CHECKING:
    from provider_simulator.chains.base import Chain

# The most executed transactions that one provider remembers. The oldest is dropped
# first. A transaction that fell off the end ran so long ago that the delay of
# the index of a real server is over, and the lookup of it answers as one that never ran.
EXECUTED_MEMORY_CAP = 10_000


@dataclass(eq=False)
class Pool:
    name: str
    chain: str  # chain name: the key of the chain registry and of the quirks table
    # The chain that the providers of this pool answer from. A reader that starts from a
    # pool takes the chain here and never looks it up by name. A pool built without one
    # builds a chain object of its own, with a head of its own, so no other pool sees a head
    # moved or reset through this one. A caller that wants pools to share a chain object
    # passes the same one to each.
    chain_object: "Chain" = field(default=None, repr=False)  # type: ignore[assignment]  # a Chain after __post_init__
    providers: dict[str, "Provider"] = field(default_factory=dict, init=False)

    def __post_init__(self) -> None:
        if self.chain_object is None:
            # Imported here and not at the top: chains.base imports domain.quirks, which
            # loads this package, so an import at the top is circular.
            from provider_simulator.chains import new_chain

            self.chain_object = new_chain(self.chain)

    def add_provider(
        self,
        pid: str,
        endpoints: list[Endpoint],
        *,
        name: str = "",
        is_backup: bool = False,
        group_label: str = "",
    ) -> "Provider":
        """Build a provider, refuse duplicates, and register it — one atomic
        step, so no caller can create a provider its pool doesn't know about.

        ``name``, ``is_backup`` and ``group_label`` are facts about the
        DEPLOYMENT rather than about how this process runs. Nothing here reads
        them; they are carried so a caller can ask the simulator instead of
        writing them down. They default to empty so the tests that build a
        provider directly to check quirks or duplicate pids stay untouched —
        every row describing a real deployed provider comes through
        ``build_registry``, which always passes them.
        """
        if pid in self.providers:
            raise ValueError(f"duplicate provider {self.name}:{pid}")
        provider = Provider(
            pool=self,
            pid=pid,
            name=name,
            is_backup=is_backup,
            group_label=group_label,
            scenario=ScenarioConfig(),
            quirks=quirks_for(self.chain)(),
            log=CallLog(pool=self.name, pid=pid, name=name),
            endpoints=list(endpoints),
        )
        self.providers[pid] = provider
        return provider


@dataclass(eq=False)
class Provider:
    pool: Pool
    pid: str
    # What the router calls this provider, whether it sits in the backup tier,
    # and which cross-validation group it belongs to. Recorded here and read by
    # nobody in this package — they are served on GET /providers so a test can
    # ask rather than keep its own copy.
    name: str
    is_backup: bool
    group_label: str
    scenario: ScenarioConfig
    quirks: Quirks
    log: CallLog
    endpoints: list[Endpoint]
    # Runtime counter for the fail_first_n sequenced fault — not config, not
    # telemetry, so it lives here. Endpoints targeted by a scenario consume it;
    # the control API resets it when a new fail_first_n scenario is applied.
    _fail_count: int = field(default=0, init=False, repr=False)
    _fail_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)
    # The transactions that this provider executed: digest -> the time (epoch
    # seconds) of the first run. Only a scenario reset empties it: a test that
    # changes a fault in the middle of a read-after-write scenario keeps what ran.
    _executed: "OrderedDict[str, float]" = field(default_factory=OrderedDict, init=False, repr=False)
    _executed_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)
    # One write of the control API can set a scenario field and a quirk that belong
    # together: the ``ports`` filter and ``earliest_block``. A request reads both under
    # this lock, so it never gets the scenario of one write beside the quirks of another.
    _settings_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)

    @property
    def key(self) -> str:
        return f"{self.pool.name}:{self.pid}"

    def settings(self) -> tuple[dict, dict]:
        """The scenario and the quirks as one write left them: ``(scenario, quirks)``."""
        with self._settings_lock:
            return self.scenario.snapshot(), self.quirks.snapshot()

    def apply_settings(self, scenario_updates: dict, quirks_updates: dict) -> None:
        """Write the scenario and the quirks of one control request as one step."""
        with self._settings_lock:
            self.scenario.update(scenario_updates)
            if quirks_updates:
                self.quirks.update(quirks_updates)

    def reset_settings(self) -> None:
        """Put the scenario and the quirks back to their defaults as one step."""
        with self._settings_lock:
            self.scenario.reset()
            self.quirks.reset()

    def consume_fail(self) -> int:
        """Increment and return the fail_first_n counter (targeted endpoints)."""
        with self._fail_lock:
            self._fail_count += 1
            return self._fail_count

    def peek_fail(self) -> int:
        """Read the fail_first_n counter without advancing it (observers)."""
        with self._fail_lock:
            return self._fail_count

    def reset_fail(self) -> None:
        """Reset the fail_first_n counter (a fresh fail_first_n scenario / reset)."""
        with self._fail_lock:
            self._fail_count = 0

    def remember_executed(self, digest: str, at: float) -> None:
        """Record that a transaction ran at time ``at``. A digest that ran before
        keeps the time of its first run. At most ``EXECUTED_MEMORY_CAP`` digests
        are kept, and the oldest is dropped first."""
        with self._executed_lock:
            if digest in self._executed:
                return
            self._executed[digest] = at
            if len(self._executed) > EXECUTED_MEMORY_CAP:
                self._executed.popitem(last=False)

    def executed_snapshot(self) -> dict[str, float]:
        """A copy of the executed digests and their times (a reader may edit it)."""
        with self._executed_lock:
            return dict(self._executed)

    def forget_executed(self) -> None:
        """Empty the memory of executed transactions (a scenario reset)."""
        with self._executed_lock:
            self._executed.clear()
