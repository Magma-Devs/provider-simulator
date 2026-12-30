"""One provider port that a scenario can close, and a way to wait until it has.

``mode="port_closed"`` is the one fault that is not a reply. Every other mode
decides what to answer a request that arrived; this one stops the server
of the endpoint, so the listening socket is gone, every open connection is
closed, and a new TCP connection is refused. Nothing arrives, so nothing is
recorded in the provider's history. A gRPC port, an ``http`` port and a ``ws``
port each have one gate.

Three parties meet here, and each owns one thing:

- **The scenario says what is wanted.** ``wants_closed()`` reads it through
  ``fault_policy.port_closed``. Nothing else stores the wish, so a change by
  any writer (a control call, a reset, the scenario time-to-live sweep) is seen
  the same way.
- **The serve loop owns the server.** It runs on the port's own thread and is
  the only code that stops or starts the server. For a gRPC port it is
  ``_run_grpc_in_thread``, on the event loop of that thread. For an ``http``
  port and for a ``ws`` port it is ``_HttpPortLoop``. Both are in server.py.
  It works in passes: read the wish, act, report.
  It runs a pass when it is woken and also on a short poll, which is what
  tries a failed bind again.
- **The control API waits.** ``ask()`` asks for a pass and ``wait()`` blocks
  until a pass that STARTED after the ask has finished. A report from an older
  pass is not accepted: it describes the port before the scenario changed, and
  a caller that trusted it would be told the port had closed while it was
  still open. The control API asks only a gate whose ``last_report()`` differs
  from the wish. So a write that moves no port waits for no port. A gate gives
  no report while a pass runs: a pass in progress can still move the port.

No grpc import here on purpose: the control API imports this module and has to
stay importable on a machine without grpcio.
"""

import socket
import threading
from collections.abc import Callable

from provider_simulator import fault_policy
from provider_simulator.domain.endpoint import Endpoint
from provider_simulator.domain.provider import Provider

# The third state of a port, beside open (True) and closed (False): a gRPC port
# under ``mode="http2_slow_down"``. It accepts connections, and it answers each
# call with the HTTP/2 error code ENHANCE_YOUR_CALM.
SLOWED = "slowed"


def slowed(style: str) -> str:
    """The state of a port that tells callers to slow down in ``style``.

    The style is part of the state. A change of the style alone is then a change
    of the state, so a control call asks the serve loop for a pass and waits for
    it, as it does for a port that closes.
    """
    return f"{SLOWED}:{style}"


class PortGate:
    def __init__(self, provider: Provider, endpoint: Endpoint, probe_host: str = "127.0.0.1") -> None:
        self.provider = provider
        self.endpoint = endpoint
        self.probe_host = probe_host
        self._cond = threading.Condition()
        self._asked = 0  # passes asked for so far
        self._done = 0  # the newest ask a FINISHED pass had already seen
        self._open: bool | str = False  # no server until the first pass starts one
        self._reported = False  # no pass has finished
        self._in_pass = False  # a pass began, and it did not end
        self._wake: Callable[[], object] | None = None

    def wants_closed(self) -> bool:
        """Does the provider's scenario close this port, at the time of the call?"""
        return fault_policy.port_closed(self.provider.scenario.snapshot(), self.endpoint)

    def wants_slow_down(self) -> str | None:
        """The style of the HTTP/2 slow-down the scenario puts on this port, or None."""
        return fault_policy.slow_down(self.provider.scenario.snapshot(), self.endpoint)

    def wanted(self) -> "bool | str":
        """The state the scenario asks this port to be in: False is closed, True
        is open and serving, and ``slowed(style)`` is open and telling callers to slow
        down. ``end_pass`` reports with the same three values."""
        if self.wants_closed():
            return False
        style = self.wants_slow_down()
        return slowed(style) if style else True

    # ── the serve loop's side ────────────────────────────────────────────────
    def attach(self, wake: Callable[[], object]) -> None:
        """Register the thread-safe call that wakes the serve loop."""
        with self._cond:
            self._wake = wake

    def begin_pass(self) -> int:
        """Call BEFORE reading the scenario; hand the result to ``end_pass``.

        The order is the whole guarantee. A caller writes the scenario and then
        asks, so a pass that read the ask counter first and the scenario second
        has seen every write made before that ask.

        From this call to ``end_pass`` the gate gives no report: see
        ``last_report``.
        """
        with self._cond:
            self._in_pass = True
            return self._asked

    def end_pass(self, seen: int, is_open: "bool | str") -> None:
        with self._cond:
            self._done = max(self._done, seen)
            self._open = is_open
            self._reported = True
            self._in_pass = False
            self._cond.notify_all()

    # ── the control API's side ───────────────────────────────────────────────
    def last_report(self) -> "bool | str | None":
        """The state that the newest finished pass left the port in.

        True is open, False is closed, and ``slowed(style)`` is open and telling
        callers to slow down. None means that the gate has no
        report to trust. There are three causes. No pass has finished. Or a
        pass runs: it read the scenario before it finished, and it can still
        move the port. Or an ask has no answer yet: no pass that began after
        the newest ask has finished.

        The control API waits for a port only when this value differs from the
        state that the scenario asks for.
        """
        with self._cond:
            if not self._reported or self._in_pass or self._done < self._asked:
                return None
            return self._open

    def ask(self) -> int:
        """Ask the serve loop for a pass at once. Returns the ticket to wait on."""
        with self._cond:
            self._asked += 1
            ticket = self._asked
            wake = self._wake
        if wake is not None:
            try:
                wake()
            except RuntimeError:
                # The serve loop is gone. The wait below times out and the
                # caller is told the port did not change, which is the truth.
                pass
        return ticket

    def wait(self, ticket: int, want_open: "bool | str", timeout_s: float) -> bool:
        """Block until a pass newer than ``ticket`` left the port as wanted.

        True only when the port is MEASURED in that state: after the serve loop
        reports it, one TCP connection is tried, and it has to be accepted for
        an open port and refused for a closed one. A report is what the loop
        believes; the connection is what a router would meet.
        """
        with self._cond:
            reached = self._cond.wait_for(lambda: self._done >= ticket and self._open == want_open, timeout_s)
        return reached and self.accepts() == bool(want_open)

    def accepts(self) -> bool:
        """Does a new TCP connection to the port succeed?"""
        probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        probe.settimeout(1.0)
        try:
            return probe.connect_ex((self.probe_host, self.endpoint.port)) == 0
        finally:
            probe.close()
