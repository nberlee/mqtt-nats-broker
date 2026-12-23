#!/usr/bin/env python3
"""Driver for the Eclipse Paho MQTT 5.0 interoperability suite (client_test5.py).

The upstream suite is written to run via its own ``__main__`` (which parses CLI
flags into ``unittest.main`` and sets ``host``/``port`` as module globals). Its
``setData()`` resets the topic globals but never assigns ``host``/``port``, so
importing the module and running the ``Test`` class directly requires setting
those globals ourselves. See docs/CONFORMANCE.md.

Usage:
  paho_driver.py <interop_dir> <host> <port> --list        list test methods
  paho_driver.py <interop_dir> <host> <port> <test_name>   run one test method

Running one test per process lets the caller wrap each in a ``timeout``: several
suite tests (e.g. test_payload_format, test_user_properties) busy-wait for their
expected messages with no timeout and would otherwise hang the whole run.

The CONNACK read is widened to CONNACK_READ_TIMEOUT seconds; every other read
keeps the suite's own 0.3 s. The suite's client reads every packet through
``getPacket``, which sets a 0.3 s socket timeout first, so a CONNACK slower than
that failed whichever test was connecting, and a setUpClass cleanup that reconnects
took the whole class down with it. 0.3 s is the harness's constant, not a protocol
requirement, and this broker's CONNECT commits JetStream batches whose latency
depends on the store (docs/known-upstream-issues.md, BATCH-SYNC-UNDER-STREAM-LOCK).
Reads outside ``Client.connect`` are untouched: several tests use the 0.3 s timeout
to show that a packet does NOT arrive. paho_driver_selftest.py checks both halves
against the pinned suite revision.

A test's wait for a SUBACK also waits for the SUBACK of the last SUBSCRIBE sent.
test_subscribe_options and test_request_response subscribe client b, wait for
client a's SUBACK, which is already there, and publish from client a at once. MQTT
orders nothing across two connections, so a broker that reads the PUBLISH first owes
client b no copy, and on a busy machine both tests failed on that. What they check,
a delivery to an established subscription, is unchanged.

Exit status: 0 if the single test passed, 1 otherwise (failure, error, or an
unknown test name). ``--list`` always exits 0.
"""
import inspect
import sys
import threading
import time
import unittest

# How long Client.connect waits for the CONNACK, in seconds.
CONNACK_READ_TIMEOUT = 5.0


class _ConnackSocket:
    """A socket whose read timeout is never set below CONNACK_READ_TIMEOUT.

    It records the timeout getPacket asked for, so the caller can put that back on
    the socket once the CONNACK read is over: the widened value must not outlive the
    read and slow the sends that follow it. Everything else, the ``[closed]`` test
    getPacket makes on str() included, goes to the wrapped socket.
    """

    def __init__(self, sock):
        self._sock = sock
        self.requested = None
        self.set_requested = False

    def settimeout(self, value):
        self.requested, self.set_requested = value, True
        if value is not None and value < CONNACK_READ_TIMEOUT:
            value = CONNACK_READ_TIMEOUT
        self._sock.settimeout(value)

    def __getattr__(self, name):
        return getattr(self._sock, name)

    def __str__(self):
        return str(self._sock)


def widen_connack_read():
    """Wrap the suite client's CONNACK read; return a function that undoes it.

    ``mqtt.clients.V5.main`` calls ``MQTTV5.getPacket`` through the package
    object it imported, so the package attribute is what is replaced, and the
    replacement widens only on a thread that is inside ``Client.connect`` on a
    fresh socket: the receiver thread, a CONNECT re-sent on an open socket and the
    suite's own direct reads keep 0.3 s.
    """
    import mqtt.clients.V5.main as client_main

    pkg = client_main.MQTTV5
    orig_get_packet = pkg.getPacket
    orig_connect = client_main.Client.connect
    state = threading.local()

    def get_packet(sock):
        if not getattr(state, "connecting", False):
            return orig_get_packet(sock)
        proxy = _ConnackSocket(sock)
        try:
            return orig_get_packet(proxy)
        finally:
            if proxy.set_requested:
                try:
                    sock.settimeout(proxy.requested)
                except OSError:
                    pass  # the socket was closed under the read; nothing to restore

    connect_signature = inspect.signature(orig_connect)

    def connect(self, *args, **kwargs):
        # Only a connect on a FRESH socket is widened. connect(newsocket=False)
        # sends another CONNECT on a socket whose receiver thread may already be
        # reading it, and a socket timeout is the socket's, not the thread's: the
        # two would overwrite each other's. A fresh socket has no receiver until
        # after its CONNACK.
        bound = connect_signature.bind(self, *args, **kwargs)
        bound.apply_defaults()
        state.connecting = bool(bound.arguments.get("newsocket", True))
        try:
            return orig_connect(self, *args, **kwargs)
        finally:
            state.connecting = False

    pkg.getPacket = get_packet
    client_main.Client.connect = connect

    def undo():
        pkg.getPacket = orig_get_packet
        client_main.Client.connect = orig_connect

    return undo


def await_the_last_suback(suite):
    """Make the suite's waits for a SUBACK cover the last SUBSCRIBE sent; return an undo.

    Only a wait on one of the suite's two ``subscribeds`` lists is extended, by at most
    its own limit again. Every other wait, and a SUBSCRIBE no wait follows, is the
    suite's own. A SUBACK that never comes ends the wait and is left to the test's
    assertions.
    """
    import mqtt.clients.V5.main as client_main

    orig_subscribe = client_main.Client.subscribe
    orig_waitfor = suite.Test.waitfor
    last = []

    def subscribe(self, *args, **kwargs):
        msgid = orig_subscribe(self, *args, **kwargs)
        last[:] = [(self.callback, msgid)]
        return msgid

    def waitfor(self, queue, depth, limit):
        orig_waitfor(self, queue, depth, limit)
        if not last or not any(queue is cb.subscribeds for cb in (suite.callback, suite.callback2)):
            return
        callback, msgid = last[0]
        deadline = time.monotonic() + limit
        while all(acked != msgid for acked, _ in callback.subscribeds) and time.monotonic() < deadline:
            time.sleep(0.01)

    client_main.Client.subscribe = subscribe
    suite.Test.waitfor = waitfor

    def undo():
        client_main.Client.subscribe = orig_subscribe
        suite.Test.waitfor = orig_waitfor

    return undo


def _load(interop_dir, host, port):
    sys.path.insert(0, interop_dir)
    import client_test5  # noqa: E402  (path set above)

    widen_connack_read()
    await_the_last_suback(client_test5)

    # setData() declares host/port global but does not assign them; set them here
    # so they survive into setUpClass. topic_prefix is likewise only assigned in
    # the suite's own __main__ (not setData), yet test_shared_subscriptions reads
    # it -- set it to the same value __main__ uses so that test can run.
    client_test5.host = host
    client_test5.port = port
    client_test5.topic_prefix = "client_test5/"
    return client_test5


def main(argv):
    if len(argv) < 4:
        print(__doc__, file=sys.stderr)
        return 2
    interop_dir, host, port, what = argv[0], argv[1], int(argv[2]), argv[3]
    mod = _load(interop_dir, host, port)

    names = sorted(
        n for n in dir(mod.Test) if n.startswith("test_") and callable(getattr(mod.Test, n))
    )
    if what == "--list":
        for n in names:
            print(n)
        return 0

    if what not in names:
        print("unknown test: %s" % what, file=sys.stderr)
        return 1

    suite = unittest.TestLoader().loadTestsFromNames([what], mod.Test)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
