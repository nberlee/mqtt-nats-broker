#!/usr/bin/env python3
"""Self-test for paho_driver.py's CONNACK widening, against the pinned suite.

Usage:
  paho_driver_selftest.py <interop_dir>

A fake broker answers CONNECT with a CONNACK after CONNACK_DELAY seconds, longer
than the suite's own 0.3 s read and shorter than CONNACK_READ_TIMEOUT, and then
sends nothing. The test requires that:

  1. without the widening, the suite's Client.connect times out (the fake really
     exercises the 0.3 s read, so the checks below are not vacuous);
  2. with it, Client.connect succeeds;
  3. right after it, the socket's timeout is the suite's 0.3 s again, so the widened
     value does not slow the sends that follow;
  4. a read outside Client.connect still times out within a second, because
     several suite tests rely on the 0.3 s timeout to show a packet is absent;
  5. a CONNECT re-sent on the open socket (newsocket=False) is not widened, because
     a receiver thread may be reading that socket and a timeout is the socket's;
  6. undoing the widening restores the original behaviour.

A suite revision that renames or moves getPacket or Client.connect fails here
rather than silently dropping the widening. Exit status 0 on success, 1 otherwise.
"""
import os
import socket
import sys
import threading
import time

CONNACK_DELAY = 1.0
# The timeout the suite's getPacket sets before every read.
SUITE_READ_TIMEOUT = 0.3
# MQTT 5.0 CONNACK: no session present, reason Success, no properties.
CONNACK = bytes([0x20, 0x03, 0x00, 0x00, 0x00])


def _read_packet(conn):
    first = conn.recv(1)
    if not first:
        return False
    length, shift = 0, 0
    while True:
        digit = conn.recv(1)
        if not digit:
            return False
        length |= (digit[0] & 0x7F) << shift
        shift += 7
        if not digit[0] & 0x80:
            break
    while length > 0:
        chunk = conn.recv(length)
        if not chunk:
            return False
        length -= len(chunk)
    return True


def _serve(listener, stop):
    while not stop.is_set():
        try:
            conn, _ = listener.accept()
        except OSError:
            return
        threading.Thread(target=_answer, args=(conn, stop), daemon=True).start()


def _answer(conn, stop):
    with conn:
        try:
            if not _read_packet(conn):
                return
            time.sleep(CONNACK_DELAY)
            conn.sendall(CONNACK)
            # Then stay silent until the client goes away.
            while not stop.is_set() and conn.recv(1024):
                pass
        except OSError:
            return


def main(argv):
    if len(argv) != 1:
        print(__doc__, file=sys.stderr)
        return 2
    sys.path.insert(0, argv[0])
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import mqtt.clients.V5 as mqtt_client  # noqa: E402  (path set above)
    import mqtt.formats.MQTTV5 as MQTTV5  # noqa: E402
    import paho_driver  # noqa: E402

    if not 0.3 < CONNACK_DELAY < paho_driver.CONNACK_READ_TIMEOUT:
        print("selftest: CONNACK_DELAY must lie between 0.3 s and the widened read", file=sys.stderr)
        return 1

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(8)
    port = listener.getsockname()[1]
    stop = threading.Event()
    threading.Thread(target=_serve, args=(listener, stop), daemon=True).start()

    def connect():
        client = mqtt_client.Client(b"paho-driver-selftest")
        client.connect(host="127.0.0.1", port=port, cleanstart=True)
        return client

    failures = []
    try:
        # 1. Unwidened, the suite's own read times out.
        try:
            connect().sock.close()
            failures.append("unwidened connect succeeded: the fake does not exercise the 0.3 s read")
        except socket.timeout:
            pass

        undo = paho_driver.widen_connack_read()
        try:
            # 2. Widened, the CONNACK is read.
            try:
                client = connect()
            except socket.timeout:
                failures.append("widened connect timed out before a %.1f s CONNACK" % CONNACK_DELAY)
                client = None
            # 3. The widened timeout does not outlive the CONNACK read: the socket is back
            # at the suite's own value before anything else reads or writes on it.
            if client is not None and client.sock.gettimeout() != SUITE_READ_TIMEOUT:
                failures.append("after connect the socket timeout is %r, not the suite's %r"
                                % (client.sock.gettimeout(), SUITE_READ_TIMEOUT))
            # 4. A read outside connect keeps the suite's timeout.
            if client is not None:
                began = time.monotonic()
                try:
                    MQTTV5.getPacket(client.sock)
                    failures.append("a read outside connect returned a packet the fake never sent")
                except socket.timeout:
                    took = time.monotonic() - began
                    if took >= 1.0:
                        failures.append("a read outside connect waited %.2f s, not the suite's 0.3 s" % took)
            # 5. A CONNECT re-sent on the open socket (newsocket=False) is not widened:
            # that socket may have a receiver thread reading it. The fake never answers
            # it, so the suite's own read times out.
            if client is not None:
                began = time.monotonic()
                try:
                    client.connect(host="127.0.0.1", port=port, cleanstart=True, newsocket=False)
                    failures.append("a CONNECT re-sent on the open socket got a CONNACK the fake never sent")
                except socket.timeout:
                    took = time.monotonic() - began
                    if took >= 1.0:
                        failures.append("a CONNECT re-sent on the open socket waited %.2f s, not the suite's 0.3 s"
                                        % took)
                client.sock.close()
        finally:
            undo()

        # 6. Undone, the suite's own read times out again.
        try:
            connect().sock.close()
            failures.append("connect succeeded after the widening was undone")
        except socket.timeout:
            pass
    finally:
        stop.set()
        listener.close()

    for f in failures:
        print("selftest: " + f, file=sys.stderr)
    if failures:
        return 1
    print("paho_driver selftest: CONNACK read widened to %.1f s, other reads unchanged"
          % paho_driver.CONNACK_READ_TIMEOUT)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
