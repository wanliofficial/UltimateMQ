#!/usr/bin/env python3
"""QoS 0 and QoS 2 behaviour matrix over the wire.

The existing probes each cover one slice: qos2_exactly_once_test.py drives a
full PUBLISH/PUBREC/PUBREL/PUBCOMP handshake, recvmax_window_test.py pins the
Receive Maximum window, and qos2_unknown_id_test.py pins the stray-ack rules.
None of them answer the questions a client actually asks of a broker:

  * does a QoS 0 publish cost a packet identifier and an acknowledgement?
  * is a QoS 0 message pending for an offline session buffered in memory and
    kept out of the durable state? (§3.1.2.4 makes the buffering optional, so
    this pins the policy the README documents rather than a MUST.)
  * is the outbound QoS the MINIMUM of the published QoS and the subscription's
    Maximum QoS -- in both directions? (MQTT-3.8.4-6 / MQTT-3.3.4-1)
  * is a QoS 2 message that is downgraded to a QoS 1 or QoS 0 subscriber still
    delivered exactly once, and with the right packet-id discipline?
  * does a QoS 2 message survive an offline session and still arrive once?
  * is exactly-once scoped to the PUBLISH packet-id flow, not to the payload?

Each case starts its own broker on its own port. Usage:

    qos0_qos2_matrix_test.py <binary> <port>

Exit code is 0 only when every case passes.
"""
import os
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time

HOST = "127.0.0.1"
BIN = sys.argv[1]
PORT = [int(sys.argv[2])]

CONNACK = 0x20
PUBLISH = 0x30
PUBACK = 0x40
PUBREC = 0x50
PUBREL = 0x62
PUBCOMP = 0x70
SUBACK = 0x90
DISCONNECT = 0xE0
PINGREQ = 0xC0
PINGRESP = 0xD0

SUCCESS = 0x00
SESSION_PRESENT = 0x01

# CONNECT property: Session Expiry Interval (0x11, four-byte integer).
PROP_SESSION_EXPIRY = 0x11

# Protocol level of the fixture currently running. MQTT 3.1.1 has no property
# section at all, so the SUBSCRIBE and PUBLISH builders must omit the property
# length prefix for it -- emitting one makes the packet malformed for that
# version and the broker rightly closes the connection.
PROTOCOL_VERSION = [5]


def enc_len(n):
    out = b""
    while True:
        d = n % 128
        n //= 128
        if n:
            d |= 0x80
        out += bytes([d])
        if not n:
            return out


def utf8(x):
    if isinstance(x, str):
        x = x.encode()
    return struct.pack("!H", len(x)) + x


def connect(client_id, version=5, clean_start=True, session_expiry=None):
    flags = 0x02 if clean_start else 0x00
    props = b""
    if session_expiry is not None:
        assert version == 5, "Session Expiry Interval is an MQTT 5 property"
        props = bytes([PROP_SESSION_EXPIRY]) + struct.pack("!I", session_expiry)
    # MQTT 3.1.1 has no property section: the Client Id follows the Keep Alive.
    tail = (enc_len(len(props)) + props) if version == 5 else b""
    body = (utf8("MQTT") + bytes([version, flags]) + struct.pack("!H", 60)
            + tail + utf8(client_id))
    return bytes([0x10]) + enc_len(len(body)) + body


def properties():
    """The property-section prefix for the running protocol version.

    Empty for MQTT 3.1.1, where the section does not exist (MQTT-3.8.2-1,
    MQTT-3.3.2-1); a zero-length prefix for MQTT 5.
    """
    return enc_len(0) if PROTOCOL_VERSION[0] == 5 else b""


def subscribe(packet_id, topic_filter, qos):
    body = struct.pack("!H", packet_id) + properties() + utf8(topic_filter) + bytes([qos])
    return bytes([0x82]) + enc_len(len(body)) + body


def publish(topic, payload, qos=0, packet_id=0, dup=False, retain=False):
    header = PUBLISH | (qos << 1)
    if dup:
        header |= 0x08
    if retain:
        header |= 0x01
    body = utf8(topic)
    if qos > 0:
        body += struct.pack("!H", packet_id)
    body += properties() + payload
    return bytes([header]) + enc_len(len(body)) + body


def ack(kind, packet_id):
    return bytes([kind]) + enc_len(2) + struct.pack("!H", packet_id)


def recv_exact(sock, n):
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError("closed after %d of %d bytes" % (len(buf), n))
        buf += chunk
    return buf


def read_packet(sock, timeout=2.0):
    """Return (header, body) with the Remaining Length stripped, or None on
    timeout."""
    sock.settimeout(timeout)
    try:
        header = recv_exact(sock, 1)[0]
    except socket.timeout:
        return None
    mult, val = 1, 0
    while True:
        b = recv_exact(sock, 1)[0]
        val += (b & 127) * mult
        mult *= 128
        if not b & 128:
            break
    return header, (recv_exact(sock, val) if val else b"")


def skip_vbi(body, off):
    mult, val = 1, 0
    while True:
        b = body[off]
        off += 1
        val += (b & 127) * mult
        mult *= 128
        if not b & 128:
            return off, val


def parse_publish(header, body):
    """Return dict(topic, qos, dup, retain, pid, payload)."""
    qos = (header >> 1) & 0x03
    tlen = struct.unpack("!H", body[0:2])[0]
    topic = body[2:2 + tlen].decode()
    off = 2 + tlen
    pid = None
    if qos > 0:
        pid = struct.unpack("!H", body[off:off + 2])[0]
        off += 2
    if PROTOCOL_VERSION[0] == 5:
        # MQTT 5 only: a property length precedes the payload.
        off, _plen = skip_vbi(body, off)
    return {"topic": topic, "qos": qos, "dup": bool(header & 0x08),
            "retain": bool(header & 0x01), "pid": pid, "payload": body[off:]}


def expect_publish(sock, timeout=2.0):
    pkt = read_packet(sock, timeout)
    assert pkt is not None, "expected a PUBLISH, got nothing"
    header, body = pkt
    assert header & 0xF0 == PUBLISH, "expected PUBLISH, got 0x%02X" % header
    return parse_publish(header, body)


def drain(sock, budget=0.6):
    """Collect packets until the socket is quiet for `budget` seconds."""
    out = []
    while True:
        pkt = read_packet(sock, budget)
        if pkt is None:
            return out
        out.append(pkt)


def expect_quiet(sock, budget=0.6):
    pkt = read_packet(sock, budget)
    assert pkt is None, "expected no packet, got header 0x%02X" % pkt[0]


def start(state_file=None, port=None):
    """Start a broker. Returns (proc, port, workdir).

    `state_file` enables UMQ_STATE_FILE so a case can stop the broker and start
    it again against the same durable state; `port` reuses a port the previous
    instance had (a restart), otherwise a fresh one is allocated.
    """
    if port is None:
        PORT[0] += 1
        port = PORT[0]
    workdir = os.path.dirname(state_file) if state_file else \
        tempfile.mkdtemp(prefix="umq-qos02-")
    env = dict(os.environ)
    env["MQTT_PORT"] = str(port)
    if state_file:
        env["UMQ_STATE_FILE"] = state_file
    proc = subprocess.Popen([BIN], env=env, cwd=workdir,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    deadline = time.time() + 5
    while time.time() < deadline:
        try:
            c = socket.create_connection((HOST, port), timeout=0.2)
            c.close()
            time.sleep(0.25)
            return proc, port, workdir
        except OSError:
            time.sleep(0.05)
    proc.kill()
    raise RuntimeError("server did not start")


def stop(proc, workdir):
    # A case that restarts the broker hands this function a process it already
    # stopped, so only signal one that is still alive: signalling a reaped pid
    # raises ProcessLookupError and would mask the assertion that failed.
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    time.sleep(0.5)


results = []


def case(name, fn):
    try:
        info = fn()
        results.append((name, True))
        print("PASS " + name + ((" :: " + info) if info else ""))
    except AssertionError as exc:
        results.append((name, False))
        print("FAIL " + name + " :: assert: %s" % exc)
    except Exception as exc:  # noqa: BLE001
        results.append((name, False))
        print("FAIL " + name + " :: %s: %r" % (type(exc).__name__, exc))


class Fixture:
    """A broker plus two connected clients, cleaned up together."""

    def __init__(self, n_clients=2, version=5, auto_connect=True):
        self.proc, self.port, self.workdir = start()
        self.socks = []
        self.version = version
        PROTOCOL_VERSION[0] = version
        try:
            for i in range(n_clients):
                s = socket.create_connection((HOST, self.port), timeout=5)
                self.socks.append(s)
                if auto_connect:
                    self.connect_client(s, "c%d-%d" % (i, id(s)))
        except Exception:
            self.close()
            raise

    def connect_client(self, sock, client_id, clean_start=True, session_expiry=None):
        sock.sendall(connect(client_id, self.version, clean_start, session_expiry))
        pkt = read_packet(sock, 5)
        assert pkt is not None, "no CONNACK"
        header, body = pkt
        assert header & 0xF0 == CONNACK, "expected CONNACK, got 0x%02X" % header
        return body

    def subscribe(self, sock, topic_filter, qos, packet_id=1):
        sock.sendall(subscribe(packet_id, topic_filter, qos))
        header, body = read_packet(sock, 5)
        assert header & 0xF0 == SUBACK, "expected SUBACK, got 0x%02X" % header
        return body

    def close(self):
        for s in self.socks:
            try:
                s.close()
            except OSError:
                pass
        stop(self.proc, self.workdir)


def qos2_pub_leg(pub, pid, topic, payload):
    """Publisher side of a QoS 2 flow, driven to PUBCOMP."""
    pub.sendall(publish(topic, payload, qos=2, packet_id=pid))
    header, body = read_packet(pub, 3)
    assert header == PUBREC, "expected PUBREC, got 0x%02X" % header
    assert struct.unpack("!H", body[0:2])[0] == pid
    pub.sendall(ack(PUBREL, pid))
    header, body = read_packet(pub, 3)
    assert header == PUBCOMP, "expected PUBCOMP, got 0x%02X" % header


def complete_qos2_sub_leg(sub, packet, timeout=2.0):
    """Subscriber side of a QoS 2 delivery, driven to PUBCOMP."""
    sub.sendall(ack(PUBREC, packet["pid"]))
    header, body = read_packet(sub, timeout)
    assert header == PUBREL, "expected PUBREL, got 0x%02X" % header
    assert struct.unpack("!H", body[0:2])[0] == packet["pid"]
    sub.sendall(ack(PUBCOMP, packet["pid"]))


# ---------------------------------------------------------------------------
# QoS 0
# ---------------------------------------------------------------------------

def case_qos0_publish_costs_no_ack():
    fx = Fixture()
    try:
        pub, sub = fx.socks
        fx.subscribe(sub, "q0/a", 0)
        pub.sendall(publish("q0/a", b"fire-and-forget", qos=0))
        got = expect_publish(sub)
        assert got["qos"] == 0, "outbound QoS %d, expected 0" % got["qos"]
        assert got["pid"] is None, "a QoS 0 PUBLISH must not carry a packet id"
        assert got["payload"] == b"fire-and-forget"
        # No acknowledgement on either leg: the next thing the publisher sees
        # is its PINGRESP, not some broker ack.
        expect_quiet(pub, 0.4)
        pub.sendall(bytes([PINGREQ, 0x00]))
        header, _ = read_packet(pub, 2)
        assert header == PINGRESP, "publisher got 0x%02X, expected PINGRESP" % header
        return "QoS 0 PUBLISH had no PUBACK and no packet id"
    finally:
        fx.close()


def case_qos0_offline_buffer_is_memory_only():
    """QoS 0 pending for an offline session: buffered in memory, never on disk.

    §3.1.2.4 lists "Optionally, QoS 0 messages pending transmission to the
    Client" among the server's session state, so keeping or dropping them is a
    policy choice the spec permits either way -- not a MUST. This broker keeps
    them (the offline queue is the same buffer QoS>0 uses) but the buffer is
    memory-only, which is what the README promises: QoS 0 messages are not
    persisted. Both halves are pinned here, because "not persisted" on its own
    would also be satisfied by dropping QoS 0 while the session is offline.
    """
    workdir = tempfile.mkdtemp(prefix="umq-qos02-")
    state_file = os.path.join(workdir, "state.db")
    proc, port, _ = start(state_file=state_file)
    socks = []

    def open_client(client_id, clean_start, session_expiry=None):
        sock = socket.create_connection((HOST, port), timeout=5)
        socks.append(sock)
        sock.sendall(connect(client_id, 5, clean_start, session_expiry))
        pkt = read_packet(sock, 5)
        assert pkt is not None, "no CONNACK for " + client_id
        assert pkt[0] & 0xF0 == CONNACK, "expected CONNACK, got 0x%02X" % pkt[0]
        return sock, pkt[1]

    try:
        # A durable session subscribes at QoS 0 and goes away.
        sub, _ = open_client("offline-q0", True, session_expiry=300)
        sub.sendall(subscribe(1, "q0/offline", 0))
        assert read_packet(sub, 5)[0] & 0xF0 == SUBACK, "no SUBACK"
        sub.close()
        socks.remove(sub)

        pub, _ = open_client("pub-q0", True)
        pub.sendall(publish("q0/offline", b"buffered-in-memory", qos=0))
        expect_quiet(pub, 0.3)

        # In memory: the copy the session was holding is replayed on resume, at
        # QoS 0 and with no packet id -- exactly the packet it would have got
        # live. Buffering it is the spec's "Optionally".
        # The resume CONNECT repeats the Session Expiry Interval: an absent one
        # means 0 (MQTT-3.1.2-11), which would end the session at the NEXT
        # disconnect and make the restart below meaningless.
        back, connack = open_client("offline-q0", False, session_expiry=300)
        assert connack[0] & SESSION_PRESENT, "session was not preserved"
        got = expect_publish(back, 3)
        assert got["qos"] == 0, "replayed at QoS %d, expected 0" % got["qos"]
        assert got["pid"] is None, "a QoS 0 replay must not carry a packet id"
        assert got["payload"] == b"buffered-in-memory"
        expect_quiet(back, 0.5)
        back.close()
        socks.remove(back)

        # On disk: buffer one more, stop the broker gracefully (which flushes
        # the store), start it again on the same file. The durable session must
        # come back -- its subscription is persisted -- but the QoS 0 message
        # must not, because the offline queue is not part of the saved state.
        pub.sendall(publish("q0/offline", b"lost-on-restart", qos=0))
        expect_quiet(pub, 0.3)
        for sock in socks:
            sock.close()
        socks = []
        stop(proc, workdir)
        proc, port, _ = start(state_file=state_file, port=port)

        back, connack = open_client("offline-q0", False, session_expiry=300)
        assert connack[0] & SESSION_PRESENT, "the durable session did not survive the restart"
        assert read_packet(back, 1.0) is None, \
            "a QoS 0 message was persisted across the restart"
        return "QoS 0 buffered in memory for an offline session, dropped on restart"
    finally:
        for sock in socks:
            try:
                sock.close()
            except OSError:
                pass
        stop(proc, workdir)


def case_qos0_not_upgraded_by_subscriber():
    fx = Fixture()
    try:
        pub, sub = fx.socks
        fx.subscribe(sub, "q0/up", 2)
        pub.sendall(publish("q0/up", b"stays-qos0", qos=0))
        got = expect_publish(sub)
        assert got["qos"] == 0, "QoS 0 publish was upgraded to QoS %d" % got["qos"]
        assert got["pid"] is None
        return "QoS 0 stayed QoS 0 under a Maximum QoS 2 subscription"
    finally:
        fx.close()


def case_qos0_carries_packet_id_is_malformed():
    fx = Fixture(n_clients=1)
    try:
        cli = fx.socks[0]
        # MQTT-2.2.1-2: a QoS 0 PUBLISH MUST NOT contain a Packet Identifier.
        cli.sendall(bytes([PUBLISH]) + enc_len(7) + utf8("q0/bad") + b"\x00\x07")
        pkt = read_packet(cli, 2)
        assert pkt is not None, "broker stayed silent instead of rejecting the packet"
        header, body = pkt
        if header & 0xF0 == DISCONNECT:
            assert body and body[0] in (0x81, 0x82), (
                "DISCONNECT reason 0x%02X, expected MALFORMED (0x81) or "
                "PROTOCOL_ERROR (0x82)" % body[0])
            return "refused with DISCONNECT 0x%02X" % body[0]
        raise AssertionError("expected DISCONNECT 0x81/0x82, got 0x%02X" % header)
    finally:
        fx.close()


# ---------------------------------------------------------------------------
# QoS 2
# ---------------------------------------------------------------------------

def case_qos2_downgraded_to_qos1_delivered_once():
    fx = Fixture()
    try:
        pub, sub = fx.socks
        fx.subscribe(sub, "q2/down1", 1)
        qos2_pub_leg(pub, 7, "q2/down1", b"downgraded")
        got = expect_publish(sub)
        assert got["qos"] == 1, "expected outbound QoS 1, got %d" % got["qos"]
        sub.sendall(ack(PUBACK, got["pid"]))
        assert got["payload"] == b"downgraded"
        expect_quiet(sub, 0.5)
        return "QoS 2 -> subscription QoS 1: one copy, completed with PUBACK"
    finally:
        fx.close()


def case_qos2_downgraded_to_qos0_delivered_once():
    fx = Fixture()
    try:
        pub, sub = fx.socks
        fx.subscribe(sub, "q2/down0", 0)
        qos2_pub_leg(pub, 8, "q2/down0", b"to-qos0")
        got = expect_publish(sub)
        assert got["qos"] == 0, "expected outbound QoS 0, got %d" % got["qos"]
        assert got["pid"] is None, "a QoS 0 delivery must not carry a packet id"
        expect_quiet(sub, 0.5)
        return "QoS 2 -> subscription QoS 0: one copy, no packet id"
    finally:
        fx.close()


def case_qos2_survives_offline_session():
    fx = Fixture(n_clients=1, auto_connect=False)
    try:
        sub = fx.socks[0]
        fx.connect_client(sub, "offline-q2", clean_start=True, session_expiry=300)
        fx.subscribe(sub, "q2/offline", 2)
        sub.close()
        fx.socks.remove(sub)

        pub = socket.create_connection((HOST, fx.port), timeout=5)
        fx.socks.append(pub)
        fx.connect_client(pub, "pub-q2")
        qos2_pub_leg(pub, 9, "q2/offline", b"queued-exactly-once")

        back = socket.create_connection((HOST, fx.port), timeout=5)
        fx.socks.append(back)
        connack = fx.connect_client(back, "offline-q2", clean_start=False)
        assert connack[0] & SESSION_PRESENT, "session was not preserved"
        got = expect_publish(back, 3)
        assert got["qos"] == 2, "expected queued delivery at QoS 2, got %d" % got["qos"]
        assert got["payload"] == b"queued-exactly-once"
        complete_qos2_sub_leg(back, got, 3)
        expect_quiet(back, 0.8)
        return "offline QoS 2 message arrived once and completed at QoS 2"
    finally:
        fx.close()


def case_qos2_exactly_once_is_per_flow_not_per_payload():
    fx = Fixture()
    try:
        pub, sub = fx.socks
        fx.subscribe(sub, "q2/ids", 2)
        for pid in (11, 12):
            qos2_pub_leg(pub, pid, "q2/ids", b"same-bytes")
            got = expect_publish(sub)
            complete_qos2_sub_leg(sub, got)
        expect_quiet(sub, 0.8)
        return "two flows carrying identical bytes delivered twice (once per id)"
    finally:
        fx.close()


def case_qos2_packet_id_reuse_after_completion():
    fx = Fixture()
    try:
        pub, sub = fx.socks
        fx.subscribe(sub, "q2/reuse", 2)
        qos2_pub_leg(pub, 21, "q2/reuse", b"first")
        got = expect_publish(sub)
        complete_qos2_sub_leg(sub, got)
        # The same identifier is free again once PUBCOMP completed the flow.
        qos2_pub_leg(pub, 21, "q2/reuse", b"second")
        got = expect_publish(sub)
        complete_qos2_sub_leg(sub, got)
        expect_quiet(sub, 0.6)
        return "identifier 21 was reusable after PUBCOMP"
    finally:
        fx.close()


def case_qos2_packet_id_zero_is_refused():
    fx = Fixture(n_clients=1)
    try:
        cli = fx.socks[0]
        # MQTT-2.2.1-3: the Packet Identifier must be non-zero.
        cli.sendall(publish("q2/zero", b"x", qos=2, packet_id=0))
        pkt = read_packet(cli, 2)
        assert pkt is not None, "broker stayed silent on a zero packet id"
        header, body = pkt
        if header & 0xF0 == DISCONNECT:
            assert body and body[0] in (0x81, 0x82), (
                "DISCONNECT reason 0x%02X" % body[0])
            return "refused with DISCONNECT 0x%02X" % body[0]
        if header == PUBREC:
            raise AssertionError("PUBREC for packet id 0: a zero id accepted as a real flow")
        raise AssertionError("expected DISCONNECT 0x81/0x82, got 0x%02X" % header)
    finally:
        fx.close()


def case_qos2_subscriber_inflight_survives_reconnect():
    """Broker -> subscriber leg interrupted after PUBREC: the resumed session
    must re-send PUBREL (MQTT-4.4.0-1), not the PUBLISH, and complete once."""
    fx = Fixture(n_clients=2, auto_connect=False)
    try:
        pub, sub = fx.socks
        fx.connect_client(pub, "resume-pub")
        fx.connect_client(sub, "resume-q2-sub", clean_start=True, session_expiry=300)
        fx.subscribe(sub, "q2/resume", 2)
        qos2_pub_leg(pub, 31, "q2/resume", b"resume-me")
        got = expect_publish(sub)
        sub.sendall(ack(PUBREC, got["pid"]))
        header, _ = read_packet(sub, 2)
        assert header == PUBREL, "expected PUBREL, got 0x%02X" % header
        # Drop before PUBCOMP: the QoS 2 flow is half-complete on this leg.
        sub.close()
        fx.socks.remove(sub)

        back = socket.create_connection((HOST, fx.port), timeout=5)
        fx.socks.append(back)
        connack = fx.connect_client(back, "resume-q2-sub", clean_start=False)
        assert connack[0] & SESSION_PRESENT, "session was not preserved"
        header, body = read_packet(back, 3)
        assert header == PUBREL, "expected a re-sent PUBREL, got 0x%02X" % header
        assert struct.unpack("!H", body[0:2])[0] == got["pid"]
        back.sendall(ack(PUBCOMP, got["pid"]))
        assert read_packet(back, 1.0) is None, "the message was re-delivered as a new PUBLISH"
        return "resumed with PUBREL, not a duplicate PUBLISH"
    finally:
        fx.close()


def case_mqtt311_qos2_roundtrip_has_no_properties():
    """MQTT 3.1.1: the same QoS 2 flow, with no property section anywhere."""
    fx = Fixture(version=4)
    try:
        pub, sub = fx.socks
        fx.subscribe(sub, "v4/q2", 2)
        qos2_pub_leg(pub, 41, "v4/q2", b"v4-exactly-once")
        got = expect_publish(sub)
        assert got["qos"] == 2
        assert got["payload"] == b"v4-exactly-once", "3.1.1 payload was misparsed"
        complete_qos2_sub_leg(sub, got)
        expect_quiet(sub, 0.5)
        return "MQTT 3.1.1 QoS 2 completed with no property section"
    finally:
        fx.close()


CASES = [
    ("QoS 0: a publish carries no packet id and gets no acknowledgement",
     case_qos0_publish_costs_no_ack),
    ("QoS 0: buffered in memory for an offline session, never persisted",
     case_qos0_offline_buffer_is_memory_only),
    ("QoS 0: not upgraded by a Maximum QoS 2 subscription",
     case_qos0_not_upgraded_by_subscriber),
    ("MQTT-2.2.1-2: a QoS 0 PUBLISH carrying a packet id is refused",
     case_qos0_carries_packet_id_is_malformed),
    ("QoS 2 -> subscription QoS 1: downgraded, delivered once",
     case_qos2_downgraded_to_qos1_delivered_once),
    ("QoS 2 -> subscription QoS 0: downgraded, delivered once",
     case_qos2_downgraded_to_qos0_delivered_once),
    ("QoS 2: survives an offline session and arrives once",
     case_qos2_survives_offline_session),
    ("QoS 2: exactly-once is per flow, not per payload bytes",
     case_qos2_exactly_once_is_per_flow_not_per_payload),
    ("QoS 2: a packet id is reusable after PUBCOMP",
     case_qos2_packet_id_reuse_after_completion),
    ("MQTT-2.2.1-3: a QoS 2 PUBLISH with packet id 0 is refused",
     case_qos2_packet_id_zero_is_refused),
    ("MQTT-4.4.0-1: an interrupted subscriber leg resumes with PUBREL",
     case_qos2_subscriber_inflight_survives_reconnect),
    ("MQTT 3.1.1: QoS 2 round-trip with no property section",
     case_mqtt311_qos2_roundtrip_has_no_properties),
]


def main():
    for name, fn in CASES:
        case(name, fn)
    passed = sum(1 for _, ok in results if ok)
    print("\nSUMMARY: %d/%d passed" % (passed, len(results)))
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
