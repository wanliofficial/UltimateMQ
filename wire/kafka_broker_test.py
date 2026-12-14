#!/usr/bin/env python3
"""Kafka wire probe: Produce/Fetch, ApiVersions, partition management and Connect.

Wire layouts follow the Apache Kafka protocol message schemas: Produce v2/v3,
Fetch v0, ApiVersions v0/v4, ElectLeaders v1, and flexible AlterPartitions v0
(request header v2 / response header v1). Connect endpoints follow the Kafka
Connect REST API; this broker intentionally reports no running connector tasks.
"""
import http.client
import json
import os
import socket
import struct
import subprocess
import sys
import tempfile
import time
import zlib

# The ApiVersions table the broker advertises, as (minimum, maximum) per API
# key. It must stay identical to apiRanges() in src/KafkaConnection.cpp: clients
# choose their request version from this response, so drift is a compatibility
# break rather than a cosmetic difference.
EXPECTED_API_RANGES = {
    0: (0, 11),   # Produce
    1: (0, 16),   # Fetch
    2: (0, 8),    # ListOffsets
    3: (0, 12),   # Metadata
    8: (0, 9),    # OffsetCommit
    9: (0, 9),    # OffsetFetch
    10: (0, 4),   # FindCoordinator
    11: (0, 9),   # JoinGroup
    12: (0, 4),   # Heartbeat
    13: (0, 5),   # LeaveGroup
    14: (0, 5),   # SyncGroup
    15: (0, 5),   # DescribeGroups
    16: (0, 5),   # ListGroups
    17: (0, 1),   # SaslHandshake
    18: (0, 3),   # ApiVersions
    19: (0, 7),   # CreateTopics
    20: (0, 6),   # DeleteTopics
    21: (0, 2),   # DeleteRecords
    22: (0, 5),   # InitProducerId
    23: (0, 4),   # OffsetForLeaderEpoch
    24: (0, 5),   # AddPartitionsToTxn
    25: (0, 4),   # AddOffsetsToTxn
    26: (0, 4),   # EndTxn
    27: (0, 1),   # WriteTxnMarkers
    28: (0, 4),   # TxnOffsetCommit
    29: (0, 3),   # DescribeAcls
    30: (0, 3),   # CreateAcls
    31: (0, 3),   # DeleteAcls
    32: (0, 4),   # DescribeConfigs
    33: (0, 2),   # AlterConfigs
    35: (0, 4),   # DescribeLogDirs
    36: (0, 2),   # SaslAuthenticate
    37: (0, 3),   # CreatePartitions
    42: (0, 2),   # DeleteGroups
    43: (0, 2),   # ElectLeaders
    44: (0, 1),   # IncrementalAlterConfigs
    46: (0, 0),   # ListPartitionReassignments
    47: (0, 0),   # OffsetDelete
    56: (0, 3),   # AlterPartitions
    60: (0, 1),   # DescribeCluster
    61: (0, 0),   # DescribeProducers
    65: (0, 0),   # DescribeTransactions
    66: (0, 1),   # ListTransactions
    75: (0, 0),   # DescribeTopicPartitions
}


class Reader:
    def __init__(self, data):
        self.data = data
        self.pos = 0

    def take(self, size):
        result = self.data[self.pos:self.pos + size]
        assert len(result) == size, "truncated wire value"
        self.pos += size
        return result

    def i8(self):
        return struct.unpack(">b", self.take(1))[0]

    def i16(self):
        return struct.unpack(">h", self.take(2))[0]

    def i32(self):
        return struct.unpack(">i", self.take(4))[0]

    def i64(self):
        return struct.unpack(">q", self.take(8))[0]

    def string(self, nullable=False):
        size = self.i16()
        if nullable and size == -1:
            return None
        assert size >= 0
        return self.take(size).decode()

    def uvarint(self):
        value = 0
        for shift in range(0, 35, 7):
            byte = self.i8() & 0xff
            value |= (byte & 0x7f) << shift
            if not byte & 0x80:
                return value
        raise AssertionError("invalid unsigned varint")

    def compact_string(self, nullable=False):
        size = self.uvarint()
        if nullable and size == 0:
            return None
        assert size > 0
        return self.take(size - 1).decode()

    def array(self):
        size = self.i32()
        assert size >= 0
        return size

    def compact_array(self):
        size = self.uvarint()
        assert size > 0
        return size - 1

    def tags(self):
        for _ in range(self.uvarint()):
            self.uvarint()
            self.take(self.uvarint())

    def done(self):
        assert self.pos == len(self.data), "trailing response bytes"


def i8(value):
    return struct.pack(">b", value)


def i16(value):
    return struct.pack(">h", value)


def i32(value):
    return struct.pack(">i", value)


def i64(value):
    return struct.pack(">q", value)


def string(value, nullable=False):
    if value is None and nullable:
        return i16(-1)
    raw = value.encode()
    return i16(len(raw)) + raw


def uvarint(value):
    result = bytearray()
    while value >= 0x80:
        result.append((value & 0x7f) | 0x80)
        value >>= 7
    result.append(value)
    return bytes(result)


def varint(value):
    return uvarint(value * 2 if value >= 0 else -value * 2 - 1)


def crc32c(data):
    crc = 0xffffffff
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ (0x82f63b78 if crc & 1 else 0)
    return crc ^ 0xffffffff


def compact_string(value):
    return uvarint(len(value.encode()) + 1) + value.encode()


def record_batch(value):
    timestamp = 1700000000000
    record = (b"\x00" + varint(0) + varint(0) + varint(-1) +
              varint(len(value)) + value + varint(0))
    body = (i16(0) + i32(0) + i64(timestamp) + i64(timestamp) + i64(-1) +
            i16(-1) + i32(-1) + i32(1) + varint(len(record)) + record)
    return i64(0) + i32(len(body) + 9) + i32(-1) + i8(2) + struct.pack(">I", crc32c(body)) + body


def legacy_record(value):
    payload = b"\x01\x00" + i64(1700000000000) + i32(-1) + i32(len(value)) + value
    checksum = zlib.crc32(payload) & 0xffffffff
    if checksum >= 1 << 31:
        checksum -= 1 << 32
    return i64(0) + i32(len(payload) + 4) + i32(checksum) + payload


class Kafka:
    def __init__(self, port):
        self.socket = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.correlation = 0

    def close(self):
        self.socket.close()

    def recv(self, size):
        return recv_exact(self.socket, size)

    def request(self, key, version, body=b"", flexible=False):
        self.correlation += 1
        client = string("wire-probe")
        if flexible:
            client += uvarint(0)
        payload = i16(key) + i16(version) + i32(self.correlation) + client + body
        self.socket.sendall(i32(len(payload)) + payload)
        size = Reader(self.recv(4)).i32()
        response = Reader(self.recv(size))
        assert response.i32() == self.correlation
        if flexible and key != 18:
            response.tags()
        return response


def recv_exact(sock, size):
    chunks = []
    while size:
        chunk = sock.recv(size)
        assert chunk, "broker closed connection"
        chunks.append(chunk)
        size -= len(chunk)
    return b"".join(chunks)


def wait_ready(process, port):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise AssertionError("broker exited during startup")
        try:
            sock = socket.create_connection(("127.0.0.1", port), timeout=0.2)
            sock.close()
            return
        except OSError:
            time.sleep(0.05)
    raise AssertionError("broker did not start")


def free_port():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def launch(binary, port, connect_port, state, extra_env=None):
    env = os.environ.copy()
    env.update(FLOWMQ_KAFKA_PORT=str(port),
               FLOWMQ_KAFKA_ADVERTISED_HOST="127.0.0.1",
               FLOWMQ_KAFKA_STATE_FILE=state,
               FLOWMQ_KAFKA_CONNECT_PORT=str(connect_port))
    if extra_env:
        env.update(extra_env)
    process = subprocess.Popen([binary], env=env, stdout=subprocess.DEVNULL)
    wait_ready(process, port)
    return process


def check_connect(port):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    connection.request("GET", "/connectors")
    response = connection.getresponse()
    assert response.status == 200 and json.loads(response.read()) == []
    body = json.dumps({"name": "file-source", "config": {
        "connector.class": "org.example.FileStreamSource", "topic": "events"}})
    connection.request("POST", "/connectors", body, {"Content-Type": "application/json"})
    response = connection.getresponse()
    created = json.loads(response.read())
    assert response.status == 201 and created["type"] == "source", (response.status, created)
    connection.request("GET", "/connectors/file-source/status")
    response = connection.getresponse()
    status = json.loads(response.read())
    assert status["connector"]["state"] == "UNASSIGNED" and status["tasks"] == []
    connection.request("POST", "/connectors", body, {"Content-Type": "application/json"})
    duplicate = connection.getresponse()
    assert duplicate.status == 409, (duplicate.status, duplicate.read())
    connection.request("DELETE", "/connectors/file-source")
    response = connection.getresponse()
    assert response.status == 204
    response.read()
    connection.close()


def run_autocreate_off(binary):
    # FLOWMQ_KAFKA_AUTO_CREATE_TOPICS=0: Produce and Metadata must answer
    # UNKNOWN_TOPIC_OR_PARTITION (6) for an unknown topic instead of creating
    # it on the fly; only explicit CreateTopics may add topics.
    port = free_port()
    connect_port = free_port()
    with tempfile.TemporaryDirectory(prefix="flowmq-kafka-noautocreate-") as directory:
        state = os.path.join(directory, "state")
        process = launch(binary, port, connect_port, state,
                         {"FLOWMQ_KAFKA_AUTO_CREATE_TOPICS": "0"})
        try:
            client = Kafka(port)
            record = legacy_record(b"no-create")
            produce = client.request(0, 1, i16(1) + i32(5000) + i32(1) +
                                     string("absent") + i32(1) + i32(0) +
                                     i32(len(record)) + record)
            assert produce.i32() == 1 and produce.string() == "absent"
            assert produce.array() == 1 and produce.i32() == 0
            assert produce.i16() == 3, \
                "produce to an unknown topic must answer UNKNOWN_TOPIC_OR_PARTITION"
            assert produce.i64() == -1 and produce.i32() == 0
            produce.done()

            metadata = client.request(3, 0, i32(1) + string("absent"))
            assert metadata.array() == 1
            assert metadata.i32() == 1 and metadata.string() == "127.0.0.1"
            assert metadata.i32() == port
            assert metadata.array() == 1 and metadata.i16() == 3
            assert metadata.string() == "absent" and metadata.array() == 0
            metadata.done()
            client.close()
        finally:
            process.terminate()
            process.wait(timeout=5)
            assert process.returncode == 0


def check_stable_offsets(client):
    # KIP-447: exercise the complete transaction over real sockets, including
    # the require_stable bit and partition error in the flexible v7 response.
    topic, group, txn = "offset-stability", "workers-stability", "tx-stability"
    partition = i32(1) + string(topic) + i32(1) + i32(0)
    created = client.request(19, 0, i32(1) + string(topic) + i32(1) + i16(1) +
                             i32(0) + i32(0) + i32(3000))
    assert (created.array(), created.string(), created.i16()) == (1, topic, 0)
    created.done()

    def partition_ok(response):
        assert (response.array(), response.string(), response.array(), response.i32(),
                response.i16()) == (1, topic, 1, 0, 0)
        response.done()

    def fetch(stable):
        body = (compact_string(group) + uvarint(2) + compact_string(topic) + uvarint(2) +
                i32(0) + uvarint(0) + i8(stable) + uvarint(0))
        r = client.request(9, 7, body, flexible=True)
        assert (r.i32(), r.compact_array(), r.compact_string(), r.compact_array(), r.i32()) == (
            0, 1, topic, 1, 0)
        offset = r.i64()
        assert r.i32() == -1
        r.compact_string(nullable=True)
        error = r.i16()
        r.tags()  # partition
        r.tags()  # topic
        assert r.i16() == 0  # group error
        r.tags()
        r.done()
        return offset, error

    partition_ok(client.request(8, 0, string(group) + partition + i64(7) + i16(-1)))
    init = client.request(22, 0, string(txn) + i32(60000))
    assert (init.i32(), init.i16()) == (0, 0)
    identity = i64(init.i64()) + i16(init.i16())
    init.done()
    for commit in (False, True):
        added = client.request(25, 0, string(txn) + identity + string(group))
        assert (added.i32(), added.i16()) == (0, 0)
        added.done()
        staged = client.request(28, 0, string(txn) + string(group) + identity + partition +
                                i64(12) + i16(-1))
        assert staged.i32() == 0
        partition_ok(staged)
        assert fetch(False) == (7, 0)
        assert fetch(True) == (-1, 88), "pending offset must report UNSTABLE_OFFSET_COMMIT"
        ended = client.request(26, 0, string(txn) + identity + i8(commit))
        assert (ended.i32(), ended.i16()) == (0, 0)
        ended.done()
        assert fetch(True) == (12 if commit else 7, 0)
    deleted = client.request(20, 0, i32(1) + string(topic) + i32(3000))
    assert (deleted.array(), deleted.string(), deleted.i16()) == (1, topic, 0)
    deleted.done()
    print("PASS Kafka OffsetFetch require_stable: pending, aborted and committed", flush=True)


def run(binary, port):
    connect_port = free_port()
    with tempfile.TemporaryDirectory(prefix="flowmq-kafka-wire-") as directory:
        state = os.path.join(directory, "state")
        process = launch(binary, port, connect_port, state)
        try:
            client = Kafka(port)
            check_stable_offsets(client)
            versions = client.request(18, 0)
            assert versions.i16() == 0
            ranges = {}
            for _ in range(versions.array()):
                key, minimum, maximum = versions.i16(), versions.i16(), versions.i16()
                ranges[key] = (minimum, maximum)
            # Pinned against apiRanges() in src/KafkaConnection.cpp. A client
            # picks its request version from this table, so a silent change here
            # is a compatibility break: update both sides together.
            assert ranges == EXPECTED_API_RANGES, (
                "advertised API ranges drifted: "
                f"added={sorted(set(ranges) - set(EXPECTED_API_RANGES))} "
                f"dropped={sorted(set(EXPECTED_API_RANGES) - set(ranges))} "
                f"changed={ {k: (EXPECTED_API_RANGES[k], v) for k, v in ranges.items() if k in EXPECTED_API_RANGES and EXPECTED_API_RANGES[k] != v} }")
            assert all(minimum == 0 for minimum, _ in ranges.values())
            versions.done()

            configs = client.request(32, 0, i32(2) + i8(2) + string("events") + i32(-1) +
                                     i8(4) + string("1") + i32(1) + string("log.dirs"))
            assert configs.i32() == 0 and configs.array() == 2
            # Only topic configs are served: an unknown topic is
            # UNKNOWN_TOPIC_OR_PARTITION and a broker resource is INVALID_REQUEST,
            # both with a null message and no config entries.
            for resource_type, resource_name, error in [(2, "events", 3), (4, "1", 42)]:
                assert configs.i16() == error, (resource_type, configs.pos)
                assert configs.string(nullable=True) is None
                assert configs.i8() == resource_type and configs.string() == resource_name
                assert configs.array() == 0
            configs.done()

            versions_v4 = client.request(18, 4, compact_string("wire-probe") +
                                         compact_string("1") + uvarint(0), flexible=True)
            assert versions_v4.i16() == 35
            ranges_v4 = {}
            for _ in range(versions_v4.array()):
                key, minimum, maximum = versions_v4.i16(), versions_v4.i16(), versions_v4.i16()
                ranges_v4[key] = (minimum, maximum)
            # An unsupported ApiVersions version is answered in the v0 body shape
            # with UNSUPPORTED_VERSION and only the ApiVersions key, so a client
            # learns which version to retry with instead of guessing
            # (ApiVersionsResponse.fromError in Apache Kafka).
            assert ranges_v4 == {18: (0, 3)}, ranges_v4
            versions_v4.done()

            metadata = client.request(3, 0, i32(-1))
            metadata.array()
            assert metadata.i32() == 1
            assert metadata.string() == "127.0.0.1"
            assert metadata.i32() == port
            assert metadata.array() == 0
            metadata.done()

            metadata_v1 = client.request(3, 1, i32(-1))
            assert metadata_v1.array() == 1 and metadata_v1.i32() == 1
            metadata_host = metadata_v1.string()
            assert metadata_host == "127.0.0.1", metadata_host
            assert metadata_v1.i32() == port
            assert metadata_v1.string(nullable=True) is None
            assert metadata_v1.i32() == 1 and metadata_v1.array() == 0
            metadata_v1.done()

            created = client.request(19, 0, i32(1) + string("managed") +
                                     i32(2) + i16(1) + i32(0) + i32(0) + i32(3000))
            assert created.i32() == 1 and created.string() == "managed"
            assert created.i16() == 0
            created.done()
            deleted = client.request(20, 0, i32(1) + string("managed") + i32(3000))
            assert deleted.i32() == 1 and deleted.string() == "managed" and deleted.i16() == 0
            deleted.done()

            record = legacy_record(b"wire-value")
            produce = client.request(0, 1, i16(1) + i32(5000) + i32(1) +
                                     string("events") + i32(1) + i32(0) + i32(len(record)) + record)
            assert produce.i32() == 1
            assert produce.string() == "events"
            assert produce.array() == 1
            assert produce.i32() == 0
            assert produce.i16() == 0, produce.data.hex()
            assert produce.i64() == 0
            assert produce.i32() == 0
            produce.done()

            fetch = client.request(1, 0, i32(-1) + i32(100) + i32(1) +
                                   i32(1) + string("events") + i32(1) + i32(0) + i64(0) + i32(65536))
            assert fetch.array() == 1
            assert fetch.string() == "events"
            assert fetch.array() == 1
            assert fetch.i32() == 0 and fetch.i16() == 0
            assert fetch.i64() == 1
            messages = Reader(fetch.take(fetch.i32()))
            offset, size = messages.i64(), messages.i32()
            message = Reader(messages.take(size))
            checksum = struct.unpack(">I", message.data[:4])[0]
            assert checksum == zlib.crc32(message.data[4:]) & 0xffffffff
            message.i32()
            assert message.i8() == 0 and message.i8() == 0
            assert message.i32() == -1
            assert message.take(message.i32()) == b"wire-value"
            assert messages.done() is None and fetch.done() is None

            limited = client.request(1, 3, i32(-1) + i32(1) + i32(1) + i32(1) +
                                     i32(1) + string("events") + i32(1) +
                                     i32(0) + i64(0) + i32(65536))
            assert limited.i32() == 0 and limited.array() == 1 and limited.string() == "events"
            assert limited.array() == 1 and limited.i32() == 0 and limited.i16() == 0
            # max_bytes=1 cannot even hold the records length prefix: the
            # partition answers metadata only, with no records.
            assert limited.i64() == 1 and limited.take(limited.i32()) == b""
            limited.done()

            # Produce two records so the partition holds two (offsets 0 and
            # 1, 44 bytes each encoded), then fetch from offset 0 with a
            # response-level max_bytes that fits only the first. The broker
            # must return that record instead of dropping the whole
            # partition: the previous behaviour starved every partition that
            # followed a large record, because its high watermark kept
            # advancing while the consumer received nothing. A dedicated
            # topic keeps the restart-recovery assertion below (which expects
            # "events" to hold exactly one record) unchanged.
            second = legacy_record(b"wire-more!")
            produce_two = client.request(0, 1, i16(1) + i32(5000) + i32(1) +
                                         string("trunc") + i32(1) + i32(0) +
                                         i32(len(second)) + second)
            assert produce_two.i32() == 1 and produce_two.string() == "trunc"
            assert produce_two.array() == 1
            assert produce_two.i32() == 0 and produce_two.i16() == 0
            assert produce_two.i64() == 0
            assert produce_two.i32() == 0
            produce_two.done()
            more = legacy_record(b"wire-more2")
            produce_three = client.request(0, 1, i16(1) + i32(5000) + i32(1) +
                                           string("trunc") + i32(1) + i32(0) +
                                           i32(len(more)) + more)
            assert produce_three.i32() == 1 and produce_three.string() == "trunc"
            assert produce_three.array() == 1
            assert produce_three.i32() == 0 and produce_three.i16() == 0
            assert produce_three.i64() == 1
            assert produce_three.i32() == 0
            produce_three.done()
            truncated = client.request(1, 1, i32(-1) + i32(5000) + i32(1) +
                                       i32(1) + string("trunc") + i32(1) +
                                       i32(0) + i64(0) + i32(44))
            assert truncated.i32() == 0 and truncated.array() == 1
            assert truncated.string() == "trunc"
            assert truncated.array() == 1 and truncated.i32() == 0
            assert truncated.i16() == 0 and truncated.i64() == 2
            message_set = truncated.take(truncated.i32())
            assert len(message_set) == 44, "exactly the first record fits the quota"
            messages = Reader(message_set)
            message_offset = messages.i64()
            message = Reader(messages.take(messages.i32()))
            assert message_offset == 0
            assert message.i32() == (zlib.crc32(message.data[4:]) & 0xffffffff)
            assert message.i8() == 1 and message.i8() == 0
            assert message.i64() == 1700000000000
            assert message.i32() == -1
            assert message.take(message.i32()) == b"wire-more!"
            assert messages.done() is None and truncated.done() is None

            record_v2 = record_batch(b"wire-v2")
            produce_v2 = client.request(0, 2, i16(1) + i32(5000) + i32(1) +
                                        string("events.v2") + i32(1) + i32(0) +
                                        i32(len(record_v2)) + record_v2)
            assert produce_v2.i32() == 1 and produce_v2.string() == "events.v2"
            assert produce_v2.array() == 1 and produce_v2.i32() == 0
            assert produce_v2.i16() == 0 and produce_v2.i64() == 0
            assert produce_v2.i64() == -1 and produce_v2.i32() == 0
            produce_v2.done()

            record_v3 = record_batch(b"wire-v3")
            produce_v3 = client.request(0, 3, i16(-1) + i16(1) + i32(5000) + i32(1) +
                                        string("events.v3") + i32(1) + i32(0) +
                                        i32(len(record_v3)) + record_v3)
            assert produce_v3.i32() == 1 and produce_v3.string() == "events.v3"
            assert produce_v3.array() == 1 and produce_v3.i32() == 0
            assert produce_v3.i16() == 0 and produce_v3.i64() == 0
            assert produce_v3.i64() == -1 and produce_v3.i32() == 0
            produce_v3.done()

            # Metadata v0 has no null marker for the Topics array: an *empty*
            # array means "metadata for all topics" (the librdkafka-era form),
            # not "no topics".
            metadata_empty = client.request(3, 0, i32(0))
            assert metadata_empty.array() == 1
            assert metadata_empty.i32() == 1 and metadata_empty.string() == "127.0.0.1"
            assert metadata_empty.i32() == port
            names = set()
            for _ in range(metadata_empty.array()):
                assert metadata_empty.i16() == 0
                names.add(metadata_empty.string())
                for _ in range(metadata_empty.array()):
                    assert metadata_empty.i16() == 0
                    assert metadata_empty.i32() == 0 and metadata_empty.i32() == 1
                    assert metadata_empty.array() == 1 and metadata_empty.i32() == 1
                    assert metadata_empty.array() == 1 and metadata_empty.i32() == 1
            assert "events" in names, \
                "v0 empty topics array must return all topics, got %r" % names
            metadata_empty.done()

            # OffsetFetch for a partition with no committed offset must report
            # offset = -1 (the consumer then applies its own auto.offset.reset
            # policy), not a logStartOffset masquerading as a real commit.
            fetch_offsets = client.request(9, 0, string("probe-group") + i32(1) +
                                           string("events") + i32(1) + i32(0))
            assert fetch_offsets.array() == 1 and fetch_offsets.string() == "events"
            assert fetch_offsets.array() == 1 and fetch_offsets.i32() == 0
            assert fetch_offsets.i64() == -1, fetch_offsets.data.hex()
            fetch_offsets.string(nullable=True)
            assert fetch_offsets.i16() == 0
            fetch_offsets.done()

            # AlterPartitions v0 (flexible from v0, KIP-482). The request starts
            # with the requesting broker's identity, then the topics; the
            # response is throttle, top-level error, then per-partition
            # (index, error, leader, leader epoch, ISR, partition epoch).
            # Re-sending the current ISR is the idempotent case
            # (equalsAllowStalePartitionEpoch) and must succeed without bumping
            # the partition epoch.
            alter_body = (i32(1) + i64(0) +              # broker_id, broker_epoch
                          uvarint(2) + compact_string("events") +
                          uvarint(2) +                   # one partition
                          i32(0) + i32(0) +              # partition_index, leader_epoch
                          uvarint(2) + i32(1) +          # new_isr = [1]
                          i32(0) +                       # partition_epoch
                          uvarint(0) +                   # partition tagged fields
                          uvarint(0) +                   # topic tagged fields
                          uvarint(0))                    # request tagged fields
            alter = client.request(56, 0, alter_body, flexible=True)
            assert alter.i32() == 0, "throttle"
            assert alter.i16() == 0, "top-level error"
            assert alter.compact_array() == 1 and alter.compact_string() == "events"
            assert alter.compact_array() == 1
            assert alter.i32() == 0, "partition index"
            assert alter.i16() == 0, "partition error"
            assert alter.i32() == 1, "leader id"
            assert alter.i32() == 0, "leader epoch"
            assert alter.compact_array() == 1 and alter.i32() == 1, "isr"
            assert alter.i32() == 0, "partition epoch"
            alter.tags()  # partition
            alter.tags()  # topic
            alter.tags()  # response
            alter.done()

            # A broker id this node is not must be refused for the whole request
            # (KafkaApis answers STALE_BROKER_EPOCH with no topic results).
            stale = client.request(56, 0, i32(2) + i64(0) + uvarint(2) +
                                   compact_string("events") + uvarint(2) + i32(0) + i32(0) +
                                   uvarint(2) + i32(1) + i32(0) + uvarint(0) + uvarint(0) +
                                   uvarint(0),
                                   flexible=True)
            assert stale.i32() == 0 and stale.i16() == 77, "STALE_BROKER_EPOCH"
            assert stale.compact_array() == 0
            stale.tags()
            stale.done()

            elect = client.request(43, 1, i8(0) + i32(1) + string("events") +
                                   i32(1) + i32(0) + i32(5000))
            assert elect.i32() == 0 and elect.i16() == 0
            assert elect.array() == 1 and elect.string() == "events"
            assert elect.array() == 1 and elect.i32() == 0 and elect.i16() == 0
            assert elect.string(nullable=True) is None
            elect.done()
            client.close()
            check_connect(connect_port)
        finally:
            process.terminate()
            process.wait(timeout=5)
            assert process.returncode == 0

        process = launch(binary, port, connect_port, state)
        try:
            client = Kafka(port)
            offsets = client.request(2, 0, i32(-1) + i32(1) + string("events") +
                                     i32(1) + i32(0) + i64(-1) + i32(1))
            assert offsets.array() == 1 and offsets.string() == "events"
            assert offsets.array() == 1 and offsets.i32() == 0 and offsets.i16() == 0
            assert offsets.array() == 1
            recovered_offset = offsets.i64()
            assert recovered_offset == 1, recovered_offset
            offsets.done()
            client.close()
        finally:
            process.terminate()
            process.wait(timeout=5)
            assert process.returncode == 0

        run_autocreate_off(binary)
    print("Kafka wire probe passed")


def main():
    if len(sys.argv) != 3:
        print("usage: kafka_broker_test.py <flowmq_kafka> <port>", file=sys.stderr)
        return 2
    run(os.path.abspath(sys.argv[1]), int(sys.argv[2]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
