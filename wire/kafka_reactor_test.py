#!/usr/bin/env python3
"""Kafka reactor: pipelining, write backpressure, half-close and fd churn.

The gtest suite calls the request handlers directly and kafka_broker_test.py
drives one request at a time, so neither exercises the event loop. These cases
pin the behaviour the loop owns, on both the epoll and the kqueue build:

  * several requests written before any response is read stay in request order,
    and the loop stops reading while one is executing (TCP window backpressure);
  * a response larger than the socket buffer is queued and flushed once the
    peer drains it, which only works if write interest is registered and
    cleared around every partial send;
  * a peer that half-closes after sending still receives its response, then is
    closed;
  * an unparseable frame length closes the connection instead of spinning;
  * many connections are served concurrently, and descriptor churn (abrupt
    resets, recycled descriptor numbers) leaves the loop healthy.

Kafka has no framing rule here beyond the 4-byte length prefix, so the request
shapes are the ones in kafka_broker_test.py: Metadata v0, Produce v1, Fetch v0.
"""
import os
import socket
import struct
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kafka_broker_test as wire  # sibling probe: encoders, Reader, launch
from kafka_broker_test import Reader, i16, i32, i64, string, legacy_record

CLIENT_ID = b"reactor-probe"


def connect(port, timeout=20):
    sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return sock


def exactly(sock, size):
    chunks = []
    remaining = size
    while remaining:
        chunk = sock.recv(min(remaining, 1 << 20))
        assert chunk, "broker closed the connection"
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def request_frame(correlation, key, version, body):
    payload = (i16(key) + i16(version) + i32(correlation) + i16(len(CLIENT_ID)) +
               CLIENT_ID + body)
    return i32(len(payload)) + payload


def read_response(sock, correlation):
    """Read one framed response and consume the header's correlation id."""
    response = Reader(exactly(sock, Reader(exactly(sock, 4)).i32()))
    assert response.i32() == correlation, "response correlation id out of order"
    return response


def metadata_body(topic="reactor"):
    return i32(1) + string(topic)


def check_metadata(response, topic="reactor"):
    assert response.array() == 1, "one broker"
    node = response.i32()
    response.string()
    response.i32()
    assert node == 1
    assert response.array() == 1, "one topic"
    assert response.i16() == 0 and response.string() == topic
    assert response.array() == 1, "one partition"
    assert response.i16() == 0, "partition error"
    assert response.i32() == 0, "partition index"
    assert response.i32() == 1, "leader"
    assert response.array() == 1 and response.i32() == 1, "replicas"
    assert response.array() == 1 and response.i32() == 1, "isr"
    response.done()


def create_topic(port, topic, partitions=1):
    client = wire.Kafka(port)
    try:
        created = client.request(19, 0, i32(1) + string(topic) + i32(partitions) + i16(1) +
                                 i32(0) + i32(0) + i32(3000))
        assert created.array() == 1 and created.string() == topic
        assert created.i16() == 0, "CreateTopics failed"
        created.done()
    finally:
        client.close()


def check_pipelining(port, count=64):
    sock = connect(port)
    try:
        # Every request goes out before a single response is read, so the loop
        # has to keep the remaining frames buffered while one executes.
        sock.sendall(b"".join(request_frame(index + 1, 3, 0, metadata_body())
                              for index in range(count)))
        for index in range(count):
            check_metadata(read_response(sock, index + 1))
    finally:
        sock.close()


def parse_legacy_message_set(data):
    """Walk a legacy message set. Fetch v0 is answered in magic 0 format, which
    has no timestamp; magic 1 adds one (KIP-32)."""
    messages = Reader(data)
    values = []
    while messages.pos < len(data):
        messages.i64()  # offset
        message = Reader(messages.take(messages.i32()))
        message.i32()  # crc
        magic = message.i8()
        assert magic in (0, 1), "unexpected message magic %d" % magic
        message.i8()  # attributes
        if magic >= 1:
            message.i64()  # timestamp
        keySize = message.i32()
        assert keySize <= 0, "this broker never writes a message key"
        values.append(message.take(message.i32()))
        message.done()
    return values


def check_write_backpressure(port, records=48, size=48 * 1024):
    values = [bytes([65 + index % 26]) * size for index in range(records)]
    message_set = b"".join(legacy_record(value) for value in values)
    sock = connect(port)
    try:
        sock.sendall(request_frame(1, 0, 1, i16(1) + i32(5000) + i32(1) + string("bulk") +
                                   i32(1) + i32(0) + i32(len(message_set)) + message_set))
        produce = read_response(sock, 1)
        assert produce.array() == 1 and produce.string() == "bulk"
        assert produce.array() == 1 and produce.i32() == 0
        assert produce.i16() == 0, "Produce failed: %s" % produce.data.hex()
        produce.i64()   # base offset
        produce.i32()   # throttle
        produce.done()

        # Ask for the whole partition, then stop reading for long enough that
        # the response cannot fit in the socket buffers. The loop must hold the
        # remainder and flush it when the client drains.
        sock.sendall(request_frame(2, 1, 0, i32(-1) + i32(100) + i32(1) + i32(1) +
                                   string("bulk") + i32(1) + i32(0) + i64(0) +
                                   i32(4 * 1024 * 1024)))
        time.sleep(1.0)
        fetch = read_response(sock, 2)
        assert fetch.array() == 1 and fetch.string() == "bulk"
        assert fetch.array() == 1
        assert fetch.i32() == 0 and fetch.i16() == 0, "Fetch failed"
        fetch.i64()  # high watermark
        delivered = parse_legacy_message_set(fetch.take(fetch.i32()))
        fetch.done()
    finally:
        sock.close()
    assert delivered == values[:len(delivered)], "a buffered response was truncated"
    assert len(delivered) * size > 1024 * 1024, \
        "the response was too small to need a partial write: %d bytes" % (len(delivered) * size)


def check_half_close(port):
    sock = connect(port)
    try:
        sock.sendall(request_frame(7, 3, 0, metadata_body()))
        sock.shutdown(socket.SHUT_WR)  # no further requests will arrive
        check_metadata(read_response(sock, 7))
        assert sock.recv(1) == b"", "the broker must close once the response is flushed"
    finally:
        sock.close()


def check_rejected_frame(port):
    sock = connect(port)
    try:
        sock.sendall(i32(4))  # a Kafka request frame is at least 8 bytes
        assert sock.recv(1) == b"", "an unparseable frame must close the connection"
    finally:
        sock.close()


def check_concurrent(port, clients=8, rounds=25):
    failures = []

    def run():
        try:
            sock = connect(port)
            try:
                for index in range(rounds):
                    sock.sendall(request_frame(index + 1, 3, 0, metadata_body()))
                    check_metadata(read_response(sock, index + 1))
            finally:
                sock.close()
        except Exception as error:  # reported on the main thread below
            failures.append(error)

    threads = [threading.Thread(target=run) for _ in range(clients)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert not failures, failures


def check_descriptor_reuse(port, rounds=120):
    for index in range(rounds):
        sock = connect(port)
        try:
            if index % 3 == 0:
                # A partial length prefix: the loop must drop the peer with a
                # half-filled input buffer.
                sock.sendall(i32(64)[:2])
            else:
                sock.sendall(request_frame(1, 3, 0, metadata_body()))
            if index % 2:
                # SO_LINGER(0) turns close() into an RST, so the broker sees the
                # request in flight on a connection that no longer exists.
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        finally:
            sock.close()
    # After the churn the loop must still serve a full round trip: a queued
    # event applied to a recycled descriptor would corrupt an unrelated peer.
    sock = connect(port)
    try:
        sock.sendall(request_frame(1, 3, 0, metadata_body()))
        check_metadata(read_response(sock, 1))
    finally:
        sock.close()


def run(binary, port):
    connect_port = wire.free_port()
    with tempfile.TemporaryDirectory(prefix="flowmq-kafka-reactor-") as directory:
        process = wire.launch(binary, port, connect_port, os.path.join(directory, "state"))
        try:
            create_topic(port, "reactor")
            create_topic(port, "bulk")
            check_pipelining(port)
            print("PASS Kafka reactor: 64 pipelined requests stay ordered on one connection",
                  flush=True)
            check_write_backpressure(port)
            print("PASS Kafka reactor: a response larger than the socket buffer is flushed "
                  "once the peer drains", flush=True)
            check_half_close(port)
            print("PASS Kafka reactor: a half-closed peer gets its response, then is closed",
                  flush=True)
            check_rejected_frame(port)
            print("PASS Kafka reactor: an unparseable frame length closes the connection",
                  flush=True)
            check_concurrent(port)
            print("PASS Kafka reactor: 8 connections served concurrently", flush=True)
            check_descriptor_reuse(port)
            print("PASS Kafka reactor: descriptor churn and resets leave the loop healthy",
                  flush=True)
        finally:
            process.terminate()
            process.wait(timeout=5)
            assert process.returncode == 0, process.returncode


def main():
    if len(sys.argv) < 3:
        print("usage: kafka_reactor_test.py <flowmq_kafka binary> <port>")
        return 2
    run(os.path.abspath(sys.argv[1]), int(sys.argv[2]))
    print("Kafka reactor probe passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
