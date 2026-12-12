#!/usr/bin/env python3
"""Generate compressed payload variants and check them against the C++ decoders.

Every case writes <compressed> and <expected> into a temp dir, runs the harness
and asserts the decoded bytes match. The corpus covers multi-block payloads,
linked LZ4 blocks, optional checksums, both snappy framings, zstd frames with
and without a content size, and corrupt input that must be reported as an
error instead of crashing.
"""
import os
import random
import subprocess
import sys
import tempfile

HARNESS = sys.argv[1] if len(sys.argv) > 1 else "/tmp/opencode/codec_harness"
WORK = tempfile.mkdtemp(prefix="codec-corpus-")

import gzip
import snappy
from kafka import codec as kcodec
import lz4.frame
import zstandard

results = []


def report(name, ok, detail=""):
    results.append((name, ok, detail))
    print("%s %-52s %s" % ("PASS" if ok else "FAIL", name, detail))


def payloads():
    rng = random.Random(1234)
    yield "empty", b""
    yield "one-byte", b"x"
    yield "short-text", b"hello kafka world"
    yield "rle", b"a" * 200000
    yield "text-100k", (b"the quick brown fox jumps over the lazy dog. " * 2400)[:100000]
    yield "random-100k", bytes(rng.getrandbits(8) for _ in range(100000))
    yield "random-3", bytes([0, 255, 128])
    yield "mixed-70k", (b"abcabcabc" * 200 + b"\x00" * 500) * 30


def run(codec, name, compressed, expected, expect_error=False):
    compressed_path = os.path.join(WORK, "in.bin")
    expected_path = os.path.join(WORK, "out.bin")
    with open(compressed_path, "wb") as handle:
        handle.write(compressed)
    with open(expected_path, "wb") as handle:
        handle.write(expected)
    proc = subprocess.run([HARNESS, codec, compressed_path, expected_path],
                          capture_output=True, text=True)
    detail = (proc.stdout.strip() + proc.stderr.strip())[:120]
    if expect_error:
        ok = proc.returncode == 3 and "ERROR 2" in proc.stdout
        report(name, ok, detail or "exit=%d" % proc.returncode)
        return
    ok = proc.returncode == 0 and proc.stdout.startswith("OK")
    report(name, ok, detail or "exit=%d" % proc.returncode)


print("snappy")
for label, data in payloads():
    run("snappy", "snappy xerial %s (%d bytes)" % (label, len(data)),
        kcodec.snappy_encode(data), data)
    run("snappy", "snappy raw %s (%d bytes)" % (label, len(data)),
        kcodec.snappy_encode(data, xerial_compatible=False), data)

print("lz4")
for label, data in payloads():
    for linked in (False, True):
        for checksums in (False, True):
            compressed = lz4.frame.compress(
                data, block_linked=linked, block_checksum=checksums,
                content_checksum=checksums)
            run("lz4", "lz4 %s linked=%s checksums=%s (%d bytes)"
                % (label, linked, checksums, len(data)), compressed, data)
    compressed = lz4.frame.compress(data, compression_level=16)
    run("lz4", "lz4 %s level=16 (%d bytes)" % (label, len(data)), compressed, data)
    compressed = lz4.frame.compress(data, store_size=False)
    run("lz4", "lz4 %s no content size (%d bytes)" % (label, len(data)), compressed, data)
    compressed = lz4.frame.compress(data, block_size=lz4.frame.BLOCKSIZE_MAX4MB)
    run("lz4", "lz4 %s 4MB blocks (%d bytes)" % (label, len(data)), compressed, data)

print("zstd")
for label, data in payloads():
    run("zstd", "zstd %s one-shot (%d bytes)" % (label, len(data)),
        zstandard.ZstdCompressor().compress(data), data)
    run("zstd", "zstd %s level=19 (%d bytes)" % (label, len(data)),
        zstandard.ZstdCompressor(level=19).compress(data), data)
    # compressobj() writes the frame without a content size, which is the
    # streaming path in the decoder.
    stream = zstandard.ZstdCompressor().compressobj()
    streaming = stream.compress(data) + stream.flush()
    run("zstd", "zstd %s no content size (%d bytes)" % (label, len(data)), streaming, data)

print("gzip")
for label, data in payloads():
    run("gzip", "gzip %s (%d bytes)" % (label, len(data)), gzip.compress(data, 9), data)

print("corrupt input")
data = (b"the quick brown fox jumps over the lazy dog. " * 2400)[:60000]
good_snappy = kcodec.snappy_encode(data)
run("snappy", "snappy truncated xerial payload", good_snappy[: len(good_snappy) // 2], b"",
    expect_error=True)
run("snappy", "snappy corrupted literal", good_snappy[:20] + b"\xff" * 20 + good_snappy[40:], b"",
    expect_error=True)
good_lz4 = lz4.frame.compress(data, content_checksum=True, block_checksum=True)
broken = bytearray(good_lz4)
broken[4] ^= 0xFF  # frame descriptor byte -> header checksum mismatch
run("lz4", "lz4 corrupted header descriptor", bytes(broken), b"", expect_error=True)
broken = bytearray(good_lz4)
broken[-1] ^= 0xFF  # content checksum
run("lz4", "lz4 corrupted content checksum", bytes(broken), b"", expect_error=True)
run("lz4", "lz4 truncated frame", good_lz4[: len(good_lz4) // 2], b"", expect_error=True)
run("lz4", "lz4 not a frame", b"\x00\x01\x02\x03" * 8, b"", expect_error=True)
good_zstd = zstandard.ZstdCompressor().compress(data)
run("zstd", "zstd truncated frame", good_zstd[: len(good_zstd) // 2], b"", expect_error=True)
run("zstd", "zstd not a frame", b"not a zstd frame at all", b"", expect_error=True)

failed = [name for name, ok, _ in results if not ok]
print("\n%d/%d passed" % (len(results) - len(failed), len(results)))
if failed:
    print("failed: " + "; ".join(failed))
sys.exit(1 if failed else 0)
