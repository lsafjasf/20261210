#!/usr/bin/env bash
# Compiles the stream dumper twice (natural and forced-big-endian), then
# verifies both builds emit byte-identical canonical streams.
set -euo pipefail

cd "$(dirname "$0")/.."
mkdir -p build/tmp
export TMPDIR="$PWD/build/tmp"

ARCH="$(uname -m)"
ARCH_FLAGS=""
if [ "$ARCH" = "x86_64" ]; then ARCH_FLAGS="-msse4.2"
elif [ "$ARCH" = "aarch64" ]; then ARCH_FLAGS="-march=armv8-a+crc"
fi

gcc $ARCH_FLAGS -std=c11 -O2 -Wall -Wextra -Iinclude tests/dump_stream.c src/float_codec.c \
    -o build/dump_le
gcc $ARCH_FLAGS -std=c11 -O2 -Wall -Wextra -Iinclude -DFC_FORCE_BIG_ENDIAN \
    tests/dump_stream.c src/float_codec.c -o build/dump_be

./build/dump_le build/stream_le.bin
./build/dump_be build/stream_be.bin

if cmp -s build/stream_le.bin build/stream_be.bin; then
    echo "cross-endian: byte-identical streams, PASS"
else
    echo "cross-endian: stream mismatch, FAIL"
    exit 1
fi
