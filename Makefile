CC ?= gcc
TMPDIR := $(CURDIR)/.tmp
export TMPDIR

CPPFLAGS := -Iinclude -D_GNU_SOURCE
CFLAGS := -std=c11 -Wall -Wextra -Wpedantic -O2
SAN_CFLAGS := -std=c11 -Wall -Wextra -Wpedantic -O1 -g \
	-fsanitize=address,undefined -fno-omit-frame-pointer

LIB_SRCS := src/unpacker.c src/crc32.c

.PHONY: all test bench sanitize clean

all: build/unpack_test build/unpack_bench build/unpack_bench_nocrc

build:
	mkdir -p build .tmp

build/unpack_test: $(LIB_SRCS) tests/test_suite.c tests/test_util.c \
		tests/test_util.h | build
	$(CC) $(CPPFLAGS) $(CFLAGS) $(LIB_SRCS) tests/test_util.c \
		tests/test_suite.c -o $@

build/unpack_bench: $(LIB_SRCS) bench/bench.c | build
	$(CC) $(CPPFLAGS) $(CFLAGS) $(LIB_SRCS) bench/bench.c -o $@

build/unpack_bench_nocrc: $(LIB_SRCS) bench/bench.c | build
	$(CC) $(CPPFLAGS) $(CFLAGS) -DUNP_BENCH_NO_CRC $(LIB_SRCS) \
		bench/bench.c -o $@

test: build/unpack_test
	./build/unpack_test

bench: build/unpack_bench
	./build/unpack_bench

sanitize: | build
	$(CC) $(CPPFLAGS) $(SAN_CFLAGS) $(LIB_SRCS) tests/test_util.c \
		tests/test_suite.c -o build/unpack_test_san
	$(CC) $(CPPFLAGS) $(SAN_CFLAGS) $(LIB_SRCS) bench/bench.c \
		-o build/unpack_bench_san
	ASAN_OPTIONS=detect_leaks=1:strict_string_checks=1 \
		./build/unpack_test_san

clean:
	rm -rf build
