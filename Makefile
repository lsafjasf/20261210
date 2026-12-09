CC ?= gcc
TMP ?= $(CURDIR)/build
CFLAGS ?= -std=c11 -O2 -Wall -Wextra -Wpedantic -Wconversion -Wshadow
SANITIZE ?= -fsanitize=address,undefined -fno-omit-frame-pointer

LIB_SRC := src/frame_validate.c
TEST_SRC := tests/test_main.c tests/test_frame_validate.c \
            tests/test_scanner.c tests/fuzz_frame_validate.c
BENCH_SRC := tests/bench_throughput.c

.PHONY: all test sanitize bench clean

all: build/fv_tests build/fv_bench

build:
	mkdir -p build

build/fv_tests: build $(LIB_SRC) $(TEST_SRC)
	$(CC) $(CFLAGS) -I src $(LIB_SRC) $(TEST_SRC) -o $@

build/fv_bench: build $(LIB_SRC) $(BENCH_SRC)
	$(CC) $(CFLAGS) -I src $(LIB_SRC) $(BENCH_SRC) -o $@

build/fv_tests_san: build $(LIB_SRC) $(TEST_SRC)
	$(CC) $(CFLAGS) $(SANITIZE) -I src $(LIB_SRC) $(TEST_SRC) -o $@

test: build/fv_tests
	./build/fv_tests

sanitize: build/fv_tests_san
	./build/fv_tests_san

bench: build/fv_bench
	./build/fv_bench

clean:
	rm -rf build
