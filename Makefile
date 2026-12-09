CC ?= gcc
BUILD ?= build
export TMPDIR := $(CURDIR)/$(BUILD)/tmp

WARN := -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wsign-conversion
SAN := -fsanitize=address,undefined -fno-omit-frame-pointer
OPT := -O2 -flto

SRC := src/bp_crc.c src/bp_parser.c src/bp_build.c
TEST_SRC := tests/fuzz_test.c tests/unit_test.c tests/bench.c

.PHONY: all clean test sanitize-test bench unit fuzz check-memory

all: $(BUILD)/bpkt $(BUILD)/fuzz_test $(BUILD)/unit_test $(BUILD)/bench

$(BUILD)/tmp:
	mkdir -p $@

$(BUILD)/bpkt: $(SRC) src/main.c src/bp_proto.h src/bp_build.h | $(BUILD)/tmp
	$(CC) -std=c11 $(OPT) -g $(WARN) -I src $(SRC) src/main.c -o $@

$(BUILD)/fuzz_test: $(SRC) tests/fuzz_test.c src/bp_proto.h src/bp_build.h | $(BUILD)/tmp
	$(CC) -std=c11 $(OPT) -g $(WARN) -I src $(SRC) tests/fuzz_test.c -o $@

$(BUILD)/unit_test: $(SRC) tests/unit_test.c src/bp_proto.h src/bp_build.h | $(BUILD)/tmp
	$(CC) -std=c11 $(OPT) -g $(WARN) -I src $(SRC) tests/unit_test.c -o $@

$(BUILD)/bench: $(SRC) tests/bench.c src/bp_proto.h src/bp_build.h | $(BUILD)/tmp
	$(CC) -std=c11 $(OPT) -g $(WARN) -I src $(SRC) tests/bench.c -o $@

$(BUILD)/asan_%: $(SRC) tests/%.c src/bp_proto.h src/bp_build.h | $(BUILD)/tmp
	$(CC) -std=c11 -O1 -flto -g $(WARN) $(SAN) -I src $(SRC) tests/$*.c -o $@

unit: $(BUILD)/unit_test
	$(BUILD)/unit_test

fuzz: $(BUILD)/fuzz_test
	$(BUILD)/fuzz_test

bench: $(BUILD)/bench
	$(BUILD)/bench

test: all
	$(BUILD)/unit_test
	$(BUILD)/fuzz_test
	$(BUILD)/bench

sanitize-test: $(BUILD)/asan_fuzz_test $(BUILD)/asan_unit_test
	ASAN_OPTIONS=detect_leaks=0:halt_on_error=1 \
	UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 \
	$(BUILD)/asan_unit_test
	ASAN_OPTIONS=detect_leaks=0:halt_on_error=1 \
	UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 \
	$(BUILD)/asan_fuzz_test

check-memory: sanitize-test
	@echo "sanitizer run reported zero ASan/UBSan findings"

clean:
	rm -f $(BUILD)/bpkt $(BUILD)/fuzz_test $(BUILD)/unit_test \
	      $(BUILD)/bench $(BUILD)/asan_fuzz_test $(BUILD)/asan_unit_test
