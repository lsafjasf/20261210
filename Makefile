CC ?= gcc
CFLAGS ?= -std=c11 -O2 -Wall -Wextra -Wpedantic -Wconversion -Wshadow
CPPFLAGS = -Iinclude

# Enable hardware CRC32 inline on common architectures; the C sources keep a
# fully portable scalar fallback when these flags are unavailable.
ARCH := $(shell uname -m 2>/dev/null)
ifeq ($(ARCH),x86_64)
ARCH_CFLAGS := -msse4.2
else ifeq ($(ARCH),aarch64)
ARCH_CFLAGS := -march=armv8-a+crc
else
ARCH_CFLAGS :=
endif
CFLAGS += $(ARCH_CFLAGS)
BUILD = build

LIB_SRC = src/float_codec.c
LIB_OBJ = $(BUILD)/float_codec.o

TESTS = $(BUILD)/test_classify $(BUILD)/test_codec $(BUILD)/test_wire \
        $(BUILD)/test_exhaustive $(BUILD)/test_endian \
        $(BUILD)/test_endian_be
BENCH = $(BUILD)/bench $(BUILD)/prof

.PHONY: all test bench clean

all: $(TESTS) $(BENCH)

$(BUILD):
	mkdir -p $(BUILD)

$(LIB_OBJ): $(LIB_SRC) include/float_codec.h | $(BUILD)
	$(CC) $(CFLAGS) $(CPPFLAGS) -c $(LIB_SRC) -o $@

$(BUILD)/test_%: tests/test_%.c $(LIB_OBJ) | $(BUILD)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(LIB_OBJ) -o $@

# Big-endian simulation build of the endian test: forces every byte swap.
$(BUILD)/test_endian_be: tests/test_endian.c $(LIB_SRC) include/float_codec.h | $(BUILD)
	$(CC) $(ARCH_CFLAGS) -std=c11 -O2 -Wall -Wextra $(CPPFLAGS) -DFC_FORCE_BIG_ENDIAN $(LIB_SRC) tests/test_endian.c -o $@

$(BUILD)/bench: bench/bench.c $(LIB_OBJ) | $(BUILD)
	$(CC) $(CFLAGS) $(CPPFLAGS) bench/bench.c $(LIB_OBJ) -o $@

$(BUILD)/prof: bench/prof.c $(LIB_OBJ) | $(BUILD)
	$(CC) $(CFLAGS) $(CPPFLAGS) bench/prof.c $(LIB_OBJ) -o $@

test: $(TESTS)
	@for t in $(TESTS); do echo "== $$t =="; ./$$t || exit 1; done
	@./tests/cross_endian_check.sh

bench: $(BENCH)
	-./$(BUILD)/bench
	./$(BUILD)/prof

clean:
	rm -rf $(BUILD)
	mkdir -p $(BUILD)/tmp
