CC ?= gcc
OPT ?= -O3
CFLAGS ?= $(OPT) -std=c11 -Wall -Wextra -Wpedantic -I. -flto

BIN = build

.PHONY: all test bench clean

all: $(BIN)/test_correctness $(BIN)/bench

$(BIN):
	mkdir -p $(BIN)

$(BIN)/test_correctness: tests/test_correctness.c bitreader.c bitreader.h | $(BIN)
	$(CC) $(CFLAGS) -o $@ tests/test_correctness.c bitreader.c

$(BIN)/bench: bench/bench.c bitreader.c baseline.c bitreader.h baseline.h | $(BIN)
	$(CC) $(CFLAGS) -o $@ bench/bench.c bitreader.c baseline.c

test: $(BIN)/test_correctness
	./$(BIN)/test_correctness

bench: $(BIN)/bench
	./$(BIN)/bench

clean:
	rm -rf $(BIN)
