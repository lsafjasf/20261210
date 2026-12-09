CXX ?= g++
CXXFLAGS ?= -std=c++17 -O2 -Wall -Wextra -pthread -Iinclude
BUILD := build

LIB := $(BUILD)/libruntime.a
SRCS := src/runtime.cpp
OBJS := $(BUILD)/runtime.o

TESTS := $(BUILD)/test_lifecycle $(BUILD)/test_safety $(BUILD)/test_wallclock
BENCH := $(BUILD)/bench_slo

.PHONY: all test bench clean
all: $(LIB) $(TESTS) $(BENCH)

$(BUILD):
	mkdir -p $(BUILD)

$(OBJS): $(SRCS) include/objrt/runtime.h | $(BUILD)
	$(CXX) $(CXXFLAGS) -c $(SRCS) -o $@

$(LIB): $(OBJS)
	ar rcs $@ $^

$(BUILD)/test_lifecycle: tests/test_lifecycle.cpp $(LIB) | $(BUILD)
	$(CXX) $(CXXFLAGS) $< $(LIB) -o $@

$(BUILD)/test_safety: tests/test_safety.cpp $(LIB) | $(BUILD)
	$(CXX) $(CXXFLAGS) $< $(LIB) -o $@

$(BUILD)/test_wallclock: tests/test_wallclock.cpp $(LIB) | $(BUILD)
	$(CXX) $(CXXFLAGS) $< $(LIB) -o $@

$(BUILD)/bench_slo: bench/bench_slo.cpp $(LIB) | $(BUILD)
	$(CXX) $(CXXFLAGS) $< $(LIB) -o $@

test: $(TESTS)
	./$(BUILD)/test_lifecycle
	./$(BUILD)/test_safety
	./$(BUILD)/test_wallclock

bench: $(BENCH)
	./$(BUILD)/bench_slo

clean:
	rm -rf $(BUILD)
