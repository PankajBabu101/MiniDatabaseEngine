.PHONY: all debug release tsan test-debug test-tsan clean

BUILD_DEBUG ?= build/debug
BUILD_RELEASE ?= build/release
BUILD_TSAN ?= build/tsan
CXX ?= g++

all: debug

debug:
	cmake -S . -B $(BUILD_DEBUG) -DCMAKE_BUILD_TYPE=Debug -DCMAKE_CXX_COMPILER=$(CXX)
	cmake --build $(BUILD_DEBUG) -j

release:
	cmake -S . -B $(BUILD_RELEASE) -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_COMPILER=$(CXX)
	cmake --build $(BUILD_RELEASE) -j

tsan:
	cmake -S . -B $(BUILD_TSAN) -DCMAKE_BUILD_TYPE=Debug -DENABLE_TSAN=ON -DCMAKE_CXX_COMPILER=$(CXX)
	cmake --build $(BUILD_TSAN) -j

test-debug: debug
	ctest --test-dir $(BUILD_DEBUG) --output-on-failure

test-tsan: tsan
	TSAN_OPTIONS="halt_on_error=1 second_deadlock_stack=1" ctest --test-dir $(BUILD_TSAN) --output-on-failure

clean:
	rm -rf build
