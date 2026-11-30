# Build:  make -C cpp        ->  cpp/build/deltasync_chunker
# Needs a C++17 compiler and OpenSSL (libcrypto), found via pkg-config.

CXX      ?= c++
CXXFLAGS ?= -O2 -std=c++17 -Wall -Wextra -Wpedantic
OPENSSL_CFLAGS := $(shell pkg-config --cflags libcrypto)
OPENSSL_LIBS   := $(shell pkg-config --libs libcrypto)

build/deltasync_chunker: chunker.cpp
	mkdir -p build
	$(CXX) $(CXXFLAGS) $(OPENSSL_CFLAGS) $< -o $@ $(OPENSSL_LIBS)

clean:
	rm -rf build

.PHONY: clean
