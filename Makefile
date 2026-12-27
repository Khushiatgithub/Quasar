# On Windows use mingw32-make from MSYS2.
CXXFLAGS ?= -O2
FLAGS = -std=c++20 -Wall -Wextra -Isrc -pthread $(CXXFLAGS)
HEADERS = $(wildcard src/*.hpp)
ifeq ($(OS),Windows_NT)
  EXE = .exe
  FLAGS += -static
  LIBS = -lws2_32
endif
TESTS = $(patsubst %,build/%$(EXE),chaos fuzz store tuning)

all: build/quasar$(EXE) $(TESTS)

build/quasar$(EXE): src/server.cpp $(HEADERS) | build
	$(CXX) $(FLAGS) $< -o $@ $(LIBS)

build/%$(EXE): tests/%.cpp $(HEADERS) tests/checker.hpp | build
	$(CXX) $(FLAGS) -Itests $< -o $@

build:
	mkdir build

.PHONY: all
