# Based on c_src.mk from erlang.mk by Loic Hoguin <essen@ninenines.eu>

CURDIR := $(shell pwd)
BASEDIR := $(abspath $(CURDIR)/..)

PROJECT := erlav_nif

ERTS_INCLUDE_DIR ?= $(shell erl -noshell -eval "io:format(\"~ts/erts-~ts/include/\", [code:root_dir(), erlang:system_info(version)])." -s init stop)
ERL_INTERFACE_INCLUDE_DIR ?= $(shell erl -noshell -eval "io:format(\"~ts\", [code:lib_dir(erl_interface, include)])." -s init stop)
ERL_INTERFACE_LIB_DIR ?= $(shell erl -noshell -eval "io:format(\"~ts\", [code:lib_dir(erl_interface, lib)])." -s init stop)

C_SRC_DIR = $(CURDIR)
C_SRC_OUTPUT ?= $(CURDIR)/../priv/$(PROJECT).so

# System type and C compiler/flags.

# Set NATIVE_ARCH=1 to tune codegen for the build machine's CPU (e.g. AVX2/BMI2).
# Only safe when the binary runs on the same (or identical) hardware it was built
# on -- a -march=native .so shipped to a different CPU can SIGILL at load time.
ifeq ($(NATIVE_ARCH), 1)
	ARCHFLAGS = -march=native
endif

# Profile-Guided Optimization. Driven by `make pgo` (see the pgo: target
# below), which builds an instrumented .so (PGO_PHASE=generate), runs it
# against eunit + erlav_perf to collect real encode/decode branch/call
# frequencies, then rebuilds using that profile (PGO_PHASE=use). Not part
# of the default build -- `make`/`make all` never sets PGO_PHASE, so a
# plain `rebar3 compile` is unaffected and fully reproducible.
PGO_DIR ?= $(CURDIR)/pgo-data
CXX_IS_CLANG ?= $(shell $(CXX) --version 2>/dev/null | grep -qi clang && echo 1 || echo 0)

# LTO is skipped for the instrumented (generate) build: it's a throwaway
# artifact whose only job is to collect counters, and keeping the two
# instrumentation passes independent avoids any LTO/coverage-instrumentation
# interaction. LTOFLAGS is used below instead of a bare -flto.
LTOFLAGS = -flto
ifeq ($(PGO_PHASE), generate)
	ifeq ($(CXX_IS_CLANG), 1)
		PGOFLAGS = -fprofile-instr-generate=$(PGO_DIR)/%p.profraw
	else
		PGOFLAGS = -fprofile-generate=$(PGO_DIR)
	endif
	LTOFLAGS =
else ifeq ($(PGO_PHASE), use)
	ifeq ($(CXX_IS_CLANG), 1)
		PGOFLAGS = -fprofile-instr-use=$(PGO_DIR)/erlav_nif.profdata
	else
		PGOFLAGS = -fprofile-use -fprofile-dir=$(PGO_DIR) -fprofile-correction
	endif
endif

# Compiler and linker flags come in three groups, passed in this order:
#
#   ERLAV_CFLAGS / ERLAV_CXXFLAGS      erlav's defaults (-O3 ...)
#   CFLAGS / CXXFLAGS / LDFLAGS        whatever the environment or the make
#                                      command line sets
#   ERLAV_*_REQUIRED                   what the build cannot work without
#                                      (-std, -fPIC, ERTS includes, LTO, the
#                                      macOS undefined-symbol link flags ...)
#
# The user's flags therefore add to erlav's instead of replacing them: these
# used to be `CXXFLAGS ?= -O3 ...`, so any CXXFLAGS already in the environment
# silently dropped -O3 (an unoptimised NIF, ~10x slower) and any LDFLAGS on
# macOS dropped -undefined dynamic_lookup (link failure) -- see #133. They
# still come after the defaults, so an explicit -O0/-O2 wins (the last -O
# counts); ci/cpp_coverage.sh relies on that.
UNAME_SYS := $(shell uname -s)
ifeq ($(UNAME_SYS), Darwin)
	CC ?= cc
	ERLAV_CFLAGS = -O3 -std=c99 -finline-functions -funroll-loops -Wall -Wmissing-prototypes
	ERLAV_CXXFLAGS = -O3 -finline-functions -funroll-loops -Wall -fpermissive
	# dynamic_lookup, not suppress: same "resolve these undefined symbols at
	# runtime, not link time" contract (the NIF .so is loaded into beam.smp,
	# which provides the erl_interface/erts symbols it needs) -- but
	# -undefined suppress is deprecated on current Xcode/ld and prints a
	# warning on every link, while dynamic_lookup is not. Verified the
	# resulting .so has the same Mach-O load-command shape (no
	# CHAINED_FIXUPS either way -- flat_namespace already opts out of the
	# two-level-namespace mechanism chained fixups require) and the full
	# eunit suite passes against it. Caveat noted in ld(1): "dynamic_lookup
	# that depends on lazy binding will not work with chained fixups" --
	# not applicable here since -flat_namespace precludes chained fixups,
	# but flagging in case a future flag change (e.g. dropping
	# -flat_namespace) reintroduces that combination.
	ERLAV_LDFLAGS_REQUIRED = -flat_namespace -undefined dynamic_lookup
else ifeq ($(UNAME_SYS), FreeBSD)
	CC ?= cc
	ERLAV_CFLAGS = -O3 -std=c99 -finline-functions -funroll-loops -Wall -Wmissing-prototypes
	ERLAV_CXXFLAGS = -O3 -finline-functions -funroll-loops -Wall
else ifeq ($(UNAME_SYS), Linux)
	CC ?= gcc
	ERLAV_CFLAGS = -O3 -std=c99 -finline-functions -funroll-loops -Wall -Wmissing-prototypes
	ERLAV_CXXFLAGS = -O3 -finline-functions -funroll-loops -Wall
endif
# C++20 is only used when the toolchain supports unordered_map heterogeneous
# lookup (GCC >= 11, libc++ >= 16 -- see #25 and schema_item.hh); otherwise
# build as C++17 with the allocating std::string fallback. Override with
# CXX_STD=c++17 (or c++20) to skip the probe.
CXX20_PROBE_SRC = \#include <unordered_map>\n\#include <string_view>\n\#if !defined(__cpp_lib_generic_unordered_lookup) || __cpp_lib_generic_unordered_lookup < 201811L\n\#error no heterogeneous unordered lookup\n\#endif\nint main() { return 0; }\n
CXX_STD ?= $(shell printf '$(CXX20_PROBE_SRC)' | $(CXX) -std=c++20 -x c++ -fsyntax-only - >/dev/null 2>&1 && echo c++20 || echo c++17)
ERLAV_CXXFLAGS_REQUIRED += -std=$(CXX_STD)

# -flto lets the linker inline across translation units (e.g. decode_scalar/
# decodeLong into the decode/decode_array hot loops in mkh_avro_decoder.cc).
# -DNDEBUG strips nlohmann/json's internal assertions (schema parsing only,
# but free). ARCHFLAGS is empty unless NATIVE_ARCH=1 (see above).
#
# -fvisibility(-inlines)=hidden makes every symbol local by default, except
# the NIF's nif_init entry point, which erl_nif.h's ERL_NIF_INIT macro tags
# with __attribute__((visibility("default"))) itself regardless of this
# flag. Hidden visibility gives LTO certainty that nothing outside the .so
# calls the internal mkh_avro2/SchemaItem functions, which allows more
# complete cross-TU inlining/dead-code elimination, and shrinks the dynamic
# symbol table.
#
# -ffunction-sections/-fdata-sections + --gc-sections (Linux)/-dead_strip
# (Darwin) let the linker drop any unreferenced code/data at section
# granularity.
ERLAV_CFLAGS_REQUIRED += $(LTOFLAGS) -DNDEBUG $(ARCHFLAGS) -fvisibility=hidden \
	-ffunction-sections -fdata-sections $(PGOFLAGS)
ERLAV_CXXFLAGS_REQUIRED += $(LTOFLAGS) -DNDEBUG $(ARCHFLAGS) -fvisibility=hidden \
	-fvisibility-inlines-hidden -ffunction-sections -fdata-sections $(PGOFLAGS)

ERLAV_CFLAGS_REQUIRED += -fPIC -I $(ERTS_INCLUDE_DIR) -I $(ERL_INTERFACE_INCLUDE_DIR)
ERLAV_CXXFLAGS_REQUIRED += -fPIC -I $(ERTS_INCLUDE_DIR) -I $(ERL_INTERFACE_INCLUDE_DIR)

# Header dependency tracking. Most of the NIF lives in headers
# (mkh_avro2.hh, schema_item.hh, mkh_avro_decoder.hh, include/json.hpp), but
# the pattern rules below only name the .c/.cc/.cpp file as a prerequisite,
# so without this an edit to a header left every .o "up to date" and the
# build silently produced a stale .so. -MMD makes each compile also write
# foo.d (a make rule listing the headers foo.o included, system headers
# excluded); -MP adds a phony target per header so deleting or renaming one
# doesn't break the build. The .d files are pulled in below.
ERLAV_CFLAGS_REQUIRED += -MMD -MP
ERLAV_CXXFLAGS_REQUIRED += -MMD -MP

LDLIBS += -L $(ERL_INTERFACE_LIB_DIR) -lei
ERLAV_LDFLAGS_REQUIRED += -shared $(LTOFLAGS) $(PGOFLAGS)

ifeq ($(UNAME_SYS), Darwin)
	ERLAV_LDFLAGS_REQUIRED += -Wl,-dead_strip
else
	ERLAV_LDFLAGS_REQUIRED += -Wl,--gc-sections
endif

# Verbosity.

c_verbose_0 = @echo " C     " $(?F);
c_verbose = $(c_verbose_$(V))

cpp_verbose_0 = @echo " CPP   " $(?F);
cpp_verbose = $(cpp_verbose_$(V))

link_verbose_0 = @echo " LD    " $(@F);
link_verbose = $(link_verbose_$(V))

SOURCES := $(shell find $(C_SRC_DIR) -type f \( -name "*.c" -o -name "*.C" -o -name "*.cc" -o -name "*.cpp" \))
OBJECTS = $(addsuffix .o, $(basename $(SOURCES)))

COMPILE_C = $(c_verbose) $(CC) $(ERLAV_CFLAGS) $(CFLAGS) $(ERLAV_CFLAGS_REQUIRED) $(CPPFLAGS) -c
COMPILE_CPP = $(cpp_verbose) $(CXX) $(ERLAV_CXXFLAGS) $(CXXFLAGS) $(ERLAV_CXXFLAGS_REQUIRED) $(CPPFLAGS) -c

$(C_SRC_OUTPUT): $(OBJECTS)
	@mkdir -p $(BASEDIR)/priv/
	$(link_verbose) $(CC) $(OBJECTS) $(LDFLAGS) $(ERLAV_LDFLAGS_REQUIRED) $(LDLIBS) -o $(C_SRC_OUTPUT)

%.o: %.c
	$(COMPILE_C) $(OUTPUT_OPTION) $<

%.o: %.cc
	$(COMPILE_CPP) $(OUTPUT_OPTION) $<

%.o: %.C
	$(COMPILE_CPP) $(OUTPUT_OPTION) $<

%.o: %.cpp
	$(COMPILE_CPP) $(OUTPUT_OPTION) $<

DEPFILES = $(OBJECTS:.o=.d)
-include $(DEPFILES)

clean:
	@rm -f $(C_SRC_OUTPUT) $(OBJECTS) $(DEPFILES)
