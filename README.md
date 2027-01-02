erlav
=====

[![CI](https://github.com/mijkenator/erlav/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/mijkenator/erlav/actions/workflows/ci.yml)
[![Hex.pm](https://img.shields.io/hexpm/v/erlav.svg)](https://hex.pm/packages/erlav)
[![Hex.pm downloads](https://img.shields.io/hexpm/dt/erlav.svg)](https://hex.pm/packages/erlav)
[![C++ line coverage](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fmijkenator%2Ferlav%2Fbadges%2Fcoverage.json)](https://github.com/mijkenator/erlav/actions/workflows/coverage.yml)

High performance avro encoding/decoding NIF-based library

Build
-----

    $ rebar3 compile
    $ rebar3 eunit

The NIF is built with `-O3` and link-time optimisation. `CXXFLAGS` and
`LDFLAGS` from the environment are added after erlav's own flags, not
instead of them, so they can still override a setting (for example an
explicit `-O2`). Two optional variables:

- `NATIVE_ARCH=1` tunes the code for the build machine's CPU
  (`-march=native`). Only use it if the NIF runs on the same CPU type it was
  built on.
- `CXX_STD=c++17` or `CXX_STD=c++20` skips the C++ standard probe.

Usage
-----

```erlang
SchemaId = erlav_nif:erlav_init(<<"priv/tschema2.avsc">>),
Term = #{
        <<"intField">> => 789,
        <<"longField">> => 2989898111,
        <<"doubleField">> => 11.2345,
        <<"floatField">> => 23.12,
        <<"boolField">> => true,
        <<"stringField">> => <<"asdadasdasdasd3453534dfgdgd123456789">>,
        <<"bytesField">> => <<1,99,57,127,0,56>>
},

% Encode Term to avro format
Ret = erlav_nif:erlav_encode(SchemaId, Term),

% Decode data in avro format to erlang term
DecodedTerm = erlav_nif:erlav_decode_fast(SchemaId, Ret)

```

### Negative block-count encoding

Avro allows array/map blocks to be encoded either as a plain positive item
count, or as a negative count followed by the block's byte length (used by
readers to skip a block without decoding it). `erlav_decode`/
`erlav_decode_fast` always understand both forms, so bytes produced by other
Avro implementations (e.g. `erlavro`, which emits the negative form by
default) decode correctly out of the box.

`erlav_encode` emits the plain positive-count form by default. To make it
emit the negative form instead -- e.g. to match `erlavro`'s byte output, or
for interop with a reader that expects it -- pass
`use_negative_block_count` when initializing the schema:

```erlang
SchemaId = erlav_nif:erlav_init(<<"priv/tschema2.avsc">>, [use_negative_block_count]),

% Every array/map field encoded with this SchemaId now uses the negative
% block-count form; decoding is unaffected either way.
Ret = erlav_nif:erlav_encode(SchemaId, Term),
DecodedTerm = erlav_nif:erlav_decode_fast(SchemaId, Ret)
```

Plain `erlav_init/1` (no options) keeps emitting today's positive-count
form, unchanged.

### Encoding with a preallocated binary

By default, the encoder reuses a per-scheduler buffer and copies the result
into an Erlang binary. For schemas whose encoded size is reasonably
predictable, you can instead allocate an Erlang binary for each call and
write directly into it:

```erlang
SchemaId = erlav_nif:erlav_init(<<"priv/tschema2.avsc">>,
    [{encoder_buffer, {binary, 1048576}}]),
Encoded = erlav_nif:erlav_encode(SchemaId, Term)
```

The positive integer is the initial capacity in bytes, not a maximum; the
buffer grows when needed. The result is a binary containing only the encoded
bytes. It may retain the entire allocated buffer until the result is garbage
collected, including unused capacity. Choose a hint suited to the workload,
particularly if results are kept or many encodes run concurrently. Each call
allocates its own buffer, so this mode may be slower for some workloads.
The default and other schema options are unaffected; schemas initialized with
different encoder buffer capacities receive distinct schema IDs.

On randomized OpenRTB-like records, the binary-backed mode compared with the
default vector mode as follows (two runs, macOS arm64, OTP 29, one scheduler):

| Median encoded size | Initial capacity hint | Binary mode vs. vector |
|---:|---:|---:|
| 2.3 KB | 1 KiB | 2% faster |
| 2.3 KB | 8 KiB | 11% slower |
| 39 KB | 8 or 64 KiB | 10–14% faster |
| 779 KB | 64 KiB | 6–9% slower |
| 779 KB | 1 MiB | 41–44% faster |

These synthetic results depend on record sizes and capacity hints. For the
large-record corpus, returned binaries retained a median 1 MiB allocation
and up to 2 MiB after growth. See the [benchmark details and reproduction
steps](docs/encoder-buffer-random-openrtb-perf.md).

### Decoding long strings without copying: `decode_sub_binaries`

By default `erlav_decode_fast/2` copies every decoded string and `bytes` value
into a new binary. For values of 65 bytes or more the BEAM has to allocate a
reference-counted binary for each copy, which is most of the decode time for
string-heavy messages. Pass `decode_sub_binaries` to return those values as
sub-binaries of the input instead (no copy, no allocation):

```erlang
SchemaId = erlav_nif:erlav_init(<<"priv/tschema2.avsc">>, [decode_sub_binaries]),
Decoded = erlav_nif:erlav_decode_fast(SchemaId, Binary)
```

Measured on `array<string>` (100 strings per array), time per
`erlav_decode_fast/2` call (range over two runs):

| String length | Copy (default) | `decode_sub_binaries` | Speedup |
|---|---|---|---|
| 32 B | 4.7-5.2 us | 4.8-5.4 us | none (both copy) |
| 64 B | 6.6-6.8 us | 6.7-7.0 us | none (both copy) |
| 65 B | 16-17 us | 4.0-4.2 us | 3.9-4.2x |
| 136 B | 16.5-18.6 us | ~3.9 us | 4.3-4.7x |
| 500 B | 17.5-19 us | ~4.0 us | 4.4-4.8x |
| 2000 B | 25-26 us | 4.7 us | 5.3-5.7x |

Strings of 65 bytes or more decode about 4-5x faster, and the decode time stays
flat as strings get longer. Strings under 65 bytes are unchanged, because they
are still copied (a heap binary is cheaper than a sub-binary reference). This
is close to a best case, since the benchmark is almost pure string decoding;
messages that mix many other field types gain less. The decoded values compare
equal either way.

**The trade-off: memory.** A sub-binary keeps the *entire input binary* alive for
as long as any decoded value is referenced. If you keep one 136-byte string out
of a 1.4 MB message, the process holds on to the whole 1.4 MB until that string
is dropped. If your code stores slices of decoded messages long-term (a cache,
a long-lived process state), either leave this option off or copy what you keep
with `binary:copy/1`. (`erlavro`'s decoder behaves like the option: it returns
sub-binaries.) It is off by default for this reason.

### Decoding long strings into shared chunks: `decode_chunked_strings`

`decode_chunked_strings` sits between the default and `decode_sub_binaries`.
Strings and `bytes` values of 65 bytes up to 32 KiB are still copied, but into
*chunk* binaries shared by one `erlav_decode_fast/2` call. Each result is a
sub-binary of its chunk. That costs one allocation per chunk instead of one per
string:

```erlang
SchemaId = erlav_nif:erlav_init(<<"priv/tschema2.avsc">>, [decode_chunked_strings]),
Decoded = erlav_nif:erlav_decode_fast(SchemaId, Binary)
```

Time per `erlav_decode_fast/2` call, in microseconds. Inputs were written by
`erlavro`, with `+S 1:1`, median of 5 passes, two runs:

| Workload | Default | `decode_chunked_strings` | `decode_sub_binaries` |
|---|---|---|---|
| `array<string>`, 100 x 136 B (macOS) | 21.8 | 7.7-8.0 | 7.1-7.7 |
| `map<string>`, 100 x (28 B, 136 B) (macOS) | 36.5-38.3 | 22.3-26.2 | 21.7-24.0 |
| OpenRTB small (macOS) | 78-82 | 51-54 | 56-58 |
| OpenRTB large (macOS) | 202-210 | 141-147 | 141-157 |
| `array<string>`, 100 x 136 B (Linux) | 19.8-19.9 | 5.6-5.8 | 4.9-5.0 |
| OpenRTB small (Linux) | 78-80 | 39-40 | 39-40 |
| OpenRTB large (Linux) | 142-145 | 91-94 | 89-92 |

It is about as fast as `decode_sub_binaries`, at a much smaller memory cost.

**The trade-off: memory, bounded.** A decoded string keeps its *chunk* alive,
not the input. A chunk is at most 64 KiB, and never larger than the part of the
input that was left when the chunk was started. If you keep one 136-byte string
out of a 1.4 MB message, the process holds 64 KiB, not 1.4 MB as with
`decode_sub_binaries`. Small messages are cheaper still: from a 14 KB message
you hold at most 14 KB. Strings under 65 bytes are unaffected (heap copies).
Strings over 32 KiB get their own binary, so they pin only their own bytes.

If you keep decoded strings long-term, the default (exact copies) or
`binary:copy/1` on what you keep is still the safest choice. If both options are
given, `decode_sub_binaries` wins. Projections (`erlav_decode_projected/2`)
always copy.

Options are part of a schema's identity: the same file initialised with
different options gets a different `SchemaId`. `decode_sub_binaries` and
`decode_chunked_strings` affect `erlav_decode_fast/2` only; the legacy
`erlav_decode/2` does not decode strings.

### Decoding only some fields: `erlav_projection` / `erlav_decode_projected`

If you read a handful of fields out of a large record, building the whole Erlang
map is wasted work. Compile a *projection* once, then decode with it:

```erlang
SchemaId = erlav_nif:erlav_init(<<"test/opnrtb_test1.avsc">>),
{ok, ProjId} = erlav_nif:erlav_projection(SchemaId, [
    <<"event">>,                                      % the field's whole value
    {<<"bid_request">>, [                             % only these sub-fields
        {<<"imp">>, [{<<"banner">>, [<<"w">>]}]},     % of every element of an array of records
        {<<"user">>, [<<"id">>]}
    ]}
]),
#{<<"event">> := _, <<"bid_request">> := #{<<"imp">> := [#{<<"banner">> := #{<<"w">> := _}} | _]}} =
    erlav_nif:erlav_decode_projected(ProjId, Binary)
```

A spec is a list of `<<"field">>` (the whole value) and `{<<"field">>, SubSpec}`
(only the listed fields of a record, of every record in an array of records, or
of a nullable one of those). The result is a map with exactly the selected keys,
equal to picking those keys out of `erlav_decode_fast/2`'s result, including
`undefined` for a null record or an absent nullable field. A projection belongs
to one `SchemaId`; compiling the same selection twice returns the same
`ProjId`.

`erlav_projection/2` checks the spec against the schema and returns
`{error, Message, Code}` for an unknown field (112), a field listed twice (113),
a sub-spec on something that is not a record, an array of records or a nullable
one of those (115, e.g. a scalar, a map, a multi-member union), an empty
sub-spec (116), or a malformed spec (110, 111).

#### Examples

These use `test/projection_types.avsc`; `Bin` is an encoded message whose full
decode (`erlav_decode_fast/2`) contains, among other fields:

```erlang
#{<<"fInt">> => 7,
  <<"fNullRec">> => #{<<"x">> => 3,
                      <<"inner">> => #{<<"y">> => 4, <<"z">> => <<"zz">>},
                      <<"w">> => <<"ww">>},
  <<"fArrRec">> => [#{<<"id">> => 1, <<"tag">> => <<"t1">>},
                    #{<<"id">> => 2, <<"tag">> => <<"t2">>, <<"note">> => <<"n">>}],
  <<"fLast">> => <<"last">>,
  ...}
```

A small helper keeps the examples short:

```erlang
SchemaId = erlav_nif:erlav_init(<<"test/projection_types.avsc">>),
Decode = fun(Spec) ->
    {ok, ProjId} = erlav_nif:erlav_projection(SchemaId, Spec),
    erlav_nif:erlav_decode_projected(ProjId, Bin)
end.
```

(In real code, compile each projection once, at start-up or in a `persistent_term`,
and keep the `ProjId`. Only `erlav_decode_projected/2` belongs on the hot path.)

Top-level fields. Fields you skip are never built, whatever their type:

```erlang
1> Decode([<<"fInt">>, <<"fLast">>]).
#{<<"fInt">> => 7, <<"fLast">> => <<"last">>}
```

A field inside a nested record. A bare name takes the whole value; a tuple takes
only the listed sub-fields, at any depth:

```erlang
2> Decode([{<<"fNullRec">>, [<<"x">>, {<<"inner">>, [<<"z">>]}]}]).
#{<<"fNullRec">> => #{<<"inner">> => #{<<"z">> => <<"zz">>}, <<"x">> => 3}}
```

An array of records. The sub-spec applies to every element, and a nullable field
that is absent comes back as `undefined`, as in a full decode:

```erlang
3> Decode([{<<"fArrRec">>, [<<"id">>, <<"note">>]}]).
#{<<"fArrRec">> => [#{<<"id">> => 1, <<"note">> => undefined},
                    #{<<"id">> => 2, <<"note">> => <<"n">>}]}
```

A null nested record. If the message has `fNullRec` set to null, the whole
sub-spec collapses to `undefined`, as in a full decode:

```erlang
4> {ok, P} = erlav_nif:erlav_projection(SchemaId, [{<<"fNullRec">>, [<<"x">>]}]),
   erlav_nif:erlav_decode_projected(P, BinWithNullRec).
#{<<"fNullRec">> => undefined}
```

The same selection always gives the same id, so compiling twice is harmless:

```erlang
5> {ok, P} =:= erlav_nif:erlav_projection(SchemaId, [{<<"fNullRec">>, [<<"x">>]}]).
true
```

A bad spec fails when you compile it, not on every decode:

```erlang
6> erlav_nif:erlav_projection(SchemaId, [<<"nope">>]).
{error,"erlav_projection: unknown field 'nope' in record 'ProjTypes'",112}

7> erlav_nif:erlav_projection(SchemaId, [{<<"fInt">>, [<<"x">>]}]).
{error,"erlav_projection: field 'fInt' is not a record, an array of records, or a nullable one of those, so it cannot have a sub-spec",115}
```

The result matches a full decode followed by picking the same keys, which is a
handy check when you adopt a projection:

```erlang
Full = erlav_nif:erlav_decode_fast(SchemaId, Bin),
Part = Decode([<<"fInt">>, <<"fLast">>]),
Part = maps:with([<<"fInt">>, <<"fLast">>], Full).
```

Avro records carry no field offsets, so a projection cannot jump to a field. It
*skips* the fields it does not want (walking their bytes, building no terms) and
*stops* after the last one it wants. Arrays and maps written with negative block
counts (`use_negative_block_count`, and what `erlavro` emits) are skipped in one
step. Measured on the 900-byte OpenRTB fixture (full `erlav_decode_fast/2`:
~36 us):

| Selection | Projected decode | Speedup |
|---|---|---|
| 1 early top-level field (`event`) | 0.12-0.14 us | ~260-310x |
| `bid_request.id` | 0.21-0.22 us | ~165-180x |
| `event` + `bid_request.imp[].banner.w` + `bid_request.user.id` | 1.6-1.7 us | ~21-24x |
| 3 spread top-level fields, the last one near the end (`event`, `seller_request_cpm`, `maxtime`) | 1.9-3.4 us | ~11-20x |
| 1 field near the end (`maxtime`) | 1.7-3.2 us | ~11-22x |
| all 13 top-level fields | ~34-35 us | none (same work as a full decode) |

(Ranges cover two runs, with and without negative block counts; the
negative-count encoding skips large arrays/maps faster, so it gives the low end
of the times and the high end of the speedups.) The savings come from
not building terms, so they are biggest on wide records with large unwanted
parts and smallest when you select most of the record or skip only small
scalars. Measure on your own schema.

#### Example: a big schema (OpenRTB), a couple of fields

`test/opnrtb_test1.avsc` is a bid request/response schema with ~425 named
fields once nested records are counted. Real consumers usually want a few of
them: a routing key, an id, a device field. Time per call against a full
`erlav_decode_fast/2`, on two messages: the 900-byte fixture
(`test/opnrtb_perf.data`) and the same message with 25 `imp` entries (about
2.8 KB; the first `imp` repeated with distinct ids, so a stand-in for a larger
real request). Ranges cover two runs.

Messages with **negative block counts** (what `erlavro` writes, or `erlav` with
`use_negative_block_count`):

| What you need | Spec | 900 B message | 25 imps (2.8 KB) |
|---|---|---|---|
| Full decode | (all fields) | ~36 us | ~182-189 us |
| Routing keys | `[<<"event">>, {<<"bid_request">>, [<<"id">>]}]` | 0.25-0.26 us (**~138-150x**) | 0.25-0.26 us (**~700-750x**) |
| Event + device | `[<<"event">>, {<<"bid_request">>, [{<<"device">>, [<<"ip">>, <<"ua">>]}]}]` | 0.59-0.60 us (**~60-63x**) | 0.56-0.61 us (**~300-340x**) |
| Three ids | `[{<<"bid_request">>, [{<<"user">>, [<<"id">>]}, {<<"app">>, [<<"id">>]}, {<<"site">>, [<<"id">>]}]}]` | 1.3-1.4 us (**~26-28x**) | ~1.3 us (**~140x**) |
| A field near the end | `[<<"maxtime">>]` | 1.7-2.0 us (**~18-22x**) | 1.7-1.8 us (**~100-108x**) |
| Fields of every `imp` | `[{<<"bid_request">>, [{<<"imp">>, [<<"id">>, {<<"banner">>, [<<"w">>, <<"h">>]}]}]}]` | ~0.77 us (**~47-49x**) | 12.2-13.0 us (**~14-15x**) |

Messages with **positive block counts** (`erlav`'s default output):

| What you need | 900 B message | 25 imps (2.8 KB) |
|---|---|---|
| Full decode | ~36-37 us | ~174-185 us |
| Routing keys | 0.26-0.31 us (**~116-142x**) | 0.26-0.27 us (**~645-710x**) |
| Event + device | 0.96-1.0 us (**~36-38x**) | 7.9-8.1 us (**~22-23x**) |
| Three ids | ~2.0 us (**~18x**) | 9.1-9.5 us (**~18-20x**) |
| A field near the end | ~3.2 us (**~11x**) | ~10.1-10.2 us (**~17-18x**) |
| Fields of every `imp` | 0.79-0.82 us (**~44-47x**) | 12.9-13.0 us (**~13-14x**) |

How to read this:

- **The win grows with the message, not with the schema.** A selection that
  stops early costs the same whether the message is 900 bytes or 2.8 KB
  ("Routing keys": ~0.26 us in both), while the full decode gets about 5x
  slower. That is where the hundreds-of-x ratios come from; they are ratios
  against a long full decode, not a claim that anything got that much cheaper
  than before.
- **Block counts matter for big arrays and maps.** With negative counts an
  unwanted array is skipped in one step, so "A field near the end" stays at
  ~1.7-1.8 us for 25 imps. With positive counts the skipper has to walk every
  item of the unwanted arrays (still without building terms), so it grows to
  ~10 us. If you control the writer, `use_negative_block_count` makes
  selective decoding of large messages several times faster.
- **Selecting inside a big array is the slowest case.** "Fields of every `imp`"
  has to visit every element, so it scales with the number of `imp`s
  (~13-15x faster than a full decode on 25 imps, not hundreds of x).
- **These are best cases for "a couple of fields".** They time `erlav_decode_fast/2`
  against `erlav_decode_projected/2` in a tight loop on one machine, results
  already in memory, no message parsing or I/O. The figures above come from two
  runs in separate VMs on an Intel Core i9-9980HK (macOS, Apple clang 15,
  OTP 26); every projection was first checked to equal the same fields picked
  out of the full decode. If you select most of a record the gain shrinks to
  nothing (all 13 top-level fields: ~1x). Measure your own schema and messages
  before relying on the numbers.

**Differences from a full decode to be aware of:**

- Bytes after the last selected field are **not validated**. A truncated or
  corrupt tail that `erlav_decode_fast/2` rejects can still decode successfully
  here. Everything up to and including the last selected field is checked, and
  skipped fields are checked as far as skipping them needs (a bad length, a
  truncated value), not fully.
- Strings and `bytes` are always copied, even if the schema was initialised with
  `decode_sub_binaries` or `decode_chunked_strings`: a projection usually keeps
  a few fields of a large message, and a sub-binary would keep the whole input
  (or a whole chunk) alive for them.
- A schema the full decoder cannot decode, such as an array whose `items` is a
  bare `"array"` with no item type, fails with `{error, _, 17}` instead of
  returning a value read from the wrong offset.

The design is in [docs/design-partial-decode.md](docs/design-partial-decode.md).


Performance
-----

The benchmarks compare against `erlavro`, which is a test-only dependency (the
published package has no dependencies), so build with the test profile and run
erlang shell

```bash
rebar3 as test compile
erl -pa _build/test/lib/*/ebin
```

run performance test ( it will generate report at the end )

```erlang
erlav_perf:all_tests().          %% encode and decode, one table
erlav_perf:all_encode_tests(10000, 50, null).
erlav_perf:all_decode_tests(10000, 50, null).
```

Every row times erlavro and erlav on the same schema and data and checks that
both produce the same result ( `Equal` ). Encode rows compare erlavro's
encoder with `erlav_encode/2`; `decode_*` rows compare erlavro's decoder with
`erlav_decode_fast/2` on binaries produced by erlavro. The CI `perf` job
(`ci/perf_check.sh`) runs the whole table and fails if any speedup drops below
a floor or any `Equal` is false.

Numbers below are the median of three runs of `erlav_perf:all_tests(5000, 50, null)`
(the CI perf check's settings) on one machine: a Linux aarch64 container
(Docker on Apple Silicon, 18 schedulers), GCC 14.2, OTP 29, erlav 1.36. They
vary between runs and machines; the ratio is what is meaningful.

```bash

+------------------------------+---------+--------------+--------------+----------+
| Test                         | Equal   | Erlavro us   | Erlav us     | Speedup  |
+------------------------------+---------+--------------+--------------+----------+
| erlav_perf_tst2              | true    |       264.56 |        13.28 |   19.92x |
| erlav_perf_tst3              | true    |       225.00 |        26.34 |    8.54x |
| map_perf_tst1                | true    |        57.91 |        19.11 |    3.03x |
| map_perf_tst2                | true    |        44.52 |         9.39 |    4.74x |
| array_int_perf_tst           | true    |         7.83 |         0.56 |   14.01x |
| array_str_perf_tst           | true    |        80.22 |        10.85 |    7.39x |
| array_map_perf_tst           | true    |      2690.06 |       987.39 |    2.72x |
| decode_perf_tst2             | true    |       184.90 |        27.49 |    6.73x |
| decode_perf_tst3             | true    |       398.06 |        50.26 |    7.92x |
| decode_map_perf_tst1         | true    |        17.45 |         5.79 |    3.02x |
| decode_map_perf_tst2         | true    |        22.47 |        11.79 |    1.91x |
| decode_array_int_perf_tst    | true    |         8.37 |         0.76 |   11.08x |
| decode_array_str_perf_tst    | true    |        13.89 |         7.57 |    1.83x |
| decode_array_map_perf_tst    | true    |        47.04 |        22.63 |    2.08x |
+------------------------------+---------+--------------+--------------+----------+

```

Notes on reading the table:

- The previous version of this table (OTP 26, x86_64, GCC 12) showed higher
  ratios for some rows, e.g. `decode_array_str_perf_tst` 3.19x vs 1.83x here.
  Both libraries got faster, but `erlavro`, being plain Erlang, gains more
  from a newer OTP: on that row `erlavro` went from 61 to 14 us and `erlav`
  from 19 to 7.6 us.
- `array_map_perf_tst` builds about 300 MB of input (5000 arrays of 10 maps
  of 20 entries with 200-byte strings), so both columns are dominated by
  memory traffic and vary most between machines.
- Most rows cycle through thousands of distinct terms, so they include CPU
  cache misses on the input. Encoding a term that was just built (still in
  cache) is about twice as fast: OpenRTB small takes about 7 us that way on
  the same machine, against the 13 us in the table.

#### OpenRTB benchmark suite

`openrtb_bench:suite()` (or `suite(N)` for N records per size) runs a broader
OpenRTB comparison: small and large records, positive and negative block
counts, the binary encoder buffer, a sweep of buffer size hints with the
memory each result retains, and 1, 4 and 16 concurrent callers. Inputs are
generated from a fixed seed. Every configuration is checked for correctness
before it is timed (erlav's output must decode to the same value as
`erlavro`'s, and match it byte for byte in the negative block-count form),
and the benchmark fails instead of reporting a speedup if it does not:

```erlang
openrtb_bench:suite().
```

An excerpt of its output (same machine as above):

```
small: n=500 encoded bytes min/median/max=11471/11484/11491
 positive blocks: erlavro 124.52 us, erlav 18.48 us, speedup 6.74x
 negative blocks: erlavro 125.22 us, erlav 19.41 us, speedup 6.45x
 buffer/hint sweep (erlav only):
  vector (default)          17.53 us/op, retained bytes median/max=11484/11491
  binary hint=11484         19.71 us/op, retained bytes median/max=11484/22968
  binary hint=1048576       19.58 us/op, retained bytes median/max=1048576/1048576
 16 concurrent callers: erlavro 30.69 us/op, erlav 21.78 us/op (wall/total)
```

Each timing is the median of six runs that alternate which library goes
first; the suite also prints the individual runs.
