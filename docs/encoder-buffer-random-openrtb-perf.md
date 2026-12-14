# Randomized OpenRTB encoder buffer comparison

`perf/encoder_buffer_random_bench.erl` compares the default reusable vector
with the opt-in binary-backed buffer. It uses a fixed seed to generate distinct
records from `test/field_test.data` and `test/opnrtb.avsc`. Integer values and
ad-markup sizes and contents vary; the number of nested seat bids varies too.
Other fixture strings and enum values are retained. These are synthetic records,
not a sample of production traffic.

For each workload, both configurations encode the same corpus. The benchmark
checks byte-for-byte equality for every record and decodes every result before
timing. It warms up each strategy, uses a fresh Erlang process for each timed
run, alternates strategy order, and reports the median of six average times per
message. The same generated corpus is reused in each timing pass.

Run from the repository root:

```sh
rebar3 as test compile
erl +S 1:1 -pa _build/test/lib/*/ebin -noshell \
    -s encoder_buffer_random_bench run -s init stop
```

## Results

Two separate runs on macOS arm64, OTP 29 / ERTS 17.1.2, one scheduler. The
ranges below show those two runs, in microseconds per encode. Encoded sizes are
minimum / median / maximum for the generated corpus.

| Corpus | Encoded bytes | Initial hint | Vector | Binary | Binary change |
| --- | --- | ---: | ---: | ---: | ---: |
| 256 small | 1,676 / 2,267 / 3,140 | 1 KiB | 7.64–7.77 | 7.47–7.60 | 2.2% faster |
| 256 small | same | 8 KiB | 7.56–7.77 | 8.42–8.64 | 11.3% slower |
| 128 medium | 4,053 / 38,954 / 99,595 | 8 KiB | 11.46–12.35 | 10.21–10.58 | 10.9–14.3% faster |
| 128 medium | same | 64 KiB | 10.94–11.01 | 9.63–9.88 | 10.3–12.0% faster |
| 32 large | 122,974 / 779,064 / 1,770,208 | 64 KiB | 59.23–60.47 | 64.02–64.67 | 5.9–9.2% slower |
| 32 large | same | 1 MiB | 63.54–68.45 | 37.30–38.04 | 41.3–44.4% faster |

Binary-backed results retained a median/max of 4/4 KiB for small records with
a 1 KiB hint, 8/8 KiB with an 8 KiB hint, 64/128 KiB for either medium hint,
and 1/2 MiB for either large hint. These are the backing sizes reported by
`binary:referenced_byte_size/1`, not measurements of process peak memory.
The backing stays alive while the encoded binary is retained. Initial hints
are not caps; growth doubles capacity.

These results show a workload-dependent tradeoff, not a universal speedup.
Results and allocator behavior may differ with mixed traffic, retained
outputs, multiple schedulers, or different hardware and OTP versions. In
particular, a large hint can increase memory use and hurt small-message
throughput, while a small hint may require expensive growth for large messages.
