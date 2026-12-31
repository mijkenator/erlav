%% OpenRTB encode benchmarks: erlavro vs erlav (issue #110).
%%
%% - Elapsed time uses erlang:monotonic_time/1.
%% - Each implementation is warmed up, then timed over several runs whose
%%   order alternates (erlavro first, erlav first, ...); the median per-op
%%   time and the per-run values are reported.
%% - Inputs come from a fixed rand seed, so runs are reproducible.
%% - Correctness is checked outside the timed sections and fails the
%%   benchmark (error) on an encoding error or a mismatch: erlavro's bytes
%%   are decoded and normalised, and must equal the decoded erlav bytes
%%   and the input-independent decode of erlav's own output. When erlav is
%%   configured with use_negative_block_count the wire formats match and the
%%   bytes are compared directly as well.
%% - Callers should run each benchmark in a fresh process (see
%%   erlav_perf:run_isolated/2, #79) so GC history is not inherited.
%%
%% Run the whole matrix from the repository root:
%%   rebar3 as test compile
%%   erl +S 4:4 -pa _build/test/lib/*/ebin -noshell \
%%     -s openrtb_bench suite -s init stop
-module(openrtb_bench).
-export([bench/4, bench_terms/3, suite/0, suite/1, seed/0, randomize/1]).

-define(RUNS, 6).
-define(SEED, {110, 210, 310}).
-define(CASES, [{small, "test/opnrtb_test1.avsc", "test/opnrtb_perf.data"},
                {large, "test/opnrtb.avsc", "test/field_test.data"}]).

seed() -> rand:seed(exsss, ?SEED).

%% Reproducible replacement for the old crypto-based randomize/1.
randomize(Map) when is_map(Map) ->
    maps:filtermap(fun
        (_, V) when is_binary(V) -> {true, base64:encode(rand:bytes(100))};
        (_, V) when is_integer(V) -> {true, rand:uniform(999999)};
        (_, V) when is_map(V) -> {true, randomize(V)};
        (_, [Vi | _]) when is_integer(Vi) ->
            {true, [rand:uniform(999999) || _ <- lists:seq(1, 100)]};
        (_, V) when is_list(V) -> {true, [randomize(Vi) || Vi <- V]};
        (_, _) -> true
    end, Map);
randomize(S) when is_binary(S) -> base64:encode(rand:bytes(100));
randomize(I) when is_integer(I) -> rand:uniform(9999999);
randomize(V) -> V.

%% bench(Schema, DataFile, Num, ErlavOpts) -> {true, ErlavroUsPerOp, ErlavUsPerOp}
bench(Schema, DataFile, Num, Opts) ->
    seed(),
    {ok, [Term]} = file:consult(DataFile),
    Terms = [randomize(Term) || _ <- lists:seq(1, Num)],
    bench_terms(Schema, Terms, Opts).

bench_terms(Schema, Terms, Opts) ->
    {ok, SchemaJSON} = file:read_file(Schema),
    Encoder = avro:make_simple_encoder(SchemaJSON, []),
    Decoder = avro:make_simple_decoder(SchemaJSON, []),
    Id = erlav_nif:erlav_init(list_to_binary(Schema), Opts),
    ErlavroF = fun(T) -> iolist_to_binary(Encoder(T)) end,
    ErlavF = fun(T) -> erlav_nif:erlav_encode(Id, T) end,
    check(Terms, ErlavroF, ErlavF, Decoder, Id,
          lists:member(use_negative_block_count, Opts)),
    {Erlavro, Erlav, Runs} = measure(ErlavroF, ErlavF, Terms),
    io:format("  per-run us/op (erlavro, erlav): ~s~n",
              [string:join([io_lib:format("(~.2f, ~.2f)", [A, B])
                            || {A, B} <- Runs], " ")]),
    {true, Erlavro, Erlav}.

%% Untimed correctness check; raises on the first problem.
check(Terms, ErlavroF, ErlavF, Decoder, Id, SameWire) ->
    lists:foreach(fun(T) ->
        Erlav = ErlavF(T),
        is_binary(Erlav) orelse error({erlav_encode_failed, Erlav}),
        Erlavro = ErlavroF(T),
        Got = erlav_nif:erlav_decode_fast(Id, Erlav),
        Want = tst_utils:normalize_erlavro(Decoder(Erlavro)),
        Got =:= Want orelse error({decoded_mismatch, T}),
        (not SameWire) orelse Erlav =:= Erlavro
            orelse error({bytes_mismatch, T})
    end, Terms).

measure(ErlavroF, ErlavF, Terms) ->
    N = length(Terms),
    time(ErlavroF, Terms), time(ErlavF, Terms),     % warm up
    Runs = [case I rem 2 of
                1 -> A = time(ErlavroF, Terms), {A, time(ErlavF, Terms)};
                0 -> B = time(ErlavF, Terms), {time(ErlavroF, Terms), B}
            end || I <- lists:seq(1, ?RUNS)],
    {As, Bs} = lists:unzip(Runs),
    {median(As) / N, median(Bs) / N,
     [{A / N, B / N} || {A, B} <- Runs]}.

%% Elapsed microseconds for one pass.
time(F, Terms) ->
    erlang:garbage_collect(),
    T0 = erlang:monotonic_time(microsecond),
    lists:foreach(F, Terms),
    erlang:monotonic_time(microsecond) - T0.

median(L) ->
    S = lists:sort(L), K = length(S),
    case K rem 2 of
        1 -> lists:nth((K + 1) div 2, S);
        0 -> (lists:nth(K div 2, S) + lists:nth(K div 2 + 1, S)) / 2
    end.

%% ---------------------------------------------------------------------------
%% Full matrix: small/large records x block-count form x buffer mode, plus
%% concurrent callers.
%% ---------------------------------------------------------------------------

suite() -> suite(500).
suite(Num) ->
    lists:foreach(fun({Name, Schema, Data}) ->
        seed(),
        {ok, [Term]} = file:consult(Data),
        Terms = [randomize(Term) || _ <- lists:seq(1, Num)],
        Sizes = lists:sort([byte_size(erlav_nif:erlav_encode(
                    erlav_nif:erlav_init(list_to_binary(Schema)), T)) || T <- Terms]),
        Median = lists:nth((length(Sizes) + 1) div 2, Sizes),
        io:format("~n~p: n=~p encoded bytes min/median/max=~p/~p/~p~n",
                  [Name, Num, hd(Sizes), Median, lists:last(Sizes)]),
        lists:foreach(fun({Label, Opts}) ->
            io:format(" ~s~n", [Label]),
            {true, E, L} = isolated(fun() -> bench_terms(Schema, Terms, Opts) end),
            io:format(" ~s: erlavro ~.2f us, erlav ~.2f us, speedup ~.2fx~n",
                      [Label, E, L, E / L])
        end, [{"positive blocks", []},
              {"negative blocks", [use_negative_block_count]},
              {"binary buffer (hint=median)", [{encoder_buffer, {binary, Median}}]},
              {"negative + binary buffer",
               [use_negative_block_count, {encoder_buffer, {binary, Median}}]}]),
        sweep(Schema, Terms, Median),
        concurrent(Schema, Terms)
    end, ?CASES).

%% erlav-only comparison of the vector buffer with binary buffers of
%% different capacity hints: speed plus retained bytes per result
%% (binary:referenced_byte_size/1, i.e. what each returned binary keeps alive).
sweep(Schema, Terms, Median) ->
    Hints = lists:usort([64, max(1, Median div 4), Median, Median * 4, 1048576]),
    io:format(" buffer/hint sweep (erlav only):~n"),
    lists:foreach(fun({Label, Opts}) ->
        {Us, Retained} = isolated(fun() -> sweep_one(Schema, Terms, Opts) end),
        io:format("  ~-22s ~8.2f us/op, retained bytes median/max=~p/~p~n",
                  [Label, Us, middle(Retained), lists:last(Retained)])
    end, [{"vector (default)", []}
          | [{io_lib:format("binary hint=~p", [H]), [{encoder_buffer, {binary, H}}]}
             || H <- Hints]]).

sweep_one(Schema, Terms, Opts) ->
    Id = erlav_nif:erlav_init(list_to_binary(Schema), Opts),
    F = fun(T) -> true = is_binary(erlav_nif:erlav_encode(Id, T)) end,
    Encoded = [erlav_nif:erlav_encode(Id, T) || T <- Terms],
    Retained = lists:sort([binary:referenced_byte_size(B) || B <- Encoded]),
    time(F, Terms),
    Runs = [time(F, Terms) || _ <- lists:seq(1, ?RUNS)],
    {median(Runs) / length(Terms), Retained}.

middle(Sorted) -> lists:nth((length(Sorted) + 1) div 2, Sorted).

%% Callers run in parallel; wall time over the total number of encodes.
concurrent(Schema, Terms) ->
    {ok, SchemaJSON} = file:read_file(Schema),
    Encoder = avro:make_simple_encoder(SchemaJSON, []),
    Id = erlav_nif:erlav_init(list_to_binary(Schema)),
    lists:foreach(fun(P) ->
        Run = fun(F) ->
            T0 = erlang:monotonic_time(microsecond),
            Pids = [spawn_monitor(fun() -> lists:foreach(F, Terms) end)
                    || _ <- lists:seq(1, P)],
            [receive {'DOWN', R, process, Pid, normal} -> ok
             after 600000 -> error(timeout) end || {Pid, R} <- Pids],
            (erlang:monotonic_time(microsecond) - T0) / (P * length(Terms))
        end,
        Avro = fun(T) -> iolist_to_binary(Encoder(T)) end,
        Erlav = fun(T) -> true = is_binary(erlav_nif:erlav_encode(Id, T)) end,
        Run(Avro), Run(Erlav),
        io:format(" ~p concurrent callers: erlavro ~.2f us/op, erlav ~.2f us/op (wall/total)~n",
                  [P, Run(Avro), Run(Erlav)])
    end, [1, 4, 16]).

isolated(F) ->
    Parent = self(),
    {Pid, Ref} = spawn_opt(fun() -> Parent ! {self(), F()} end, [monitor]),
    receive
        {Pid, R} -> erlang:demonitor(Ref, [flush]), R;
        {'DOWN', Ref, process, Pid, Why} -> error({benchmark_crashed, Why})
    end.
