%% Compare the two output buffers on the OpenRTB fixture and synthetic larger
%% variants. Run with: erl +S 1:1 -pa _build/test/lib/*/ebin -noshell \
%%   -s encoder_buffer_bench run -s init stop
-module(encoder_buffer_bench).
-export([run/0]).

run() ->
    {ok, [Fixture]} = file:consult("test/field_test.data"),
    Cases = [{fixture, Fixture, 2048, 10000},
             {markup_8k, expand(Fixture, <<"adm">>, 1000), 16384, 5000},
             {markup_700k, expand(Fixture, <<"adm">>, 100000), 1048576, 500},
             {seatbids_100, expand(Fixture, <<"seatbid">>, 100), 65536, 300}],
    lists:foreach(fun bench/1, Cases).

expand(X, Target, Factor) when is_map(X) ->
    maps:map(fun(K, V) when K =:= Target, is_binary(V) -> binary:copy(V, Factor);
                (K, V) when K =:= Target, is_list(V) -> lists:append(lists:duplicate(Factor, V));
                (_, V) -> expand(V, Target, Factor)
             end, X);
expand(X, Target, Factor) when is_list(X) -> [expand(V, Target, Factor) || V <- X];
expand(X, _, _) -> X.

bench({Name, Term, Capacity, N}) ->
    Schema = <<"test/opnrtb.avsc">>,
    Vector = erlav_nif:erlav_init(Schema),
    Binary = erlav_nif:erlav_init(Schema, [{encoder_buffer, {binary, Capacity}}]),
    Expected = erlav_nif:erlav_encode(Vector, Term),
    Expected = erlav_nif:erlav_encode(Binary, Term),
    true = is_map(erlav_nif:erlav_decode_fast(Binary, Expected)),
    _ = run_loop(Vector, Term, N),
    _ = run_loop(Binary, Term, N),
    {Vs, Bs} = lists:unzip([case I rem 2 of
        0 -> {time(Vector, Term, N), time(Binary, Term, N)};
        1 -> B = time(Binary, Term, N), {time(Vector, Term, N), B}
    end || I <- lists:seq(1, 6)]),
    io:format("~p bytes=~p hint=~p vector_ns=~.1f binary_ns=~.1f~n",
              [Name, byte_size(Expected), Capacity, median(Vs), median(Bs)]).

time(Id, Term, N) ->
    Start = erlang:monotonic_time(nanosecond),
    run_loop(Id, Term, N),
    (erlang:monotonic_time(nanosecond) - Start) / N.
run_loop(_, _, 0) -> ok;
run_loop(Id, Term, N) -> _ = erlav_nif:erlav_encode(Id, Term), run_loop(Id, Term, N - 1).
median(Values) ->
    Sorted = lists:sort(Values),
    (lists:nth(3, Sorted) + lists:nth(4, Sorted)) / 2.
