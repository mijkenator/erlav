%% Reproducible randomized OpenRTB comparison. Run from the repository root:
%% rebar3 as test compile
%% erl +S 1:1 -pa _build/test/lib/*/ebin -noshell \
%%   -s encoder_buffer_random_bench run -s init stop
-module(encoder_buffer_random_bench).
-export([run/0]).

run() ->
    rand:seed(exsplus, {113, 211, 307}),
    {ok, [Fixture]} = file:consult("test/field_test.data"),
    Schema = <<"test/opnrtb.avsc">>,
    Default = erlav_nif:erlav_init(Schema),
    %% Markup length is randomized independently per record. Seat bids are
    %% replicated and their numeric values randomized, changing structure as
    %% well as bytes while preserving enum/fixed values from the fixture.
    Cases = [{small, 256, 0, 256, 4, 15, [1024, 8192]},
             {medium, 128, 2048, 16384, 8, 8, [8192, 65536]},
             {large, 32, 65536, 524288, 4, 4, [65536, 1048576]}],
    lists:foreach(fun({Name, Count, Min, Max, Seats, Passes, Hints}) ->
        Terms = [randomize(Fixture, Min, Max, Seats) || _ <- lists:seq(1, Count)],
        bench(Name, Terms, Passes, Default, Schema, Hints)
    end, Cases).

randomize(Map, Min, Max, Seats) when is_map(Map) ->
    maps:map(fun(<<"adm">>, V) when is_binary(V) ->
                     Len = Min + rand:uniform(Max - Min + 1) - 1,
                     Pattern = <<(rand:uniform(16#ffffffff)):32>>,
                     binary:part(binary:copy(Pattern, (Len + 3) div 4), 0, Len);
                (<<"seatbid">>, V) when is_list(V), V =/= [] ->
                     Number = rand:uniform(Seats),
                     [randomize(lists:nth(rand:uniform(length(V)), V), Min, Max, Seats)
                      || _ <- lists:seq(1, Number)];
                (_, V) -> randomize(V, Min, Max, Seats)
             end, Map);
randomize(List, Min, Max, Seats) when is_list(List) ->
    [randomize(V, Min, Max, Seats) || V <- List];
randomize(Int, _, _, _) when is_integer(Int) -> rand:uniform(1000000);
randomize(V, _, _, _) -> V.

bench(Name, Terms, Passes, Default, Schema, Hints) ->
    Reference = [erlav_nif:erlav_encode(Default, T) || T <- Terms],
    true = lists:all(fun is_binary/1, Reference),
    Sizes = lists:sort([byte_size(B) || B <- Reference]),
    io:format("~n~p: n=~p encoded bytes min/median/max=~p/~p/~p~n",
              [Name, length(Terms), hd(Sizes), middle(Sizes), lists:last(Sizes)]),
    lists:foreach(fun(Hint) ->
        Binary = erlav_nif:erlav_init(Schema, [{encoder_buffer, {binary, Hint}}]),
        Encoded = [erlav_nif:erlav_encode(Binary, T) || T <- Terms],
        true = (Reference =:= Encoded),
        true = lists:all(fun(B) -> is_map(erlav_nif:erlav_decode_fast(Binary, B)) end, Encoded),
        Retained = lists:sort([binary:referenced_byte_size(B) || B <- Encoded]),
        Times = [case I rem 2 of
            0 -> {measure(Default, Terms, Passes), measure(Binary, Terms, Passes)};
            1 -> B = measure(Binary, Terms, Passes), {measure(Default, Terms, Passes), B}
        end || I <- lists:seq(1, 6)],
        {Vs, Bs} = lists:unzip(Times),
        V = median(Vs), B = median(Bs),
        io:format("  hint=~p vector=~.2f us binary=~.2f us change=~.1f% retained bytes median/max=~p/~p~n",
                  [Hint, V / 1000, B / 1000, (B / V - 1) * 100,
                   middle(Retained), lists:last(Retained)])
    end, Hints).

%% A fresh process for each timing run isolates garbage-collection history.
measure(Id, Terms, Passes) ->
    Parent = self(),
    {Pid, Ref} = spawn_monitor(fun() ->
        pass(Id, Terms, 1),
        erlang:garbage_collect(),
        Start = erlang:monotonic_time(nanosecond),
        pass(Id, Terms, Passes),
        Parent ! {self(), (erlang:monotonic_time(nanosecond) - Start) / (Passes * length(Terms))}
    end),
    receive
        {Pid, Result} -> erlang:demonitor(Ref, [flush]), Result;
        {'DOWN', Ref, process, Pid, Reason} -> error({benchmark_failed, Reason})
    end.
pass(_, _, 0) -> ok;
pass(Id, Terms, N) ->
    lists:foreach(fun(Term) -> _ = erlav_nif:erlav_encode(Id, Term) end, Terms),
    pass(Id, Terms, N - 1).
middle(Sorted) -> lists:nth((length(Sorted) + 1) div 2, Sorted).
median(Values) ->
    Sorted = lists:sort(Values),
    (lists:nth(3, Sorted) + lists:nth(4, Sorted)) / 2.
