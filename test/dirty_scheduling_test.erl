-module(dirty_scheduling_test).

%% erlav_init/2 options {dirty_decode, MinBytes} and dirty_encode (#130): the
%% call moves to a dirty CPU scheduler (enif_schedule_nif) instead of holding
%% a normal one. Results must be identical either way. Whether a call really
%% ran dirty is checked through scheduler_wall_time: the dirty CPU schedulers
%% must spend a clear share of the calls' time running (not garbage
%% collecting), and none otherwise.

-include_lib("eunit/include/eunit.hrl").

-define(STR, <<"test/tschema_array_str.avsc">>).
-define(MB, 1048576).

big_term() -> #{<<"arrayField">> => [binary:copy(<<"x">>, 100) || _ <- lists:seq(1, 30000)]}.
small_term() -> #{<<"arrayField">> => [<<"a">>, <<"b">>]}.

%% Share of the time F took that dirty CPU schedulers spent running code
%% other than garbage collection, from microstate accounting. GC of large
%% process heaps also runs on dirty CPU schedulers (and decoding megabytes
%% creates large heaps), so total dirty busy time would count it; msacc's
%% `emulator` state excludes `gc`.
dirty_share(F) ->
    erlang:system_flag(microstate_accounting, reset),
    erlang:system_flag(microstate_accounting, true),
    try
        T0 = erlang:monotonic_time(perf_counter),
        F(),
        T1 = erlang:monotonic_time(perf_counter),
        erlang:system_flag(microstate_accounting, false),
        Counters = [C || #{type := dirty_cpu_scheduler, counters := C}
                             <- erlang:statistics(microstate_accounting)],
        lists:sum([maps:get(emulator, C, 0) || C <- Counters]) / max(1, T1 - T0)
    after
        erlang:system_flag(microstate_accounting, false)
    end.

repeat(N, F) -> [F() || _ <- lists:seq(1, N)], ok.

%% ------------------------------------------------------------ dirty or not

dirty_decode_runs_dirty_test_() ->
    {timeout, 120, fun() ->
        Plain = erlav_nif:erlav_init(?STR),
        Dirty = erlav_nif:erlav_init(?STR, [{dirty_decode, ?MB}]),
        Bin = erlav_nif:erlav_encode(Plain, big_term()),
        ?assert(byte_size(Bin) > 2 * ?MB),
        On = dirty_share(fun() -> repeat(20, fun() -> erlav_nif:erlav_decode_fast(Dirty, Bin) end) end),
        Off = dirty_share(fun() -> repeat(20, fun() -> erlav_nif:erlav_decode_fast(Plain, Bin) end) end),
        ?assert(On > 0.05),
        ?assert(Off < 0.01)
    end}.

below_threshold_stays_on_normal_scheduler_test_() ->
    {timeout, 120, fun() ->
        Dirty = erlav_nif:erlav_init(?STR, [{dirty_decode, ?MB}]),
        Bin = erlav_nif:erlav_encode(Dirty, small_term()),
        ?assert(dirty_share(fun() -> repeat(100000, fun() -> erlav_nif:erlav_decode_fast(Dirty, Bin) end) end) < 0.01)
    end}.

dirty_projected_decode_runs_dirty_test_() ->
    {timeout, 120, fun() ->
        Dirty = erlav_nif:erlav_init(?STR, [{dirty_decode, ?MB}]),
        {ok, P} = erlav_nif:erlav_projection(Dirty, [<<"arrayField">>]),
        Bin = erlav_nif:erlav_encode(Dirty, big_term()),
        ?assert(dirty_share(fun() -> repeat(20, fun() -> erlav_nif:erlav_decode_projected(P, Bin) end) end) > 0.05)
    end}.

dirty_encode_runs_dirty_test_() ->
    {timeout, 120, fun() ->
        Plain = erlav_nif:erlav_init(?STR),
        Dirty = erlav_nif:erlav_init(?STR, [dirty_encode]),
        T = big_term(),
        ?assert(dirty_share(fun() -> repeat(20, fun() -> erlav_nif:erlav_encode(Dirty, T) end) end) > 0.5),
        ?assert(dirty_share(fun() -> repeat(20, fun() -> erlav_nif:erlav_encode(Plain, T) end) end) < 0.01)
    end}.

%% ------------------------------------------------------------ same results

same_results_test_() ->
    Plain = erlav_nif:erlav_init(?STR),
    Modes = [[{dirty_decode, 0}], [{dirty_decode, 100}], [dirty_encode],
             [dirty_encode, {dirty_decode, 0}],
             [dirty_encode, {dirty_decode, 0}, use_negative_block_count, decode_sub_binaries,
              {encoder_buffer, {binary, 64}}]],
    [{lists:flatten(io_lib:format("~p ~p", [Opts, Name])), fun() ->
          Id = erlav_nif:erlav_init(?STR, Opts),
          PlainBin = erlav_nif:erlav_encode(Plain, T),
          Bin = erlav_nif:erlav_encode(Id, T),
          case lists:member(use_negative_block_count, Opts) of
              true -> ok;
              false -> ?assertEqual(PlainBin, Bin)
          end,
          ?assertEqual(T, erlav_nif:erlav_decode_fast(Id, Bin)),
          {ok, P} = erlav_nif:erlav_projection(Id, [<<"arrayField">>]),
          ?assertEqual(T, erlav_nif:erlav_decode_projected(P, Bin))
      end} || Opts <- Modes, {Name, T} <- [{small, small_term()}, {big, big_term()},
                                          {empty, #{<<"arrayField">> => []}}]].

openrtb_test() ->
    Schema = <<"test/opnrtb.avsc">>,
    Plain = erlav_nif:erlav_init(Schema),
    Dirty = erlav_nif:erlav_init(Schema, [dirty_encode, {dirty_decode, 0}]),
    {ok, [T]} = file:consult("test/field_test.data"),
    Bin = erlav_nif:erlav_encode(Plain, T),
    ?assertEqual(Bin, erlav_nif:erlav_encode(Dirty, T)),
    ?assertEqual(erlav_nif:erlav_decode_fast(Plain, Bin), erlav_nif:erlav_decode_fast(Dirty, Bin)).

%% ------------------------------------------------------- errors when dirty

errors_on_dirty_path_test() ->
    Id = erlav_nif:erlav_init(?STR, [dirty_encode, {dirty_decode, 0}]),
    ?assertMatch({error, _, _}, erlav_nif:erlav_encode(Id, #{<<"arrayField">> => [<<"a">>, 42]})),
    ?assertError(badarg, erlav_nif:erlav_encode(Id, not_a_map)),
    Bin = erlav_nif:erlav_encode(Id, big_term()),
    Cut = binary:part(Bin, 0, byte_size(Bin) - 10),
    ?assertMatch({error, _, _}, erlav_nif:erlav_decode_fast(Id, Cut)),
    {ok, P} = erlav_nif:erlav_projection(Id, [<<"arrayField">>]),
    ?assertMatch({error, _, _}, erlav_nif:erlav_decode_projected(P, Cut)),
    %% and the next calls are fine
    ?assertEqual(big_term(), erlav_nif:erlav_decode_fast(Id, Bin)).

concurrent_test_() ->
    {timeout, 120, fun() ->
        Id = erlav_nif:erlav_init(?STR, [dirty_encode, {dirty_decode, 1000}]),
        Parent = self(),
        Pids = [spawn_link(fun() ->
                    Bad = length([I || I <- lists:seq(1, 200),
                                       begin
                                           T = #{<<"arrayField">> => [integer_to_binary(W * 1000 + I + J) || J <- lists:seq(1, I)]},
                                           erlav_nif:erlav_decode_fast(Id, erlav_nif:erlav_encode(Id, T)) =/= T
                                       end]),
                    Parent ! {self(), Bad}
                end) || W <- lists:seq(1, 16)],
        ?assertEqual(0, lists:sum([receive {P, B} -> B end || P <- Pids]))
    end}.

%% ------------------------------------------------------------------ options

options_test() ->
    [?assertError(badarg, erlav_nif:erlav_init(?STR, [O]))
     || O <- [{dirty_decode, -1}, {dirty_decode, foo}, {dirty_decode, 1.5}, {dirty_decode},
              {dirty_decode, 1, 2}, {dirty_decode, 1 bsl 64}, {dirty_decode, (1 bsl 64) - 1}]],
    ?assertError(badarg, erlav_nif:erlav_init(?STR, [{dirty_decode, 1}, {dirty_decode, 2}])),
    Ids = [erlav_nif:erlav_init(?STR, O) || O <- [[], [dirty_encode], [{dirty_decode, 0}],
                                                 [{dirty_decode, 1}], [dirty_encode, {dirty_decode, 1}]]],
    ?assertEqual(5, length(lists:usort(Ids))),
    ?assertEqual(lists:nth(5, Ids), erlav_nif:erlav_init(?STR, [{dirty_decode, 1}, dirty_encode])).
