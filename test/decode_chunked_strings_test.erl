-module(decode_chunked_strings_test).

%% erlav_init/2 option `decode_chunked_strings` (#117): erlav_decode_fast/2
%% copies strings/bytes of 65+ bytes (up to 32 KiB) into chunk binaries shared
%% by one decode call and returns sub-binaries of them. A chunk is at most
%% 64 KiB and never larger than the input left when it was started. As in
%% decode_sub_binaries_test, copies and sub-binaries are told apart by how many
%% binary bytes a process still pins after keeping one decoded string.

-include_lib("eunit/include/eunit.hrl").

-define(SCHEMA, <<"test/tschema_array_null_str.avsc">>).
-define(OPT, decode_chunked_strings).
-define(CHUNK, 65536).

encode(Id, Strs) ->
    erlav_nif:erlav_encode(Id, #{<<"arrayField">> => Strs}).

strings(Len, Count) ->
    [binary:copy(<<(65 + S rem 26)>>, Len) || S <- lists:seq(1, Count)].

%% Decode in a fresh process, keep the N-th string, GC, report
%% {kept size, binary bytes the process still references}.
pinned(Decode, N) ->
    Parent = self(),
    spawn_link(fun() ->
        #{<<"arrayField">> := L} = Decode(),
        Keep = lists:nth(N, L),
        erlang:garbage_collect(),
        {binary, Info} = process_info(self(), binary),
        Parent ! {pinned, byte_size(Keep), lists:sum([Sz || {_, Sz, _} <- Info])}
    end),
    receive {pinned, K, P} -> {K, P} end.

pinned(Id, Bin, N) -> pinned(fun() -> erlav_nif:erlav_decode_fast(Id, Bin) end, N).

%% ------------------------------------------------------------- retention

%% A small message fits one chunk, sized to the input left at the first
%% string's bytes: 100 x (2-byte length + 136 bytes) and the 0 terminator,
%% minus the first string's length prefix, which is already consumed.
small_input_pins_one_input_sized_chunk_test() ->
    Id = erlav_nif:erlav_init(?SCHEMA, [?OPT]),
    Bin = encode(Id, strings(136, 100)),
    ?assertEqual({136, 100 * (2 + 136) + 1 - 2}, pinned(Id, Bin, 1)),
    ?assert(100 * (2 + 136) + 1 - 2 < byte_size(Bin)).

%% A large message is split into 64 KiB chunks; a kept string pins only its
%% own chunk. 136-byte strings: 481 fit in the first chunk.
large_input_pins_one_chunk_test() ->
    Id = erlav_nif:erlav_init(?SCHEMA, [?OPT]),
    Bin = encode(Id, strings(136, 2000)),
    ?assert(byte_size(Bin) > 4 * ?CHUNK),
    ?assertEqual({136, ?CHUNK}, pinned(Id, Bin, 1)),
    ?assertEqual({136, ?CHUNK}, pinned(Id, Bin, 1000)).

short_strings_are_still_heap_copies_test() ->
    Id = erlav_nif:erlav_init(?SCHEMA, [?OPT]),
    ?assertEqual({64, 0}, pinned(Id, encode(Id, strings(64, 100)), 1)).

boundary_is_65_bytes_test_() ->
    Id = erlav_nif:erlav_init(?SCHEMA, [?OPT]),
    [{"length " ++ integer_to_list(Len), fun() ->
          Bin = encode(Id, strings(Len, 10)),
          {Len, Pinned} = pinned(Id, Bin, 1),
          case Len >= 65 of
              true -> ?assert(Pinned > Len andalso Pinned < byte_size(Bin));
              false -> ?assertEqual(0, Pinned)
          end
      end} || Len <- [63, 64, 65, 66]].

%% Strings over half a chunk get their own binary, so keeping one pins exactly
%% its bytes; at exactly half a chunk it still goes into a chunk.
long_strings_get_their_own_binary_test() ->
    Id = erlav_nif:erlav_init(?SCHEMA, [?OPT]),
    ?assertEqual({?CHUNK div 2 + 1, ?CHUNK div 2 + 1},
                 pinned(Id, encode(Id, strings(?CHUNK div 2 + 1, 3)), 1)),
    {Half, P} = pinned(Id, encode(Id, strings(?CHUNK div 2, 3)), 1),
    ?assertEqual(?CHUNK div 2, Half),
    ?assert(P > Half).

%% Without the option, and with decode_sub_binaries (which takes precedence),
%% behaviour is unchanged.
other_modes_unchanged_test() ->
    Plain = erlav_nif:erlav_init(?SCHEMA),
    Bin = encode(Plain, strings(136, 100)),
    ?assertEqual({136, 136}, pinned(Plain, Bin, 1)),
    Both = erlav_nif:erlav_init(?SCHEMA, [?OPT, decode_sub_binaries]),
    ?assertEqual({136, byte_size(Bin)}, pinned(Both, Bin, 1)).

projections_still_copy_test() ->
    Id = erlav_nif:erlav_init(?SCHEMA, [?OPT]),
    Bin = encode(Id, strings(136, 100)),
    {ok, P} = erlav_nif:erlav_projection(Id, [<<"arrayField">>]),
    ?assertEqual({136, 136}, pinned(fun() -> erlav_nif:erlav_decode_projected(P, Bin) end, 1)).

%% ------------------------------------------------------ same data either way

values_are_identical_test_() ->
    Plain = erlav_nif:erlav_init(?SCHEMA),
    Opt = erlav_nif:erlav_init(?SCHEMA, [?OPT]),
    [{lists:flatten(io_lib:format("~p x ~p", [Len, Count])), fun() ->
          Strs = strings(Len, Count),
          Bin = encode(Plain, Strs),
          ?assertEqual(#{<<"arrayField">> => Strs}, erlav_nif:erlav_decode_fast(Opt, Bin))
      end} || {Len, Count} <- [{0, 5}, {1, 5}, {64, 50}, {65, 50}, {136, 100},
                               {136, 2000}, {500, 300}, {5000, 40},
                               {?CHUNK div 2, 5}, {?CHUNK div 2 + 1, 5}, {100000, 2}]].

%% Mixed lengths so chunks fill unevenly and roll over mid-array.
mixed_lengths_test() ->
    Opt = erlav_nif:erlav_init(?SCHEMA, [?OPT]),
    Strs = [binary:copy(<<(65 + I rem 26)>>, (I * 7919) rem 3000) || I <- lists:seq(1, 600)],
    Bin = encode(Opt, Strs),
    ?assertEqual(#{<<"arrayField">> => Strs}, erlav_nif:erlav_decode_fast(Opt, Bin)).

map_of_strings_test() ->
    Schema = <<"test/tschema_map_str.avsc">>,
    Plain = erlav_nif:erlav_init(Schema),
    Opt = erlav_nif:erlav_init(Schema, [?OPT]),
    M = maps:from_list([{binary:copy(<<"k", (integer_to_binary(I))/binary>>, 1 + I rem 40),
                         binary:copy(<<(65 + I rem 26)>>, 50 + I)} || I <- lists:seq(1, 400)]),
    Bin = erlav_nif:erlav_encode(Plain, #{<<"mapField">> => M}),
    ?assertEqual(#{<<"mapField">> => M}, erlav_nif:erlav_decode_fast(Opt, Bin)).

bytes_test() ->
    Schema = <<"test/bytes.avsc">>,
    Opt = erlav_nif:erlav_init(Schema, [?OPT]),
    [begin
         V = crypto:strong_rand_bytes(Len),
         ?assertEqual(#{<<"key">> => V},
                      erlav_nif:erlav_decode_fast(Opt, erlav_nif:erlav_encode(Opt, #{<<"key">> => V})))
     end || Len <- [0, 64, 65, 1000, ?CHUNK div 2 + 1]].

%% Nested records, unions, arrays and maps: same result as the default mode.
openrtb_test() ->
    Schema = <<"test/opnrtb.avsc">>,
    Plain = erlav_nif:erlav_init(Schema),
    Opt = erlav_nif:erlav_init(Schema, [?OPT]),
    {ok, [T]} = file:consult("test/field_test.data"),
    Long = fun Long(M) when is_map(M) -> maps:map(fun(_, V) -> Long(V) end, M);
               Long(L) when is_list(L) -> [Long(E) || E <- L];
               Long(B) when is_binary(B), byte_size(B) > 1 -> binary:copy(B, 1 + 130 div byte_size(B));
               Long(V) -> V
           end,
    Bin = erlav_nif:erlav_encode(Plain, Long(T)),
    ?assert(is_binary(Bin)),
    ?assertEqual(erlav_nif:erlav_decode_fast(Plain, Bin), erlav_nif:erlav_decode_fast(Opt, Bin)).

%% ------------------------------------------------------------ id and inputs

options_give_distinct_schema_ids_test() ->
    Ids = [erlav_nif:erlav_init(?SCHEMA, O) || O <- [[], [?OPT], [decode_sub_binaries],
                                                     [?OPT, decode_sub_binaries],
                                                     [?OPT, use_negative_block_count]]],
    ?assertEqual(5, length(lists:usort(Ids))),
    ?assertEqual(lists:nth(4, Ids), erlav_nif:erlav_init(?SCHEMA, [decode_sub_binaries, ?OPT])).

negative_block_count_input_test() ->
    Id = erlav_nif:erlav_init(?SCHEMA, [?OPT, use_negative_block_count]),
    Strs = strings(136, 600),
    ?assertEqual(#{<<"arrayField">> => Strs}, erlav_nif:erlav_decode_fast(Id, encode(Id, Strs))).

input_that_is_a_sub_binary_test() ->
    Id = erlav_nif:erlav_init(?SCHEMA, [?OPT]),
    Strs = strings(136, 30),
    Bin = encode(Id, Strs),
    Big = <<(crypto:strong_rand_bytes(777))/binary, Bin/binary, 1, 2, 3>>,
    ?assertEqual(#{<<"arrayField">> => Strs},
                 erlav_nif:erlav_decode_fast(Id, binary:part(Big, 777, byte_size(Bin)))),
    <<_:3, Rest/bitstring>> = <<0:3, Bin/binary>>,
    ?assertEqual(#{<<"arrayField">> => Strs}, erlav_nif:erlav_decode_fast(Id, Rest)).

%% A failed decode leaves no chunk state behind for the next call.
truncated_input_then_good_input_test() ->
    Id = erlav_nif:erlav_init(?SCHEMA, [?OPT]),
    Strs = strings(136, 600),
    Bin = encode(Id, Strs),
    lists:foreach(fun(Cut) ->
        ?assertMatch({error, _, _}, erlav_nif:erlav_decode_fast(Id, binary:part(Bin, 0, Cut))),
        ?assertEqual(#{<<"arrayField">> => Strs}, erlav_nif:erlav_decode_fast(Id, Bin))
    end, [5, 140, 1000, byte_size(Bin) div 2, byte_size(Bin) - 1]).

%% Results stay valid after the input and the decoding process are gone, with
%% many processes decoding through the same schema at once.
concurrent_and_outlives_input_test_() ->
    {timeout, 120, fun() ->
        Id = erlav_nif:erlav_init(?SCHEMA, [?OPT]),
        Parent = self(),
        Pids = [spawn_link(fun() ->
                    Got = [begin
                               Strs = [<<(integer_to_binary(W))/binary, "-", (integer_to_binary(I))/binary,
                                         (binary:copy(<<(65 + (W + S) rem 26)>>, 60 + (S * 37) rem 400))/binary>>
                                       || S <- lists:seq(1, 60)],
                               {Strs, maps:get(<<"arrayField">>,
                                               erlav_nif:erlav_decode_fast(Id, encode(Id, Strs)))}
                           end || I <- lists:seq(1, 100)],
                    Parent ! {self(), Got}
                end) || W <- lists:seq(1, 16)],
        Results = lists:append([receive {P, G} -> G end || P <- Pids]),
        [erlang:garbage_collect(P) || P <- processes()],
        ?assertEqual([], [S || {S, G} <- Results, S =/= G])
    end}.
