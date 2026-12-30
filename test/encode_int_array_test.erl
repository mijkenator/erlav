-module(encode_int_array_test).

%% #121: array<int>/array<long> are encoded in a single pass over the list.
%% Each case is checked three ways: erlav decodes it back to the input,
%% erlavro's decoder reads the same value from erlav's bytes, and (for the
%% negative block-count form) the block's byte length erlav writes matches
%% the bytes that follow.

-include_lib("eunit/include/eunit.hrl").

-define(LONG, <<"test/tschema_array.avsc">>).
-define(INT, <<"test/array_simple1.avsc">>).
-define(NULLABLE, <<"test/tschema_array_null.avsc">>).
-define(NESTED, <<"test/array_array.avsc">>).
-define(MODES, [[], [use_negative_block_count],
                [{encoder_buffer, {binary, 16}}],
                [use_negative_block_count, {encoder_buffer, {binary, 16}}]]).

-define(INT_MIN, -(1 bsl 31)).
-define(INT_MAX, (1 bsl 31) - 1).
-define(LONG_MIN, -(1 bsl 63)).
-define(LONG_MAX, (1 bsl 63) - 1).

roundtrip(Schema, Opts, Term) ->
    Id = erlav_nif:erlav_init(Schema, Opts),
    Bin = erlav_nif:erlav_encode(Id, Term),
    ?assert(is_binary(Bin)),
    ?assertEqual(Term, erlav_nif:erlav_decode_fast(Id, Bin)),
    {ok, Json} = file:read_file(Schema),
    Dec = avro:make_simple_decoder(Json, []),
    ?assertEqual(Term, tst_utils:normalize_erlavro(Dec(Bin))),
    Bin.

%% Lengths around the general path's 384-element stack cap and around the
%% scratch buffer's 3840-byte stack budget (384 ten-byte longs), where the
%% one-pass encoder moves to the heap.
lengths() -> [0, 1, 2, 100, 383, 384, 385, 386, 1000, 5000].

long_values(N) -> [case I rem 4 of
                       0 -> ?LONG_MAX - I;
                       1 -> ?LONG_MIN + I;
                       2 -> I;
                       3 -> -I
                   end || I <- lists:seq(1, N)].

int_values(N) -> [case I rem 4 of
                      0 -> ?INT_MAX - I;
                      1 -> ?INT_MIN + I;
                      2 -> I;
                      3 -> -I
                  end || I <- lists:seq(1, N)].

long_arrays_test_() ->
    [{lists:flatten(io_lib:format("~p elements ~p", [N, O])),
      fun() -> roundtrip(?LONG, O, #{<<"arrayField">> => long_values(N)}) end}
     || O <- ?MODES, N <- lengths()].

int_arrays_test_() ->
    [{lists:flatten(io_lib:format("~p elements ~p", [N, O])),
      fun() -> roundtrip(?INT, O, #{<<"arrayField">> => int_values(N)}) end}
     || O <- ?MODES, N <- lengths()].

%% All-10-byte varints fill the stack budget exactly at 384 elements.
max_width_varints_test_() ->
    [{integer_to_list(N), fun() ->
          roundtrip(?LONG, [], #{<<"arrayField">> => lists:duplicate(N, ?LONG_MIN)})
      end} || N <- [383, 384, 385, 769]].

nullable_and_nested_test_() ->
    [{lists:flatten(io_lib:format("~p", [O])), fun() ->
          roundtrip(?NULLABLE, O, #{<<"arrayField">> => long_values(500)}),
          roundtrip(?NULLABLE, O, #{<<"arrayField">> => []}),
          roundtrip(?NULLABLE, O, #{<<"arrayField">> => undefined}),
          roundtrip(?NESTED, O, #{<<"arrayField">> => [long_values(N) || N <- [0, 1, 400, 3]]})
      end} || O <- ?MODES].

%% Exact bytes: count, items, terminator; negative form adds the byte length.
exact_bytes_test() ->
    Pos = erlav_nif:erlav_init(?LONG),
    Neg = erlav_nif:erlav_init(?LONG, [use_negative_block_count]),
    T = #{<<"arrayField">> => [1, -1, 64]},
    %% zigzag: 3 -> 6; 1 -> 2; -1 -> 1; 64 -> 128 = <<128, 1>>
    ?assertEqual(<<6, 2, 1, 128, 1, 0>>, erlav_nif:erlav_encode(Pos, T)),
    %% -3 -> 5, then 4 bytes of items -> 8
    ?assertEqual(<<5, 8, 2, 1, 128, 1, 0>>, erlav_nif:erlav_encode(Neg, T)),
    E = #{<<"arrayField">> => []},
    ?assertEqual(<<0>>, erlav_nif:erlav_encode(Pos, E)),
    ?assertEqual(<<0>>, erlav_nif:erlav_encode(Neg, E)).

%% A bad element anywhere fails the whole encode, and the next encode on the
%% same scheduler is unaffected.
errors_test_() ->
    Good = #{<<"arrayField">> => lists:seq(-5, 5)},
    Cases = [{?LONG, [a]}, {?LONG, [1, 2, 1.5]}, {?LONG, long_values(1000) ++ [<<"x">>]},
             {?LONG, [1 bsl 63]}, {?LONG, [?LONG_MIN - 1]},
             {?INT, [?INT_MAX + 1]}, {?INT, [?INT_MIN - 1]}, {?INT, [1, undefined]},
             {?LONG, foo}, {?LONG, <<1, 2>>}],
    [{lists:flatten(io_lib:format("~s ~P", [S, V, 4])), fun() ->
          [begin
               Id = erlav_nif:erlav_init(S, O),
               ?assertMatch({error, _, _}, erlav_nif:erlav_encode(Id, #{<<"arrayField">> => V})),
               ?assert(is_binary(erlav_nif:erlav_encode(Id, Good)))
           end || O <- ?MODES]
      end} || {S, V} <- Cases].

%% An improper list encodes its proper prefix, as before #121.
improper_list_test() ->
    Id = erlav_nif:erlav_init(?LONG),
    ?assertEqual(erlav_nif:erlav_encode(Id, #{<<"arrayField">> => [1, 2]}),
                 erlav_nif:erlav_encode(Id, #{<<"arrayField">> => [1, 2 | 3]})).
