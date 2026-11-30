-module(union_null_position_test).

-include_lib("eunit/include/eunit.hrl").

%% #69: a union's "null" member can be anywhere in the list, and its position
%% decides every wire index. erlav assumed null was first: it dropped "null"
%% from the member list and shifted every other member up by one, so for
%% ["long","null"] it wrote long as index 1 (Avro: 0) and could not encode null
%% at all, and it decoded erlavro's bytes silently wrong -- index 0 was read as
%% null, consuming nothing, which shifted every field after it.
%%
%% The oracle here is erlavro: the bytes must be identical, and erlav must read
%% erlavro's bytes back to the same term.

schema(File) -> filename:join("test", File).

erlavro_encode(File, Proplist) ->
    {ok, Json} = file:read_file(schema(File)),
    Enc = avro:make_simple_encoder(Json, []),
    iolist_to_binary(Enc(Proplist)).

init(File) -> erlav_nif:erlav_init(list_to_binary(schema(File))).

%% erlav's value for Avro null is `undefined`; erlavro's is `null`.
to_avro(undefined) -> null;
to_avro(V) -> V.

%% {SchemaFile, [Value]} -- every member of the union, and null.
cases() ->
    [{"union_null_first.avsc",  [undefined, 7, -300]},
     {"union_null_second.avsc", [undefined, 7, -300]},
     {"union_null_middle.avsc", [undefined, <<"hi">>, 7]},
     {"union_null_last3.avsc",  [undefined, <<"hi">>, 7]}].

%% ------------------------------------------------------------------ encode

encode_matches_erlavro_test_() ->
    [{lists:flatten(io_lib:format("~s ~p", [File, V])),
      fun() ->
          Id = init(File),
          Expected = erlavro_encode(File, [{<<"u">>, to_avro(V)}, {<<"z">>, 1}]),
          ?assertEqual(Expected, erlav_nif:erlav_encode(Id, #{<<"u">> => V, <<"z">> => 1}))
      end}
     || {File, Vs} <- cases(), V <- Vs].

%% ------------------------------------------------------------------ decode

decode_erlavro_bytes_test_() ->
    [{lists:flatten(io_lib:format("~s ~p", [File, V])),
      fun() ->
          Id = init(File),
          Bin = erlavro_encode(File, [{<<"u">>, to_avro(V)}, {<<"z">>, 1}]),
          ?assertEqual(#{<<"u">> => V, <<"z">> => 1}, erlav_nif:erlav_decode_fast(Id, Bin))
      end}
     || {File, Vs} <- cases(), V <- Vs].

roundtrip_test_() ->
    [{lists:flatten(io_lib:format("~s ~p", [File, V])),
      fun() ->
          Id = init(File),
          Term = #{<<"u">> => V, <<"z">> => 1},
          ?assertEqual(Term, erlav_nif:erlav_decode_fast(Id, erlav_nif:erlav_encode(Id, Term)))
      end}
     || {File, Vs} <- cases(), V <- Vs].

%% The silent-corruption case from the issue: a field after the union must not
%% be shifted when the union's null is not first.
following_field_is_not_shifted_test() ->
    Id = init("union_null_second.avsc"),
    Bin = erlavro_encode("union_null_second.avsc", [{<<"u">>, 7}, {<<"z">>, 1}]),
    ?assertMatch(#{<<"z">> := 1}, erlav_nif:erlav_decode_fast(Id, Bin)).

%% --------------------------------------------------- missing key = null

%% A key left out of the input encodes as null; with null second that is wire
%% index 1 (<<2>>), not 0. Both encoderecord paths: 2 fields and 5 fields.
absent_key_encodes_the_null_branch_test() ->
    Small = init("union_null_second.avsc"),
    ?assertEqual(<<2, 2>>, erlav_nif:erlav_encode(Small, #{<<"z">> => 1})),
    %% 5 fields: a=1 (<<2>>), b="" (<<0>>), u=null (<<2>>), d=1 (<<2>>), e=1 (<<2>>)
    Wide = init("union_null_second_wide.avsc"),
    Absent = erlav_nif:erlav_encode(Wide, #{<<"a">> => 1, <<"b">> => <<>>, <<"d">> => 1, <<"e">> => 1}),
    ?assertEqual(<<2, 0, 2, 2, 2>>, Absent).

absent_key_matches_explicit_null_test() ->
    lists:foreach(fun(File) ->
        Id = init(File),
        ?assertEqual(erlav_nif:erlav_encode(Id, #{<<"u">> => undefined, <<"z">> => 1}),
                     erlav_nif:erlav_encode(Id, #{<<"z">> => 1}), File)
    end, ["union_null_first.avsc", "union_null_second.avsc",
          "union_null_middle.avsc", "union_null_last3.avsc"]).

wide_record_matches_erlavro_test_() ->
    File = "union_null_second_wide.avsc",
    [{lists:flatten(io_lib:format("~p", [V])),
      fun() ->
          Id = init(File),
          Term = #{<<"a">> => 1, <<"b">> => <<"x">>, <<"u">> => V, <<"d">> => 2, <<"e">> => 3},
          Expected = erlavro_encode(File, [{<<"a">>, 1}, {<<"b">>, <<"x">>}, {<<"u">>, to_avro(V)},
                                           {<<"d">>, 2}, {<<"e">>, 3}]),
          ?assertEqual(Expected, erlav_nif:erlav_encode(Id, Term)),
          ?assertEqual(Term, erlav_nif:erlav_decode_fast(Id, Expected))
      end}
     || V <- [undefined, 7]].

%% ------------------------------------------------------ record member

record_member_with_null_second_test_() ->
    File = "union_record_null_second.avsc",
    [{lists:flatten(io_lib:format("~p", [V])),
      fun() ->
          Id = init(File),
          Term = #{<<"r">> => V, <<"z">> => 4},
          Expected = erlavro_encode(File, [{<<"r">>, case V of undefined -> null; _ -> [{<<"x">>, 9}] end},
                                           {<<"z">>, 4}]),
          ?assertEqual(Expected, erlav_nif:erlav_encode(Id, Term)),
          ?assertEqual(Term, erlav_nif:erlav_decode_fast(Id, Expected))
      end}
     || V <- [undefined, #{<<"x">> => 9}]].

%% ------------------------------------------------------- map values

%% Map values that are a union go through the same code. negative block counts
%% so the bytes equal erlavro's, which always writes that form.
map_values_test_() ->
    [{lists:flatten(io_lib:format("~s ~p", [File, V])),
      fun() ->
          Id = erlav_nif:erlav_init(list_to_binary(schema(File)), [use_negative_block_count]),
          Term = #{<<"m">> => #{<<"a">> => V}, <<"z">> => 1},
          Expected = erlavro_encode(File, [{<<"m">>, [{<<"a">>, to_avro(V)}]}, {<<"z">>, 1}]),
          ?assertEqual(Expected, erlav_nif:erlav_encode(Id, Term)),
          ?assertEqual(Term, erlav_nif:erlav_decode_fast(Id, Expected))
      end}
     || File <- ["union_map_null_first.avsc", "union_map_null_second.avsc"],
        V <- [undefined, 7]].

%% ------------------------------------------------ single-member union

%% ["long"]: index 0, written as <<0>>. erlav wrote the raw byte 1 here (it
%% computed `1 + is_nullable` without zigzag), which a reader takes as index -1.
%% (The nullable case only worked because zigzag(0) is 0 and the byte was 1+1=2.)
single_member_union_test_() ->
    File = "union_single.avsc",
    [fun() ->
         Id = init(File),
         Expected = erlavro_encode(File, [{<<"u">>, 7}, {<<"z">>, 1}]),
         ?assertEqual(<<0, 14, 2>>, Expected),
         ?assertEqual(Expected, erlav_nif:erlav_encode(Id, #{<<"u">> => 7, <<"z">> => 1}))
     end,
     fun() ->
         Id = init(File),
         ?assertEqual(#{<<"u">> => 7, <<"z">> => 1},
                      erlav_nif:erlav_decode_fast(Id, erlavro_encode(File, [{<<"u">>, 7}, {<<"z">>, 1}])))
     end].

%% ----------------------------------------- wrong values stay errors

%% A value that fits no member and the union has no null: still an error.
no_member_matches_is_still_an_error_test() ->
    Id = init("union_single.avsc"),
    ?assertMatch({error, _, _}, erlav_nif:erlav_encode(Id, #{<<"u">> => <<"not a long">>, <<"z">> => 1})).

%% A value that fits no member is an error whether null comes first or not;
%% only the atom `undefined` becomes null. (Unmodified master already rejects
%% it for ["null","long"]; it must not start turning it into null.)
unmatched_value_is_an_error_test_() ->
    [?_assertMatch({error, "Rec:UnionNull field:u", 2},
                   erlav_nif:erlav_encode(init(File), #{<<"u">> => <<"not a long">>, <<"z">> => 1}))
     || File <- ["union_null_first.avsc", "union_null_second.avsc"]].

%% -------------------------------------------- bad index on the wire

%% The decoder's bounds check follows the same index mapping: with null second
%% there are exactly two valid indexes, 0 (long) and 1 (null).
decode_rejects_out_of_range_index_test_() ->
    Id = init("union_null_second.avsc"),
    [?_assertMatch({error, _, 15}, erlav_nif:erlav_decode_fast(Id, <<4, 2>>)),   % index 2
     ?_assertMatch({error, _, 15}, erlav_nif:erlav_decode_fast(Id, <<1, 2>>)),   % index -1
     ?_assertEqual(#{<<"u">> => undefined, <<"z">> => 1}, erlav_nif:erlav_decode_fast(Id, <<2, 2>>)),
     ?_assertEqual(#{<<"u">> => 7, <<"z">> => 1}, erlav_nif:erlav_decode_fast(Id, <<0, 14, 2>>))].

%% --------------------------------------------------- projection / skip

%% A projection that skips the union must skip the right number of bytes.
projection_skips_union_correctly_test_() ->
    Files = ["union_null_first.avsc", "union_null_second.avsc",
             "union_null_middle.avsc", "union_null_last3.avsc"],
    [{lists:flatten(io_lib:format("~s ~p", [File, V])),
      fun() ->
          Id = init(File),
          {ok, P} = erlav_nif:erlav_projection(Id, [<<"z">>]),
          Bin = erlavro_encode(File, [{<<"u">>, to_avro(V)}, {<<"z">>, 5}]),
          ?assertEqual(#{<<"z">> => 5}, erlav_nif:erlav_decode_projected(P, Bin))
      end}
     || File <- Files, V <- [undefined, case File of
                                            "union_null_first.avsc" -> 7;
                                            "union_null_second.avsc" -> 7;
                                            _ -> <<"hi">> end]].

%% ------------------------------------------------ array items

%% Array items that are a union already carried each member's real index (the
%% array path keeps its own index table), so null second worked here before
%% #69; pinned so the shared change cannot break it.
array_items_null_second_test() ->
    File = "union_array_null_second.avsc",
    Id = erlav_nif:erlav_init(list_to_binary(schema(File)), [use_negative_block_count]),
    Term = #{<<"xs">> => [7, undefined, -2], <<"z">> => 1},
    Expected = erlavro_encode(File, [{<<"xs">>, [7, null, -2]}, {<<"z">>, 1}]),
    ?assertEqual(Expected, erlav_nif:erlav_encode(Id, Term)),
    ?assertEqual(Term, erlav_nif:erlav_decode_fast(Id, Expected)).
