-module(encoder_buffer_test).
-include_lib("eunit/include/eunit.hrl").

-define(STRING, <<"test/string.avsc">>).
-define(OPT(N), {encoder_buffer, {binary, N}}).

schema_cache_test() ->
    Default = erlav_nif:erlav_init(?STRING),
    Small = erlav_nif:erlav_init(?STRING, [?OPT(8)]),
    Large = erlav_nif:erlav_init(?STRING, [?OPT(4096)]),
    Combo = erlav_nif:erlav_init(?STRING, [decode_sub_binaries, ?OPT(8)]),
    ?assertEqual(4, length(lists:usort([Default, Small, Large, Combo]))),
    ?assertEqual(Small, erlav_nif:erlav_init(?STRING, [?OPT(8)])),
    ?assertEqual(Combo, erlav_nif:erlav_init(?STRING, [?OPT(8), decode_sub_binaries])).

invalid_options_test() ->
    lists:foreach(fun(Opt) ->
        ?assertError(badarg, erlav_nif:erlav_init(?STRING, [Opt]))
    end, [{encoder_buffer, {binary, 0}}, {encoder_buffer, {binary, -1}},
          {encoder_buffer, {binary, bad}}, {encoder_buffer, {binary, 1 bsl 100}},
          {encoder_buffer, {other, 1}}, {encoder_buffer, binary},
          {encoder_buffer}, {encoder_buffer, {binary, 8}, extra}]),
    ?assertError(badarg, erlav_nif:erlav_init(?STRING, [?OPT(8), ?OPT(8)])).

binary_growth_and_lifetime_test() ->
    Default = erlav_nif:erlav_init(?STRING),
    Small = erlav_nif:erlav_init(?STRING, [?OPT(1)]),
    Large = erlav_nif:erlav_init(?STRING, [?OPT(8192)]),
    lists:foreach(fun(Size) ->
        Value = binary:copy(<<42>>, Size),
        Term = #{<<"stringField">> => Value},
        Expected = erlav_nif:erlav_encode(Default, Term),
        A = erlav_nif:erlav_encode(Small, Term),
        B = erlav_nif:erlav_encode(Large, Term),
        ?assertEqual(Expected, A),
        ?assertEqual(Expected, B),
        ?assertEqual(Term, erlav_nif:erlav_decode_fast(Small, A)),
        _ = [erlav_nif:erlav_encode(Small, #{<<"stringField">> => <<N:32>>}) || N <- lists:seq(1, 100)],
        erlang:garbage_collect(),
        ?assertEqual(Expected, A),
        ?assertEqual(Expected, B)
    end, [0, 1, 63, 64, 65, 8192, 100000]).

retained_capacity_test() ->
    Id = erlav_nif:erlav_init(?STRING, [?OPT(8192)]),
    Encoded = erlav_nif:erlav_encode(Id, #{<<"stringField">> => binary:copy(<<1>>, 200)}),
    ?assertEqual(202, byte_size(Encoded)),
    ?assert(binary:referenced_byte_size(Encoded) >= 8192).

failed_encode_does_not_affect_next_test() ->
    Id = erlav_nif:erlav_init(?STRING, [?OPT(8)]),
    ?assertMatch({error, _, _}, erlav_nif:erlav_encode(Id, #{<<"stringField">> => 42})),
    Term = #{<<"stringField">> => <<"valid">>},
    ?assertEqual(Term, erlav_nif:erlav_decode_fast(Id, erlav_nif:erlav_encode(Id, Term))).

negative_blocks_test() ->
    lists:foreach(fun({Schema, Term}) ->
        Normal = erlav_nif:erlav_init(Schema, [use_negative_block_count]),
        Binary = erlav_nif:erlav_init(Schema, [use_negative_block_count, ?OPT(4)]),
        Expected = erlav_nif:erlav_encode(Normal, Term),
        Actual = erlav_nif:erlav_encode(Binary, Term),
        ?assertEqual(Expected, Actual),
        ?assertEqual(Term, erlav_nif:erlav_decode_fast(Binary, Actual))
    end, [{<<"test/tschema_array.avsc">>, #{<<"arrayField">> => lists:seq(1, 500)}},
          {<<"test/tschema_map.avsc">>, #{<<"mapField">> => #{<<"one">> => 1, <<"two">> => 2}}}]).

openrtb_test() ->
    Schema = <<"test/opnrtb.avsc">>,
    {ok, [Term]} = file:consult("test/field_test.data"),
    A = erlav_nif:erlav_init(Schema),
    B = erlav_nif:erlav_init(Schema, [?OPT(16)]),
    ?assertEqual(erlav_nif:erlav_encode(A, Term), erlav_nif:erlav_encode(B, Term)).
