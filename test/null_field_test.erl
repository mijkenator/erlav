-module(null_field_test).

-include_lib("eunit/include/eunit.hrl").

%% A record field declared with the bare Avro type "null" (not as a union
%% member). It has exactly one legal value and writes no bytes. See #45: "null"
%% is not in the scalars table, so such a field had scalar_type -1 and every
%% attempt to encode it failed with code 1, even with the one legal value --
%% including priv/tschema1.avsc's own nullField.
%%
%% erlav spells the value `undefined`, as a nullable union does. Decoding is
%% unchanged: a field with no resolvable scalar type has always been skipped by
%% the decoder (no key in the result), so a round trip drops the key. That is
%% not asserted here.

erlavro_bytes(SchemaFile, Proplist) ->
    {ok, Json} = file:read_file(SchemaFile),
    Encoder = avro:make_simple_encoder(Json, []),
    iolist_to_binary(Encoder(Proplist)).

%% ============================================================
%% small record (field-by-field path)
%% ============================================================

encodes_the_one_legal_value_test() ->
    Id = erlav_nif:erlav_init(<<"test/null_field.avsc">>),
    Term = #{<<"before">> => 1, <<"nullField">> => undefined, <<"after">> => 2},
    ?assertEqual(<<2, 4>>, erlav_nif:erlav_encode(Id, Term)).

%% Same bytes as erlavro, which writes nothing for the null field.
matches_erlavro_test() ->
    Id = erlav_nif:erlav_init(<<"test/null_field.avsc">>),
    Expected = erlavro_bytes("test/null_field.avsc",
                             [{<<"before">>, 1}, {<<"nullField">>, null}, {<<"after">>, 2}]),
    Term = #{<<"before">> => 1, <<"nullField">> => undefined, <<"after">> => 2},
    ?assertEqual(Expected, erlav_nif:erlav_encode(Id, Term)).

%% Leaving the key out has always worked (the field writes no bytes either
%% way); it must keep working and give the same bytes.
absent_key_still_encodes_test() ->
    Id = erlav_nif:erlav_init(<<"test/null_field.avsc">>),
    With = erlav_nif:erlav_encode(
             Id, #{<<"before">> => 1, <<"nullField">> => undefined, <<"after">> => 2}),
    Without = erlav_nif:erlav_encode(Id, #{<<"before">> => 1, <<"after">> => 2}),
    ?assertEqual(With, Without).

%% Any other value is a type mismatch: the same error code as before (1), not a
%% silent success that would hide a caller's bug.
other_values_are_still_rejected_test_() ->
    Id = erlav_nif:erlav_init(<<"test/null_field.avsc">>),
    [?_assertMatch({error, "Rec:NullFieldTest field:nullField", 1},
                   erlav_nif:erlav_encode(
                     Id, #{<<"before">> => 1, <<"nullField">> => V, <<"after">> => 2}))
     || V <- [null, nil, true, false, 0, 1, <<"undefined">>, <<>>, [], #{}, {undefined}]].

%% The fields on either side of it are not shifted, and erlavro's own bytes for
%% this schema decode correctly.
neighbours_are_intact_test() ->
    Id = erlav_nif:erlav_init(<<"test/null_field.avsc">>),
    Bin = erlavro_bytes("test/null_field.avsc",
                        [{<<"before">>, 12345}, {<<"nullField">>, null}, {<<"after">>, -987}]),
    ?assertMatch(#{<<"before">> := 12345, <<"after">> := -987},
                 erlav_nif:erlav_decode_fast(Id, Bin)).

%% ============================================================
%% wider record (single-pass path, > SMALL_RECORD_FIELD_THRESHOLD fields)
%% ============================================================

wide_record_matches_erlavro_test() ->
    Id = erlav_nif:erlav_init(<<"test/null_field_wide.avsc">>),
    Term = #{<<"a">> => 7, <<"b">> => <<"hello">>, <<"nullField">> => undefined,
             <<"c">> => 99, <<"d">> => -3},
    Expected = erlavro_bytes("test/null_field_wide.avsc",
                             [{<<"a">>, 7}, {<<"b">>, <<"hello">>}, {<<"nullField">>, null},
                              {<<"c">>, 99}, {<<"d">>, -3}]),
    ?assertEqual(Expected, erlav_nif:erlav_encode(Id, Term)).

wide_record_rejects_other_values_test() ->
    Id = erlav_nif:erlav_init(<<"test/null_field_wide.avsc">>),
    Term = #{<<"a">> => 7, <<"b">> => <<"hello">>, <<"nullField">> => null,
             <<"c">> => 99, <<"d">> => -3},
    ?assertMatch({error, "Rec:NullFieldWide field:nullField", 1},
                 erlav_nif:erlav_encode(Id, Term)).

wide_record_absent_key_test() ->
    Id = erlav_nif:erlav_init(<<"test/null_field_wide.avsc">>),
    With = erlav_nif:erlav_encode(
             Id, #{<<"a">> => 7, <<"b">> => <<"hello">>, <<"nullField">> => undefined,
                   <<"c">> => 99, <<"d">> => -3}),
    Without = erlav_nif:erlav_encode(
                Id, #{<<"a">> => 7, <<"b">> => <<"hello">>, <<"c">> => 99, <<"d">> => -3}),
    ?assertEqual(With, Without).

%% ============================================================
%% the repo's own bundled reference schema (the shape that exposed #45)
%% ============================================================

tschema1_encodes_with_null_field_test() ->
    Id = erlav_nif:erlav_init(<<"priv/tschema1.avsc">>),
    Term = #{
        <<"intField">> => 42,
        <<"longField">> => 123456789,
        <<"stringField">> => <<"hello">>,
        <<"boolField">> => true,
        <<"floatField">> => 1.5,
        <<"doubleField">> => 2.5,
        <<"bytesField">> => <<1, 2, 3>>,
        <<"nullField">> => undefined,
        <<"arrayField">> => [1.1, 2.2],
        <<"mapField">> => #{<<"k">> => #{<<"label">> => <<"foo">>}},
        <<"unionField">> => true,
        <<"enumField">> => <<"B">>,
        <<"fixedField">> => <<1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16>>,
        <<"recordField">> => #{<<"label">> => <<"root">>, <<"children">> => []}
    },
    Encoded = erlav_nif:erlav_encode(Id, Term),
    ?assert(is_binary(Encoded)),
    Decoded = erlav_nif:erlav_decode_fast(Id, Encoded),
    ?assertEqual(42, maps:get(<<"intField">>, Decoded)),
    ?assertEqual(<<1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16>>, maps:get(<<"fixedField">>, Decoded)),
    ?assertEqual(#{<<"label">> => <<"root">>, <<"children">> => []},
                 maps:get(<<"recordField">>, Decoded)).
