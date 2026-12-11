-module(coverage_encode_test).

%% Encoder-side paths a plain Erlang-level test can reach that had no test (#102):
%% NIF argument validation, the type-mismatch error codes, non-binary map keys,
%% array-of-union element types and wide unions. Each test pins a specific code
%% or byte string, not just "does not crash".

-include_lib("eunit/include/eunit.hrl").

init(File) ->
    erlav_nif:erlav_init(list_to_binary("test/" ++ File)).

enc(File, Term) ->
    erlav_nif:erlav_encode(init(File), Term).

%% ============================================================
%% NIF argument validation
%% ============================================================

init_options_must_be_a_list_test() ->
    ?assertError(badarg, erlav_nif:erlav_init(<<"test/single_int.avsc">>, not_a_list)).

encode_schema_id_must_be_an_integer_test() ->
    ?assertError(badarg, erlav_nif:erlav_encode(<<"1">>, #{})).

decode_fast_schema_id_must_be_an_integer_test() ->
    ?assertError(badarg, erlav_nif:erlav_decode_fast(not_an_id, <<>>)).

int_encode_requires_a_list_test() ->
    ?assertError(badarg, erlav_nif:int_encode(not_a_list)).

int_decode_requires_a_binary_test() ->
    ?assertError(badarg, erlav_nif:int_decode(not_a_binary)).

top_level_term_must_be_a_map_test() ->
    Id = init("single_int.avsc"),
    ?assertError(badarg, erlav_nif:erlav_encode(Id, 5)).

%% A nested list where a ["long", "string"] element is expected makes the
%% array encoder look up a union member the schema does not have; the
%% std::out_of_range it raises is mapped to code 9990. The message is the
%% C++ library's own text, so only the code is pinned.
out_of_range_in_array_union_is_code_9990_test() ->
    ?assertMatch({error, _, 9990}, enc("array_multi_type.avsc", #{<<"arrayField">> => [[1]]})).

%% ============================================================
%% Type-mismatch error codes
%% ============================================================

enum_given_an_integer_is_code_11_test() ->
    ?assertMatch({error, _, 11}, enc("enum.avsc", #{<<"enumField">> => 1})).

fixed_given_an_integer_is_code_12_test() ->
    Term = #{<<"beforeField">> => 1, <<"fixedField">> => 5, <<"afterField">> => 2},
    ?assertMatch({error, _, 12}, enc("fixed_type.avsc", Term)).

map_field_given_a_non_map_is_code_10_test() ->
    ?assertMatch({error, _, 10}, enc("tschema_map_int.avsc", #{<<"mapField">> => [1, 2]})).

nested_record_given_a_non_map_is_code_9_test() ->
    ?assertMatch({error, _, 9}, enc("rec_of_rec.avsc", #{<<"recordField">> => [1]})).

float_given_a_binary_is_code_3_test() ->
    Term = #{<<"intField1">> => 1, <<"floatField2">> => <<"x">>, <<"intField3">> => 1,
             <<"doubleField4">> => 1.0, <<"intField5">> => 1, <<"intField6">> => 1,
             <<"intField7">> => 1},
    ?assertMatch({error, _, 3}, enc("prims.avsc", Term)).

double_given_a_binary_is_code_4_test() ->
    Term = #{<<"intField1">> => 1, <<"floatField2">> => 1.0, <<"intField3">> => 1,
             <<"doubleField4">> => <<"x">>, <<"intField5">> => 1, <<"intField6">> => 1,
             <<"intField7">> => 1},
    ?assertMatch({error, _, 4}, enc("prims.avsc", Term)).

%% enif_get_bool reads atoms only; a number is not one.
boolean_given_a_number_is_code_6_test() ->
    ?assertMatch({error, _, 6},
                 enc("tschema_bool.avsc", #{<<"boolField">> => 5, <<"longField">> => 1})).

array_field_given_a_non_list_is_code_8_test() ->
    ?assertMatch({error, _, 8}, enc("array_simple.avsc", #{<<"arrayField">> => <<"abc">>})).

union_given_an_unlisted_type_is_code_7_test() ->
    ?assertMatch({error, _, 7}, enc("cov_union_long_string.avsc", #{<<"u">> => 1.5})).

map_of_union_given_an_unlisted_value_type_is_code_8_test() ->
    Term = #{<<"mapField">> => #{<<"a">> => 1.5}},
    ?assertMatch({error, _, 8}, enc("map_union_multi_scalar_values.avsc", Term)).

map_of_long_given_a_non_integer_is_code_8_test() ->
    Term = #{<<"mapField">> => #{<<"a">> => <<"x">>}},
    ?assertMatch({error, _, 8}, enc("map_int_null.avsc", Term)).

map_of_int_given_a_non_integer_is_code_8_test() ->
    Term = #{<<"mapField">> => #{<<"a">> => <<"x">>}},
    ?assertMatch({error, _, 8}, enc("tschema_map_int.avsc", Term)).

%% ============================================================
%% Non-binary map keys
%%
%% The block count is written from the map's size before the entries, so a key
%% that cannot be written (an atom, say) used to be skipped and left a count
%% that promised more entries than followed: <<2, 0, 14>> for #{<<"m">> =>
%% #{foo => 1}, <<"z">> => 7}, which does not decode. It is now an error, code
%% 10, the same as any other map the encoder cannot take.
%% ============================================================

atom_key_in_map_of_long_is_code_10_test() ->
    Term = #{<<"mapField">> => #{foo => 1}},
    ?assertMatch({error, _, 10}, enc("map_int_null.avsc", Term)).

atom_key_next_to_a_binary_key_is_code_10_test() ->
    Term = #{<<"mapField">> => #{<<"a">> => 1, foo => 2}},
    ?assertMatch({error, _, 10}, enc("map_int_null.avsc", Term)).

atom_key_in_map_of_int_is_code_10_test() ->
    Term = #{<<"mapField">> => #{foo => 1}},
    ?assertMatch({error, _, 10}, enc("tschema_map_int.avsc", Term)).

atom_key_in_map_of_string_is_code_10_test() ->
    Term = #{<<"mapField">> => #{foo => <<"x">>}},
    ?assertMatch({error, _, 10}, enc("map_str_null.avsc", Term)).

atom_key_in_map_of_union_is_code_10_test() ->
    Term = #{<<"mapField">> => #{foo => <<"x">>}},
    ?assertMatch({error, _, 10}, enc("map_union_scalar_values.avsc", Term)).

atom_key_in_map_of_record_is_code_10_test() ->
    Term = #{<<"m">> => #{foo => #{<<"n">> => 1}}},
    ?assertMatch({error, _, 10}, enc("cov_map_record.avsc", Term)).

atom_key_in_map_with_negative_block_count_is_code_10_test() ->
    Id = erlav_nif:erlav_init(<<"test/map_int_null.avsc">>, [use_negative_block_count]),
    Term = #{<<"mapField">> => #{foo => 1}},
    ?assertMatch({error, _, 10}, erlav_nif:erlav_encode(Id, Term)).

binary_keys_still_encode_test() ->
    Id = init("cov_map_record.avsc"),
    Bin = erlav_nif:erlav_encode(Id, #{<<"m">> => #{<<"a">> => #{<<"n">> => 1}}}),
    ?assertEqual(<<2, 2, 97, 2, 0>>, Bin),
    ?assertEqual(#{<<"m">> => #{<<"a">> => #{<<"n">> => 1}}}, erlav_nif:erlav_decode_fast(Id, Bin)).

%% A record, unlike a map, has a fixed set of fields, so an atom key is not
%% a key the record could be asking for: it is ignored and the field it would
%% have named is missing, as it is for any other absent key. Same in both of
%% the record encoder's paths (up to 3 fields one by one, more in a single
%% pass over the input map).
atom_key_in_a_small_record_leaves_the_field_missing_test() ->
    Term = #{boolField => true, <<"longField">> => 1},
    ?assertEqual(<<0, 2>>, enc("tschema_bool.avsc", Term)).

atom_key_in_a_wide_record_leaves_the_field_missing_test() ->
    Term = #{<<"field1">> => 1, <<"field2">> => <<"a">>, field3 => 9,
             <<"field4">> => [], <<"field5">> => 1.0, <<"field6">> => <<"s">>},
    Id = init("tschema_record_wide.avsc"),
    Bin = erlav_nif:erlav_encode(Id, Term),
    ?assertMatch(#{<<"field3">> := undefined, <<"field6">> := <<"s">>},
                 erlav_nif:erlav_decode_fast(Id, Bin)).

%% ============================================================
%% Array-of-union element types
%% ============================================================

array_of_string_or_double_takes_a_double_test() ->
    Id = init("cov_array_string_double.avsc"),
    Bin = erlav_nif:erlav_encode(Id, #{<<"a">> => [1.5, <<"x">>]}),
    ?assertEqual(<<4, 2, 0, 0, 0, 0, 0, 0, 248, 63, 0, 2, 120, 0>>, Bin),
    ?assertEqual(#{<<"a">> => [1.5, <<"x">>]}, erlav_nif:erlav_decode_fast(Id, Bin)).

array_of_string_or_double_rejects_an_integer_test() ->
    %% there is no "long" member to take it
    ?assertMatch({error, _, 8}, enc("cov_array_string_double.avsc", #{<<"a">> => [5]})).

array_of_string_or_double_rejects_a_bignum_test() ->
    ?assertMatch({error, _, 8}, enc("cov_array_string_double.avsc", #{<<"a">> => [1 bsl 70]})).

array_of_string_or_double_rejects_a_tuple_test() ->
    ?assertMatch({error, _, 8}, enc("cov_array_string_double.avsc", #{<<"a">> => [{a}]})).

array_of_string_or_double_rejects_a_map_test() ->
    %% neither a record nor a map member
    ?assertMatch({error, _, 8}, enc("cov_array_string_double.avsc", #{<<"a">> => [#{}]})).

array_of_null_or_enum_rejects_an_unknown_symbol_test() ->
    ?assertMatch({error, _, 8}, enc("cov_array_null_enum.avsc", #{<<"a">> => [<<"CLUBS">>]})).

array_of_null_or_enum_takes_a_symbol_and_null_test() ->
    Id = init("cov_array_null_enum.avsc"),
    Bin = erlav_nif:erlav_encode(Id, #{<<"a">> => [<<"SPADES">>, undefined]}),
    ?assertEqual(<<4, 2, 2, 0, 0>>, Bin),
    ?assertEqual(#{<<"a">> => [<<"SPADES">>, undefined]}, erlav_nif:erlav_decode_fast(Id, Bin)).

%% Only `undefined` is Avro null; any other atom is a type error.
array_of_null_or_enum_rejects_another_atom_test() ->
    ?assertMatch({error, _, 8}, enc("cov_array_null_enum.avsc", #{<<"a">> => [true]})).

array_of_string_or_map_rejects_a_map_that_does_not_fit_test() ->
    Term = #{<<"a">> => [#{<<"k">> => <<"not a long">>}]},
    ?assertMatch({error, _, 8}, enc("cov_array_string_map_long.avsc", Term)).

array_of_long_or_string_rejects_a_map_test() ->
    %% no record or map member at all
    ?assertMatch({error, _, 8}, enc("array_multi_type.avsc", #{<<"arrayField">> => [#{}]})).

array_of_long_or_string_rejects_a_tuple_test() ->
    ?assertMatch({error, _, 8}, enc("array_multi_type.avsc", #{<<"arrayField">> => [{a}]})).

array_of_long_or_string_rejects_an_atom_test() ->
    %% no null member for an atom to select
    ?assertMatch({error, _, 8}, enc("array_multi_type.avsc", #{<<"arrayField">> => [undefined]})).

%% ============================================================
%% Union with 64 or more members before the null
%%
%% A union index of 64 or more no longer fits the one byte the common case
%% writes. The generated schema has 64 record members and then "null", so the
%% null's index is 64 and its zigzag varint is two bytes.
%% ============================================================

wide_union_schema() ->
    Members = [io_lib:format(
                 "{\"type\":\"record\",\"name\":\"R~B\",\"fields\":[{\"name\":\"x\",\"type\":\"long\"}]}", [I])
               || I <- lists:seq(0, 63)],
    iolist_to_binary(
      ["{\"type\":\"record\",\"name\":\"Wide\",\"namespace\":\"erlav.test\",\"fields\":[",
       "{\"name\":\"u\",\"type\":[", lists:join(",", Members), ",\"null\"],\"default\":null},",
       "{\"name\":\"z\",\"type\":\"int\"}]}"]).

wide_union_init() ->
    Path = filename:join(os:getenv("TMPDIR", "/tmp"),
                         "erlav_wide_union_" ++ integer_to_list(erlang:unique_integer([positive])) ++ ".avsc"),
    ok = file:write_file(Path, wide_union_schema()),
    try
        erlav_nif:erlav_init(list_to_binary(Path))
    after
        file:delete(Path)
    end.

wide_union_missing_nullable_field_writes_a_two_byte_index_test() ->
    Id = wide_union_init(),
    Bin = erlav_nif:erlav_encode(Id, #{<<"z">> => 1}),
    ?assertEqual(<<128, 1, 2>>, Bin),
    ?assertEqual(#{<<"u">> => undefined, <<"z">> => 1}, erlav_nif:erlav_decode_fast(Id, Bin)).
