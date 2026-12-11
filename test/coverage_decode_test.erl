-module(coverage_decode_test).

%% Decoder, projection and schema-parsing paths that had no test (#102). Each
%% test pins a specific code or result.

-include_lib("eunit/include/eunit.hrl").

init(File) ->
    erlav_nif:erlav_init(list_to_binary("test/" ++ File)).

project(SchemaId, Spec) ->
    {ok, ProjId} = erlav_nif:erlav_projection(SchemaId, Spec),
    ProjId.

%% ============================================================
%% Truncated and overlong input
%% ============================================================

%% A float is four bytes; the iterator-based decoder reports two as truncated
%% input, as the pointer-based one does.
truncated_float_is_code_13_in_both_decoders_test() ->
    Id = init("cov_single_float.avsc"),
    Expected = {error, "Decode: unexpected end of input", 13},
    ?assertEqual(Expected, erlav_nif:erlav_decode(Id, <<1, 2>>)),
    ?assertEqual(Expected, erlav_nif:erlav_decode_fast(Id, <<1, 2>>)).

%% A varint longer than the ten bytes a 64-bit value can need.
int_decode_rejects_an_overlong_varint_test() ->
    ?assertError(badarg, erlav_nif:int_decode(binary:copy(<<255>>, 11))).

%% ============================================================
%% Skipping while projecting
%% ============================================================

%% Every member kind the array-of-union skipper knows: null, string, long,
%% double, a nested array, a record and an enum.
projection_skips_an_array_of_union_field_test() ->
    Id = init("cov_array_union_skip.avsc"),
    Term = #{<<"a">> => [undefined, <<"s">>, 7, 1.5, [1, 2], #{<<"q">> => 3}, <<"Q">>],
             <<"z">> => 9},
    Bin = erlav_nif:erlav_encode(Id, Term),
    ?assertEqual(Term, erlav_nif:erlav_decode_fast(Id, Bin)),
    ?assertEqual(#{<<"z">> => 9}, erlav_nif:erlav_decode_projected(project(Id, [<<"z">>]), Bin)).

projection_skips_an_array_of_string_or_map_test() ->
    Id = init("cov_array_union_skip_map.avsc"),
    Term = #{<<"a">> => [<<"s">>, #{<<"k">> => 1}], <<"z">> => 9},
    Bin = erlav_nif:erlav_encode(Id, Term),
    ?assertEqual(#{<<"z">> => 9}, erlav_nif:erlav_decode_projected(project(Id, [<<"z">>]), Bin)).

%% A branch index the array-of-union has no member for, skipped as well as decoded.
array_union_branch_index_out_of_range_is_code_15_test() ->
    Id = init("cov_array_union_skip.avsc"),
    ProjId = project(Id, [<<"z">>]),
    Out = {error, "Decode: union branch index 20 out of range (valid 0..6)", 15},
    Neg = {error, "Decode: union branch index -1 out of range (valid 0..6)", 15},
    ?assertEqual(Out, erlav_nif:erlav_decode_fast(Id, <<2, 40, 0, 18>>)),
    ?assertEqual(Out, erlav_nif:erlav_decode_projected(ProjId, <<2, 40, 0, 18>>)),
    ?assertEqual(Neg, erlav_nif:erlav_decode_projected(ProjId, <<2, 1, 0, 18>>)).

%% No encoder can write a boolean into an array-of-union, so the bytes are
%% written by hand: one item of branch 1 (the boolean), then z = 9. The decoder
%% has no reading for that member either, and says so in both paths.
array_union_member_without_a_reading_is_code_10_test() ->
    Id = init("cov_array_union_boolean.avsc"),
    Bin = <<2, 2, 1, 0, 18>>,
    Expected = {error, "Array union: unresolved member type 'boolean'", 10},
    ?assertEqual(Expected, erlav_nif:erlav_decode_fast(Id, Bin)),
    ?assertEqual(Expected, erlav_nif:erlav_decode_projected(project(Id, [<<"z">>]), Bin)).

%% erlav_init accepts "size": -1, but no value has that many bytes, so a decode
%% that has to step over the field reports truncated input rather than reading
%% a negative length.
fixed_with_a_negative_size_is_code_13_test() ->
    Id = init("cov_fixed_negative_size.avsc"),
    Expected = {error, "Decode: unexpected end of input", 13},
    ?assertEqual(Expected, erlav_nif:erlav_decode_fast(Id, <<5, 6, 7>>)),
    ?assertEqual(Expected, erlav_nif:erlav_decode_projected(project(Id, [<<"z">>]), <<5, 6, 7>>)).

%% More selected fields than the 64 the decoder keeps on the stack.
projection_of_more_than_64_fields_test() ->
    Id = init("cov_record_70_fields.avsc"),
    Names = [list_to_binary("f" ++ integer_to_list(I)) || I <- lists:seq(0, 69)],
    Term = maps:from_list(lists:zip(Names, lists:seq(0, 69))),
    Bin = erlav_nif:erlav_encode(Id, Term),
    ?assertEqual(Term, erlav_nif:erlav_decode_projected(project(Id, Names), Bin)).

%% ============================================================
%% Projection spec
%% ============================================================

projection_of_a_bare_null_field_is_code_114_test() ->
    Id = init("null_field.avsc"),
    ?assertEqual({error, "erlav_projection: field 'nullField' has no decodable type", 114},
                 erlav_nif:erlav_projection(Id, [<<"nullField">>])).

%% A sub-spec on a record field that is not wrapped in a union.
projection_with_a_sub_spec_on_a_directly_nested_record_test() ->
    Id = init("cov_nested_record.avsc"),
    Term = #{<<"inner">> => #{<<"x">> => 1, <<"y">> => <<"s">>}, <<"z">> => 4},
    Bin = erlav_nif:erlav_encode(Id, Term),
    ProjId = project(Id, [{<<"inner">>, [<<"y">>]}, <<"z">>]),
    ?assertEqual(#{<<"inner">> => #{<<"y">> => <<"s">>}, <<"z">> => 4},
                 erlav_nif:erlav_decode_projected(ProjId, Bin)).

projection_with_a_sub_spec_on_a_scalar_field_is_code_115_test() ->
    Id = init("cov_nested_record.avsc"),
    ?assertMatch({error, "erlav_projection: field 'z' is not a record" ++ _, 115},
                 erlav_nif:erlav_projection(Id, [{<<"z">>, [<<"x">>]}])).

%% ============================================================
%% Schema parsing
%% ============================================================

union_member_that_is_a_number_is_rejected_test() ->
    ?assertEqual({error, "erlav_init: Not implemented 5", 102}, init("cov_union_number_member.avsc")).

%% "map", "array" and "record" are type names, but a field cannot be given one
%% bare: it has no values/items/fields to parse. (The schema parser's own
%% bare-name branches for these are not reached this way: the field's "type"
%% is taken for a container definition first.)
field_type_given_as_a_bare_container_name_is_rejected_test() ->
    Expected = {error, "erlav_init: Not implemented 7", 102},
    ?assertEqual(Expected, init("cov_bare_map_type.avsc")),
    ?assertEqual(Expected, init("cov_bare_array_type.avsc")),
    ?assertEqual(Expected, init("cov_bare_record_type.avsc")).
