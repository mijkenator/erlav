-module(nested_encode_error_test).
-include_lib("eunit/include/eunit.hrl").

%% Issue #109: errors from nested map/array values must reach erlav_encode.

-define(MODES, [[], [use_negative_block_count],
                [{encoder_buffer, {binary, 8}}],
                [use_negative_block_count, {encoder_buffer, {binary, 8}}]]).

each_mode(F) -> lists:foreach(fun(O) -> F(erlav_nif:erlav_init(<<"test/tschema_map_str.avsc">>, O), O) end, ?MODES).

err(R) -> ?assertMatch({error, _, _}, R).

map_scalar_value_test() ->
    each_mode(fun(Id, _) ->
        err(erlav_nif:erlav_encode(Id, #{<<"mapField">> => #{<<"k">> => 42}})),
        err(erlav_nif:erlav_encode(Id, #{<<"mapField">> => #{<<"a">> => <<"ok">>, <<"b">> => 42}})),
        Good = #{<<"mapField">> => #{<<"k">> => <<"v">>}},
        Bin = erlav_nif:erlav_encode(Id, Good),
        ?assert(is_binary(Bin)),
        ?assertEqual(Good, erlav_nif:erlav_decode_fast(Id, Bin))
    end).

array_complex_element_test() ->
    lists:foreach(fun(O) ->
        Id = erlav_nif:erlav_init(<<"test/array_map.avsc">>, O),
        err(erlav_nif:erlav_encode(Id, #{<<"arrayField">> => [42]})),
        err(erlav_nif:erlav_encode(Id, #{<<"arrayField">> => [#{<<"k">> => <<"v">>}, 42]})),
        err(erlav_nif:erlav_encode(Id, #{<<"arrayField">> => [#{<<"k">> => 1}]})),
        Good = #{<<"arrayField">> => [#{<<"k">> => <<"v">>}]},
        Bin = erlav_nif:erlav_encode(Id, Good),
        ?assert(is_binary(Bin)),
        ?assertEqual(Good, erlav_nif:erlav_decode_fast(Id, Bin))
    end, ?MODES).

nested_containers_test() ->
    lists:foreach(fun(O) ->
        Id = erlav_nif:erlav_init(<<"test/array_array.avsc">>, O),
        err(erlav_nif:erlav_encode(Id, #{<<"arrayField">> => [[1], [<<"x">>]]})),
        err(erlav_nif:erlav_encode(Id, #{<<"arrayField">> => [[1], 5]})),
        Good = #{<<"arrayField">> => [[1, 2], [3]]},
        ?assertEqual(Good, erlav_nif:erlav_decode_fast(Id, erlav_nif:erlav_encode(Id, Good)))
    end, ?MODES).
