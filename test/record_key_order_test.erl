-module(record_key_order_test).

%% #118: decode() and project() write record keys in term order so that
%% enif_make_map_from_arrays gets sorted input. Map equality does not depend
%% on build order, so these tests check that every key still meets its own
%% value: fields declared out of term order, a field that emits no key (type
%% "null"), nested records, and records on both sides of the 32-key flatmap
%% limit, where the pre-sort is switched off.

-include_lib("eunit/include/eunit.hrl").

-define(SCHEMA, <<"test/record_key_order.avsc">>).

inner(Y) -> #{<<"y">> => Y, <<"x">> => integer_to_binary(Y), <<"xx">> => Y * 2}.

term() ->
    #{<<"zeta">> => 1, <<"beta">> => <<"b">>, <<"Alpha">> => 3,
      <<"alpha">> => 4, <<"al">> => true, <<"inner">> => inner(5),
      <<"maybe">> => inner(6), <<"list">> => [inner(7), inner(8)],
      <<"a">> => 9.5}.

decode_test() ->
    Id = erlav_nif:erlav_init(?SCHEMA),
    T = term(),
    %% "nothing" (type "null") emits no key; that is the field decode()
    %% skips, so the key slots must not count it.
    ?assertEqual(T, erlav_nif:erlav_decode_fast(Id, erlav_nif:erlav_encode(Id, T))).

%% Matches erlavro's decoder too, apart from the "null" field, which erlavro
%% returns as null and erlav omits (unchanged by #118).
erlavro_agrees_test() ->
    Id = erlav_nif:erlav_init(?SCHEMA),
    {ok, Json} = file:read_file(?SCHEMA),
    Dec = avro:make_simple_decoder(Json, []),
    Bin = erlav_nif:erlav_encode(Id, term()),
    ?assertEqual(maps:remove(<<"nothing">>, tst_utils:normalize_erlavro(Dec(Bin))),
                 erlav_nif:erlav_decode_fast(Id, Bin)).

projection_test_() ->
    Id = erlav_nif:erlav_init(?SCHEMA),
    Bin = erlav_nif:erlav_encode(Id, term()),
    Full = erlav_nif:erlav_decode_fast(Id, Bin),
    Specs = [[<<"zeta">>, <<"a">>],
             [<<"a">>, <<"zeta">>, <<"al">>, <<"Alpha">>],
             [{<<"inner">>, [<<"xx">>, <<"x">>]}, <<"beta">>],
             [{<<"list">>, [<<"y">>, <<"x">>]}, {<<"maybe">>, [<<"xx">>]}],
             [<<"alpha">>, <<"Alpha">>, <<"al">>, <<"a">>]],
    [{lists:flatten(io_lib:format("~p", [Spec])), fun() ->
         {ok, P} = erlav_nif:erlav_projection(Id, Spec),
         ?assertEqual(select(Spec, Full), erlav_nif:erlav_decode_projected(P, Bin))
     end} || Spec <- Specs].

select(Spec, M) when is_map(M) ->
    maps:from_list(
      [case S of
           {K, Sub} -> {K, select(Sub, maps:get(K, M))};
           K -> {K, maps:get(K, M)}
       end || S <- Spec, maps:is_key(key(S), M)]);
select(Spec, L) when is_list(L) -> [select(Spec, E) || E <- L];
select(_, undefined) -> undefined.

key({K, _}) -> K;
key(K) -> K.

%% Fields named in reverse term order, N of them: 32 is the widest flatmap
%% (pre-sorted), 33 is a hashmap (schema order kept).
wide_record_test_() ->
    [{integer_to_list(N) ++ " fields", fun() -> wide(N) end} || N <- [31, 32, 33, 40]].

wide(N) ->
    Dir = filename:join(os:getenv("TMPDIR", "/tmp"), "erlav_key_order"),
    ok = filelib:ensure_path(Dir),
    File = filename:join(Dir, "wide" ++ integer_to_list(N) ++ ".avsc"),
    Names = [iolist_to_binary(io_lib:format("f~3..0B", [N - I])) || I <- lists:seq(1, N)],
    Fields = lists:join(",", [["{\"name\":\"", Nm, "\",\"type\":\"long\"}"] || Nm <- Names]),
    ok = file:write_file(File, ["{\"type\":\"record\",\"name\":\"W\",\"fields\":[", Fields, "]}"]),
    Id = erlav_nif:erlav_init(list_to_binary(File)),
    T = maps:from_list(lists:zip(Names, lists:seq(1, N))),
    Bin = erlav_nif:erlav_encode(Id, T),
    ?assertEqual(T, erlav_nif:erlav_decode_fast(Id, Bin)),
    Spec = lists:reverse(Names),
    {ok, P} = erlav_nif:erlav_projection(Id, Spec),
    ?assertEqual(T, erlav_nif:erlav_decode_projected(P, Bin)).
