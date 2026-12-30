-module(encode_field_lookup_test).

%% #122: encoderecord places input map keys by walking the record's fields in
%% term order alongside the map's key order, falling back to the hash lookup
%% for any key the walk cannot place. The encoded bytes must not depend on
%% which path found a field. The oracle is erlavro's encoder, which writes the
%% same bytes as erlav for records without arrays or maps.

-include_lib("eunit/include/eunit.hrl").

-define(SCHEMA, <<"test/encode_field_lookup.avsc">>).

inner(Y) -> #{<<"y">> => Y, <<"x">> => integer_to_binary(Y), <<"xx">> => Y * 2, <<"w">> => Y + 1}.

full() ->
    #{<<"zeta">> => 1, <<"beta">> => <<"b">>, <<"Alpha">> => 3, <<"alpha">> => 4,
      <<"al">> => true, <<"a">> => 9.5, <<"opt1">> => <<"o">>, <<"opt2">> => 7,
      <<"mid">> => 8, <<"inner">> => inner(5)}.

%% erlavro needs every field; nullable ones missing from erlav's input are null.
for_erlavro(T) ->
    Nulls = maps:from_list([{K, null} || K <- [<<"opt1">>, <<"opt2">>, <<"mid">>]]),
    Inner = maps:merge(#{<<"w">> => null}, maps:get(<<"inner">>, T)),
    maps:merge(Nulls, T#{<<"inner">> => Inner}).

expected(Schema, T) ->
    {ok, Json} = file:read_file(Schema),
    Enc = avro:make_simple_encoder(Json, []),
    iolist_to_binary(Enc(for_erlavro(T))).

check(T) -> check(?SCHEMA, T, T).
check(Schema, Input, Clean) ->
    Id = erlav_nif:erlav_init(Schema),
    ?assertEqual(expected(Schema, Clean), erlav_nif:erlav_encode(Id, Input)).

all_fields_test() -> check(full()).

%% Optional fields missing at the start, middle and end of the term order.
missing_optional_fields_test_() ->
    [{lists:flatten(io_lib:format("~p", [Drop])), fun() ->
          check(maps:without(Drop, full()))
      end} || Drop <- [[<<"opt1">>], [<<"opt2">>], [<<"mid">>], [<<"opt1">>, <<"opt2">>, <<"mid">>]]].

%% Keys that are not fields, sorting before, between and after the fields
%% ("A" < "Alpha" < "a" < ... < "zeta" < "zz"), and non-binary keys.
extra_keys_test_() ->
    [{lists:flatten(io_lib:format("~p", [maps:keys(Extra)])), fun() ->
          T = full(),
          check(?SCHEMA, maps:merge(T, Extra), T),
          check(?SCHEMA, maps:merge(maps:without([<<"mid">>, <<"opt1">>], T), Extra),
                maps:without([<<"mid">>, <<"opt1">>], T))
      end} || Extra <- [#{<<"A">> => 1}, #{<<"">> => 1}, #{<<"alp">> => 1},
                        #{<<"alphaa">> => 1}, #{<<"m">> => 1}, #{<<"zz">> => 1},
                        #{<<"zeta2">> => 1, <<"A">> => 2, <<"b">> => 3},
                        #{atom_key => 1, 42 => 2, {t} => 3},
                        maps:from_list([{<<"x", (integer_to_binary(I))/binary>>, I} || I <- lists:seq(1, 20)])]].

%% The same term built in different ways compares and encodes the same.
construction_order_test() ->
    T = full(),
    Rev = maps:from_list(lists:reverse(maps:to_list(T))),
    Puts = lists:foldl(fun({K, V}, M) -> M#{K => V} end, #{}, lists:reverse(maps:to_list(T))),
    [check(?SCHEMA, X, T) || X <- [Rev, Puts]].

%% Wider than 32 keys the input is a hashmap, which does not iterate in term
%% order: the walk mostly misses and the hash lookup places the keys.
wide_records_test_() ->
    [{integer_to_list(N) ++ " fields", fun() -> wide(N) end} || N <- [31, 32, 33, 40, 70]].

wide(N) ->
    Dir = filename:join(os:getenv("TMPDIR", "/tmp"), "erlav_field_lookup"),
    ok = filelib:ensure_path(Dir),
    File = filename:join(Dir, "wide" ++ integer_to_list(N) ++ ".avsc"),
    Names = [iolist_to_binary(io_lib:format("f~3..0B", [(I * 37) rem 1000])) || I <- lists:seq(1, N)],
    Fields = lists:join(",", [["{\"name\":\"", Nm, "\",\"type\":[\"null\",\"long\"],\"default\":null}"] || Nm <- Names]),
    ok = file:write_file(File, ["{\"type\":\"record\",\"name\":\"W\",\"fields\":[", Fields, "]}"]),
    Schema = list_to_binary(File),
    {ok, Json} = file:read_file(Schema),
    Enc = avro:make_simple_encoder(Json, []),
    Id = erlav_nif:erlav_init(Schema),
    Full = maps:from_list(lists:zip(Names, lists:seq(1, N))),
    Every3rd = maps:from_list([{K, V} || {K, V} <- maps:to_list(Full), V rem 3 =/= 0]),
    Extra = maps:from_list([{<<"e", (integer_to_binary(I))/binary>>, I} || I <- lists:seq(1, 10)]),
    [begin
         Want = iolist_to_binary(Enc(maps:merge(maps:from_list([{K, null} || K <- Names]), Clean))),
         ?assertEqual(Want, erlav_nif:erlav_encode(Id, Input))
     end || {Input, Clean} <- [{Full, Full}, {Every3rd, Every3rd},
                               {maps:merge(Full, Extra), Full},
                               {maps:merge(Every3rd, Extra), Every3rd},
                               %% shrunk back below 33 keys after being a hashmap
                               {maps:without(lists:nthtail(min(N, 30), Names), maps:merge(Full, Extra)),
                                maps:without(lists:nthtail(min(N, 30), Names), Full)}]].
