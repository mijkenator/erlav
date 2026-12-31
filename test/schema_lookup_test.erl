-module(schema_lookup_test).

%% #129: erlav_encode / erlav_decode_fast / erlav_decode_projected find their
%% schema or projection through a lock-free table (c_src/id_table.hh) that
%% erlav_init / erlav_projection publish into. The table is chunked (256 ids
%% per chunk), so these tests register ids across several chunks, use unknown
%% ids, and register new ids while other processes are encoding and decoding.

-include_lib("eunit/include/eunit.hrl").

-define(SCHEMA, <<"test/single_int.avsc">>).

%% Each distinct encoder_buffer capacity is a distinct schema id.
init(N) -> erlav_nif:erlav_init(?SCHEMA, [{encoder_buffer, {binary, N}}]).

roundtrip(Id, V) ->
    T = #{<<"f">> => V},
    ?assertEqual(T, erlav_nif:erlav_decode_fast(Id, erlav_nif:erlav_encode(Id, T))).

ids_across_chunks_test_() ->
    {timeout, 60, fun() ->
        Ids = [init(N) || N <- lists:seq(1, 700)],
        ?assertEqual(700, length(lists:usort(Ids))),
        ?assert(lists:max(Ids) > 512),
        [roundtrip(Id, I) || {I, Id} <- lists:zip(lists:seq(1, 700), Ids)],
        %% Re-initialising returns the same id, which still works.
        ?assertEqual(Ids, [init(N) || N <- lists:seq(1, 700)]),
        [roundtrip(Id, -I) || {I, Id} <- lists:zip(lists:seq(1, 700), Ids)]
    end}.

projections_across_chunks_test_() ->
    {timeout, 60, fun() ->
        Ids = [init(N) || N <- lists:seq(1001, 1300)],
        Projs = [begin {ok, P} = erlav_nif:erlav_projection(Id, [<<"f">>]), P end || Id <- Ids],
        ?assertEqual(300, length(lists:usort(Projs))),
        [begin
             Bin = erlav_nif:erlav_encode(Id, #{<<"f">> => I}),
             ?assertEqual(#{<<"f">> => I}, erlav_nif:erlav_decode_projected(P, Bin))
         end || {I, Id, P} <- lists:zip3(lists:seq(1, 300), Ids, Projs)]
    end}.

unknown_ids_test() ->
    Id = erlav_nif:erlav_init(?SCHEMA),
    Bin = erlav_nif:erlav_encode(Id, #{<<"f">> => 1}),
    Max = max_known_id(),
    %% Projection ids are numbered separately from schema ids.
    {ok, MaxP} = erlav_nif:erlav_projection(Max, [<<"f">>]),
    Always = [0, -1, -(1 bsl 31), 1 bsl 20, (1 bsl 20) + 1, (1 bsl 31) - 1],
    [begin
         ?assertError(badarg, erlav_nif:erlav_encode(U, #{<<"f">> => 1})),
         ?assertError(badarg, erlav_nif:erlav_decode_fast(U, Bin)),
         ?assertError(badarg, erlav_nif:erlav_projection(U, [<<"f">>]))
     end || U <- Always ++ [Max + 1, Max + 1000]],
    [?assertError(badarg, erlav_nif:erlav_decode_projected(U, Bin))
     || U <- Always ++ [MaxP + 1, MaxP + 1000]].

%% The highest schema id handed out so far: a fresh distinct option set.
max_known_id() -> init(erlang:unique_integer([positive]) + 100000).

%% Readers hammer existing ids while a writer registers new schemas and
%% projections; every new id is used by the readers right after it is
%% returned.
concurrent_registration_test_() ->
    {timeout, 120, fun() ->
        Base = [init(N) || N <- lists:seq(2001, 2010)],
        Parent = self(),
        Shared = ets:new(ids, [public, set, {read_concurrency, true}]),
        [ets:insert(Shared, {Id, Id}) || Id <- Base],
        Stop = make_ref(),
        Readers = [spawn_link(fun() -> reader(Parent, Shared, Stop, 0) end) || _ <- lists:seq(1, 8)],
        New = [begin
                   Id = init(N),
                   {ok, P} = erlav_nif:erlav_projection(Id, [<<"f">>]),
                   ets:insert(Shared, {Id, P}),
                   Id
               end || N <- lists:seq(3001, 3400)],
        [R ! Stop || R <- Readers],
        Results = [receive {R, Res} -> Res end || R <- Readers],
        ?assertEqual([], [E || {errors, E} <- Results, E =/= []]),
        ?assert(lists:sum([C || {ok, C} <- Results]) > 0),
        [roundtrip(Id, 5) || Id <- New]
    end}.

%% Runs at least ?MIN_READS iterations, so readers overlap the registrations
%% even if the writer finishes first.
-define(MIN_READS, 5000).
reader(Parent, Tab, Stop, Count) when Count >= ?MIN_READS ->
    receive
        Stop -> Parent ! {self(), {ok, Count}}
    after 0 -> read_once(Parent, Tab, Stop, Count)
    end;
reader(Parent, Tab, Stop, Count) ->
    read_once(Parent, Tab, Stop, Count).

read_once(Parent, Tab, Stop, Count) ->
    begin
        Entries = ets:tab2list(Tab),
        {Id, P} = lists:nth(rand:uniform(length(Entries)), Entries),
        V = rand:uniform(1000),
        Bin = erlav_nif:erlav_encode(Id, #{<<"f">> => V}),
        Got = {erlav_nif:erlav_decode_fast(Id, Bin),
               case P of Id -> #{<<"f">> => V}; _ -> erlav_nif:erlav_decode_projected(P, Bin) end},
        case Got of
            {#{<<"f">> := V}, #{<<"f">> := V}} -> reader(Parent, Tab, Stop, Count + 1);
            Bad -> receive Stop -> Parent ! {self(), {errors, [{Id, P, Bad}]}} end
        end
    end.
