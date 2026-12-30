-module(init_output_test).

%% A NIF writing to the C stdout bypasses Erlang's I/O and lands in whatever
%% console or log the application's stdout goes to. erlav_init/1 printed
%% "ENUM" for every enum field declared as a named type object. Run the init
%% in a separate VM and check nothing reaches its stdout.

-include_lib("eunit/include/eunit.hrl").

schemas() ->
    [<<"test/enum.avsc">>, <<"test/projection_types.avsc">>,
     <<"test/robust_all.avsc">>, <<"test/tschema_named_enum_ref.avsc">>,
     <<"test/opnrtb.avsc">>].

init_writes_nothing_to_stdout_test_() ->
    {timeout, 120, fun() ->
        Erl = os:find_executable("erl"),
        ?assertNotEqual(false, Erl),
        Paths = lists:append([["-pa", P] || P <- code:get_path(), filelib:is_dir(P)]),
        Inits = lists:join(", ", [io_lib:format("erlav_nif:erlav_init(~p)", [S]) || S <- schemas()]),
        Eval = lists:flatten(["[", Inits, "], halt()."]),
        Port = open_port({spawn_executable, Erl},
                         [{args, ["-noshell" | Paths] ++ ["-eval", Eval]},
                          exit_status, stderr_to_stdout, binary]),
        {Out, Status} = collect(Port, <<>>),
        ?assertEqual({<<>>, 0}, {Out, Status})
    end}.

collect(Port, Acc) ->
    receive
        {Port, {data, D}} -> collect(Port, <<Acc/binary, D/binary>>);
        {Port, {exit_status, S}} -> {Acc, S}
    after 100000 -> {Acc, timeout}
    end.
