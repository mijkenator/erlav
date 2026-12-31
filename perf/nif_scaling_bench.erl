%% Throughput of erlav_encode / erlav_decode_fast with one process per
%% scheduler, on a one-field record (so per-call overhead dominates). Total
%% throughput should grow with the number of processes; before #129 it fell,
%% because every call took a global shared lock. Run from the repository root:
%%   rebar3 as test compile
%%   erl +S 12:12 -pa _build/test/lib/*/ebin -noshell \
%%     -s nif_scaling_bench run -s init stop
-module(nif_scaling_bench).
-export([run/0, run/1]).

run() -> run([1, 2, 4, 8, erlang:system_info(schedulers_online)]).

run(ProcCounts) ->
    Id = erlav_nif:erlav_init(<<"test/single_int.avsc">>),
    T = #{<<"f">> => 7},
    B = erlav_nif:erlav_encode(Id, T),
    {ok, P} = erlav_nif:erlav_projection(Id, [<<"f">>]),
    io:format("~-6s ~14s ~14s ~14s~n", ["procs", "encode Mops/s", "decode Mops/s", "project Mops/s"]),
    lists:foreach(fun(N) ->
        Enc = throughput(N, fun() -> erlav_nif:erlav_encode(Id, T) end),
        Dec = throughput(N, fun() -> erlav_nif:erlav_decode_fast(Id, B) end),
        Prj = throughput(N, fun() -> erlav_nif:erlav_decode_projected(P, B) end),
        io:format("~-6w ~14.2f ~14.2f ~14.2f~n", [N, Enc, Dec, Prj])
    end, lists:usort(ProcCounts)).

%% Millions of calls per second across N processes, one bound to each of the
%% first N schedulers, each making the same number of calls.
throughput(N, F) ->
    Calls = 500000,
    Parent = self(),
    Pids = [spawn_opt(fun() ->
                receive go -> ok end,
                loop(F, Calls),
                Parent ! {done, self()}
            end, [{scheduler, I}]) || I <- lists:seq(1, N)],
    loop(F, 1000),
    Start = erlang:monotonic_time(nanosecond),
    [Pid ! go || Pid <- Pids],
    [receive {done, Pid} -> ok end || Pid <- Pids],
    N * Calls / ((erlang:monotonic_time(nanosecond) - Start) / 1000).

loop(_, 0) -> ok;
loop(F, K) -> F(), loop(F, K - 1).
