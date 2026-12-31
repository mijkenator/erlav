-module(erlav_nif).

-export([
    erlav_init/1,
    erlav_init/2,
    erlav_encode/2,
    erlav_decode/2,
    erlav_decode_fast/2,
    erlav_projection/2,
    erlav_decode_projected/2,
    erlav_safe_encode/2,
    int_decode/1,
    int_encode/1,
    replace_keys/1
]).

-nifs([erlav_init/1, erlav_init/2, erlav_encode/2, erlav_decode/2, erlav_decode_fast/2, erlav_projection/2, erlav_decode_projected/2, int_encode/1, int_decode/1]).

-on_load(init/0).

-define(APPNAME, erlav_nif).
-define(LIBNAME, erlav_nif).

init() ->
    SoName =
        case code:priv_dir(?APPNAME) of
            {error, bad_name} ->
                case filelib:is_dir(filename:join(["..", priv])) of
                    true ->
                        filename:join(["..", priv, ?LIBNAME]);
                    _ ->
                        filename:join([priv, ?LIBNAME])
                end;
            Dir ->
                filename:join(Dir, ?LIBNAME)
        end,
    erlang:load_nif(SoName, 0).

not_loaded(Line) ->
    erlang:nif_error({not_loaded, [{module, ?MODULE}, {line, Line}]}).

-spec erlav_encode(SchemaId :: integer(), Data :: map()) -> binary() | {error, string(), integer()}.
erlav_encode(_SchemaId, _Data) ->
    not_loaded(?LINE).

%% Decodes an Avro-encoded binary (produced for the given SchemaId) back into
%% an Erlang map. Walks the input with a std::vector<uint8_t>::iterator
%% internally -- see erlav_decode_fast/2 for the raw-pointer variant, which is
%% otherwise identical (same decode logic, same error handling; "fast" refers
%% only to that iterator-vs-pointer implementation detail, not to any
%% difference in what input it's safe to hand either function).
-spec erlav_decode(SchemaId :: integer(), Bin :: binary()) -> map() | {error, string(), integer()}.
erlav_decode(_SchemaId, _Bin) ->
    not_loaded(?LINE).

%% Same decode logic and error handling as erlav_decode/2 -- walks the input
%% with a raw pointer instead of a std::vector<uint8_t>::iterator, which is
%% faster but not any more or less tolerant of malformed/truncated input than
%% erlav_decode/2. Despite the name, this is not an "unsafe" counterpart to a
%% "safe" erlav_decode/2 (contrast erlav_safe_encode/2 below, which *is* a
%% distinct, safer wrapper around erlav_encode/2) -- pick either based on
%% performance, not on how much you trust the input.
-spec erlav_decode_fast(SchemaId :: integer(), Bin :: binary()) -> map() | {error, string(), integer()}.
erlav_decode_fast(_SchemaId, _Bin) ->
    not_loaded(?LINE).

%% Partial (selective) decode, see docs/design-partial-decode.md. Compiles Spec
%% against the schema once; the returned ProjId is then used with
%% erlav_decode_projected/2. Spec is a list of <<"field">> (the field's whole
%% value) and {<<"field">>, SubSpec} (only the listed fields of a record, of
%% every record in an array of records, or of a nullable one of those). An
%% unknown field, a duplicate, or a SubSpec on a field that is not a record or
%% an array of records is an {error, Msg, Code} here, not at decode time.
-spec erlav_projection(SchemaId :: integer(), Spec :: list()) ->
    {ok, ProjId :: integer()} | {error, string(), integer()}.
erlav_projection(_SchemaId, _Spec) ->
    not_loaded(?LINE).

%% Decodes only the fields selected by the projection. The result is a map with
%% exactly the selected keys, equal to selecting them from erlav_decode_fast/2's
%% result. Bytes after the last selected field are not validated, so a corrupt
%% tail that a full decode rejects can still decode successfully here. Strings
%% are always copied, even if the schema was initialised with decode_sub_binaries.
-spec erlav_decode_projected(ProjId :: integer(), Bin :: binary()) ->
    map() | {error, string(), integer()}.
erlav_decode_projected(_ProjId, _Bin) ->
    not_loaded(?LINE).

erlav_init(_A) ->
    not_loaded(?LINE).

%% Options (each also makes the schema a distinct id; see the README):
%%   use_negative_block_count     arrays/maps encode in the negative block form
%%   decode_sub_binaries          long decoded strings are sub-binaries of the input
%%   {encoder_buffer, {binary, N}} encode into a request-owned binary of N bytes
%%   {dirty_decode, MinBytes}     decodes of inputs >= MinBytes run on a dirty
%%                                CPU scheduler
%%   dirty_encode                 every encode runs on a dirty CPU scheduler
erlav_init(_A, _B) ->
    not_loaded(?LINE).

int_encode(_A) ->
    not_loaded(?LINE).
int_decode(_A) ->
    not_loaded(?LINE).

erlav_safe_encode(SchemaId, Data) ->
    erlav_encode(SchemaId, replace_keys(Data)).

replace_keys(Term) when is_map(Term) ->
    maps:fold(
        fun
            (_, [], AccIn) -> AccIn;
            (_, null, AccIn) -> AccIn;
            (K, V, AccIn) -> maps:put(key_to_binary(K), replace_keys(V), AccIn)
        end,
        #{},
        Term
    );
replace_keys([{_, _} | _] = Lst) ->
    replace_keys(maps:from_list(Lst));
replace_keys(L) when is_list(L) -> [replace_keys(Ele) || Ele <- L];
replace_keys(Term) ->
    value_to_binary(Term).

value_to_binary([L1 | _] = L) when is_integer(L1) ->
    case is_string(L) of
        true -> list_to_binary(L);
        _ -> L
    end;
value_to_binary(V) ->
    V.

key_to_binary(A) when is_atom(A) -> atom_to_binary(A);
key_to_binary([L1 | _] = L) when is_integer(L1) -> list_to_binary(L);
key_to_binary(K) -> K.

isprint(X) when X >= 32, X < 127 -> true;
isprint(_) -> false.
is_string(List) when is_list(List) -> lists:all(fun isprint/1, List);
is_string(_) -> false.
