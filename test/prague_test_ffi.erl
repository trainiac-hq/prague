-module(prague_test_ffi).
-export([create_topic/4, allow/4, delete_records/4, produce/5, committed/2]).
-export([named/2, coordinator_of/1, readers_of/1, fetcher_of/1, connections_below/1]).
-export([kill/1, stop_tree/1, atoms/0, system_time_ms/0]).
-export([await_up/1, with_zstd/1, compress/1, decompress/1]).
-export([fetched/2, shell/1, quiet/0, counter/0, counted/1]).

-include_lib("kafka_protocol/include/kpro.hrl").

as_admin(Port, Do) ->
    {ok, Started} = application:ensure_all_started(brod),
    Config = #{sasl => {plain, <<"admin">>, <<"admin">>}, nolink => true, connect_timeout => 5000},
    {ok, Connection} = kpro:connect_any([{"localhost", Port}], Config),
    try Do(Connection)
    after
        ok = kpro:close_connection(Connection),
        is_list(Started)
    end.

await_up(Port) ->
    await_up(Port, 100).

await_up(Port, Tries) when Tries > 0 ->
    try
        as_admin(Port, fun(C) -> {ok, {Host, At}} = kpro:discover_coordinator(C, group, <<"any">>, 2000), {Host, At} end)
    of
        {Host, At} when is_binary(Host), is_integer(At) -> nil
    catch
        Class:Reason when is_atom(Class), Reason =/= nil ->
            timer:sleep(200),
            await_up(Port, Tries - 1)
    end.

newest(Connection, Api) ->
    {ok, {Oldest, Newest}} = kpro:get_api_vsn_range(Connection, Api),
    true = Oldest =< Newest,
    Newest.

ask(Connection, Request) ->
    {ok, #kpro_rsp{msg = Answer}} = kpro:request_sync(Connection, Request, 10000),
    Answer.

create_topic(Port, Topic, Partitions, Settings) ->
    as_admin(Port, fun(C) ->
        Wanted = #{name => Topic, num_partitions => Partitions, replication_factor => 1, assignments => [],
                   configs => [#{name => Name, value => Value} || {Name, Value} <- Settings]},
        Request = kpro_req_lib:create_topics(newest(C, create_topics), [Wanted], #{timeout => 5000}),
        [Created] = kpro:find(topics, ask(C, Request)),
        no_error = kpro:find(error_code, Created),
        nil
    end).

allow(Port, User, Kind, Name) ->
    as_admin(Port, fun(C) ->
        Type = case Kind of topic -> 2; group -> 3 end,
        Creation = #{resource_type => Type, resource_name => Name, resource_pattern_type => 3,
                     principal => <<"User:", User/binary>>, host => <<"*">>, operation => 3, permission_type => 3},
        Request = kpro:make_request(create_acls, 1, #{creations => [Creation]}),
        Answer = ask(C, Request),
        true = is_map(Answer),
        nil
    end).

with_zstd(Run) ->
    ok = kpro:provide_compression([{zstd, ?MODULE}]),
    try Run()
    after
        ok = kpro:provide_compression([{zstd, ezstd}])
    end.

compress(Data) -> iolist_to_binary(zstd:compress(Data)).

decompress(Data) -> iolist_to_binary(zstd:decompress(Data)).

delete_records(Port, Topic, Partition, Offset) ->
    as_admin(Port, fun(C) ->
        Request = kpro:make_request(delete_records, 1, #{
            topics => [#{topic => Topic, partitions => [#{partition => Partition, offset => Offset}]}],
            timeout => 5000
        }),
        true = is_map(ask(C, Request)),
        nil
    end).

produce(Port, Topic, Partition, Messages, Codec) ->
    produce(Port, Topic, Partition, Messages, Codec, 50).

produce(Port, Topic, Partition, Messages, Codec, Tries) ->
    case try_produce(Port, Topic, Partition, Messages, Codec) of
        {ok, Offset} ->
            Offset;
        {error, not_leader_for_partition} when Tries > 0 ->
            timer:sleep(200),
            produce(Port, Topic, Partition, Messages, Codec, Tries - 1)
    end.

try_produce(Port, Topic, Partition, Messages, Codec) ->
    as_admin(Port, fun(C) ->
        Batch = [#{key => K, value => V, headers => H} || {K, H, V} <- Messages],
        Encoded = encode(Batch, Codec),
        Request = kpro_req_lib:produce(7, Topic, Partition, Encoded, #{}),
        [Answered] = kpro:find(responses, ask(C, Request)),
        [One] = kpro:find(partition_responses, Answered),
        case kpro:find(error_code, One) of
            no_error -> {ok, kpro:find(base_offset, One)};
            Code -> {error, Code}
        end
    end).

encode(Batch, plain) ->
    Batch;
encode(Batch, gzip) ->
    encoded(Batch, gzip);
encode(Batch, zstd) ->
    with_zstd(fun() -> encoded(Batch, zstd) end).

encoded(Batch, Codec) ->
    {Size, Bytes} = kpro_batch:encode(2, Batch, Codec),
    {magic_v2, Size, Bytes}.

committed(Port, Group) ->
    Config = [{sasl, {plain, <<"admin">>, <<"admin">>}}, {connect_timeout, 5000}],
    case brod:fetch_committed_offsets([{"localhost", Port}], Config, Group) of
        {ok, Topics} ->
            lists:sort([
                {kpro:find(name, T), kpro:find(partition_index, P), kpro:find(committed_offset, P)}
             || T <- Topics, P <- kpro:find(partitions, T)
            ]);
        {error, Reason} when is_atom(Reason); is_list(Reason); is_tuple(Reason) ->
            []
    end.

fetched(Sends, Again) ->
    {ok, Started} = application:ensure_all_started(brod),
    true = is_list(Started),
    Server = spawn_link(fun() -> serve(Sends) end),
    Fetched =
        case prague_fetcher:from({Server, <<"trains">>, 0}, 5, 1000, Again) of
            {ok, Next, Messages} ->
                {ok, {Next, [{Offset, Body} || {message, <<"trains">>, 0, Offset, {some, At}, <<"k">>, [], Body} <- Messages, is_integer(At)]}};
            {failed, {unreadable, Why}} ->
                {error, Why}
        end,
    unlink(Server),
    exit(Server, kill),
    Fetched.

serve(Sends) ->
    receive
        {{From, Reference}, get_api_vsns} ->
            From ! {Reference, {ok, #{fetch => {0, 11}}}},
            serve(Sends);
        {{From, Reference}, {send, #kpro_req{ref = Ref, api = fetch, vsn = Version}}} ->
            From ! {Reference, ok},
            [What | Rest] = Sends,
            Header = #{partition => 0, error_code => no_error, high_watermark => 10, last_stable_offset => 10,
                       aborted_transactions => undefined},
            Answer = #{responses => [#{topic => <<"trains">>, partition_responses => [
                #{partition_header => Header, record_set => sent(What)}
            ]}]},
            From ! {msg, self(), #kpro_rsp{ref = Ref, api = fetch, vsn = Version, msg = Answer}},
            serve(Rest)
    end.

sent(nothing) ->
    <<>>;
sent(message) ->
    batch(0, #{key => <<"k">>, value => <<"five">>, headers => []});
sent(transaction_end) ->
    batch(16#20, #{key => <<0:16, 0:16>>, value => <<0:16, 0:32>>, headers => []}).

batch(Attributes, Message) ->
    {Size, Encoded} = kpro_batch:encode(2, [Message], no_compression),
    <<0:64, Length:32, Epoch:32, 2:8, Crc:32, 0:16, Rest/binary>> = iolist_to_binary(Encoded),
    Size = Length + 12,
    true = is_integer(Crc),
    Body = <<Attributes:16, Rest/binary>>,
    <<5:64, Length:32, Epoch:32, 2:8, (crc32cer:nif(Body)):32, Body/binary>>.

named(Name, Suffix) ->
    case whereis(binary_to_atom(<<(atom_to_binary(Name))/binary, Suffix/binary>>)) of
        undefined -> {error, nil};
        Pid -> {ok, Pid}
    end.

coordinator_of(Membership) ->
    first([P || P <- linked(Membership), initial(P) =:= {brod_group_coordinator, init, 1}]).

first([]) -> {error, nil};
first([Pid | More]) when is_list(More) -> {ok, Pid}.

linked(Pid) ->
    case process_info(Pid, links) of
        {links, Links} -> [P || P <- Links, is_pid(P)];
        undefined -> []
    end.

readers_of(Membership) ->
    [P || P <- linked(Membership), lists:any(fun is_fetcher/1, linked(P))].

fetcher_of(Reader) ->
    first([P || P <- linked(Reader), is_fetcher(P)]).

is_fetcher(Pid) ->
    initial(Pid) =:= {prague_fetcher, run, 5}.

connections_below(Membership) ->
    {ok, Coordinator} = coordinator_of(Membership),
    Fetchers = [F || R <- readers_of(Membership), {ok, F} <- [fetcher_of(R)]],
    [C || P <- [Coordinator | Fetchers], C <- linked(P), initial(C) =:= {kpro_connection, init, 4}].

initial(Pid) ->
    case process_info(Pid, dictionary) of
        {dictionary, D} -> proplists:get_value('$initial_call', D);
        undefined -> undefined
    end.

text(Term) -> unicode:characters_to_binary(io_lib:format("~0p", [Term])).

kill(Pid) ->
    Reference = monitor(process, Pid),
    exit(Pid, kill),
    receive
        {'DOWN', Reference, process, Pid, Reason} when Reason =/= nil -> nil
    after 5000 -> erlang:error(still_there)
    end.

stop_tree(Pid) ->
    Reference = monitor(process, Pid),
    unlink(Pid),
    exit(Pid, shutdown),
    receive
        {'DOWN', Reference, process, Pid, Reason} -> text(Reason)
    after 30000 -> erlang:error(still_there)
    end.

atoms() -> erlang:system_info(atom_count).

system_time_ms() -> erlang:system_time(millisecond).

shell(Command) ->
    unicode:characters_to_binary(os:cmd(binary_to_list(Command))).

quiet() ->
    logger:set_primary_config(level, critical),
    nil.

counter() -> atomics:new(1, []).

counted(Counter) -> atomics:add_get(Counter, 1, 1).
