-module(prague_test_ffi).
-export([prepare/1, create_topic/4, delete_records/4, produce/5]).
-export([commits/4, members/2, expel/3]).
-export([said/2, shell/1, unique/0, quiet/0, atoms/0, names_since/1]).
-export([coordinator_of/1, readers_of/1, fetcher_of/1, connections_below/1]).
-export([commit/1, suspend/1, watch/1, fetches/0]).
-export([with_zstd/1, compress/1, decompress/1]).
-export([fetched/2, counter/0, counted/1]).

-include_lib("brod/include/brod.hrl").
-include_lib("kafka_protocol/include/kpro.hrl").

-define(LONG_MS, 60000).

as_admin(Port, Do) ->
    Config = #{sasl => {plain, <<"admin">>, <<"admin">>}, nolink => true, connect_timeout => ?LONG_MS},
    {ok, Connection} = kpro:connect_any([{"localhost", Port}], Config),
    try Do(Connection)
    after kpro:close_connection(Connection)
    end.

newest(Connection, Api) ->
    {ok, {_Oldest, Newest}} = kpro:get_api_vsn_range(Connection, Api),
    Newest.

ask(Connection, Request) ->
    {ok, #kpro_rsp{msg = Answer}} = kpro:request_sync(Connection, Request, infinity),
    Answer.

create_topic(Port, Topic, Partitions, Settings) ->
    as_admin(Port, fun(C) ->
        Wanted = #{name => Topic, num_partitions => Partitions, replication_factor => 1, assignments => [],
                   configs => [#{name => Name, value => Value} || {Name, Value} <- [{<<"retention.ms">>, <<"-1">>} | Settings]]},
        Request = kpro_req_lib:create_topics(newest(C, create_topics), [Wanted], #{timeout => ?LONG_MS}),
        [Created] = kpro:find(topics, ask(C, Request)),
        no_error = kpro:find(error_code, Created),
        nil
    end).

prepare(Port) ->
    as_admin(Port, fun(C) ->
        Creations = [
            #{resource_type => Type, resource_name => Prefix, resource_pattern_type => 4,
              principal => <<"User:reader">>, host => <<"*">>, operation => 3, permission_type => 3}
         || {Type, Prefix} <- [{2, <<"topic-">>}, {3, <<"group-">>}]
        ],
        Request = kpro:make_request(create_acls, 1, #{creations => Creations}),
        Created = kpro:find(creation_responses, ask(C, Request)),
        [no_error, no_error] = [kpro:find(error_code, One) || One <- Created],
        kpro:discover_coordinator(C, group, <<"any">>, infinity)
    end),
    nil.

delete_records(Port, Topic, Partition, Offset) ->
    as_admin(Port, fun(C) ->
        Request = kpro:make_request(delete_records, 1, #{
            topics => [#{topic => Topic, partitions => [#{partition => Partition, offset => Offset}]}],
            timeout => ?LONG_MS
        }),
        [Asked] = kpro:find(topics, ask(C, Request)),
        [Deleted] = kpro:find(partitions, Asked),
        no_error = kpro:find(error_code, Deleted),
        nil
    end).

produce(Port, Topic, Partition, Messages, Codec) ->
    as_admin(Port, fun(C) ->
        Batch = [#{ts => At, key => K, value => V, headers => H} || {written, At, K, H, V} <- Messages],
        Request = kpro_req_lib:produce(7, Topic, Partition, encode(Batch, Codec), #{}),
        [Answered] = kpro:find(responses, ask(C, Request)),
        [One] = kpro:find(partition_responses, Answered),
        no_error = kpro:find(error_code, One),
        kpro:find(base_offset, One)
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

with_zstd(Run) ->
    ok = kpro:provide_compression([{zstd, ?MODULE}]),
    try Run()
    after
        ok = kpro:provide_compression([{zstd, ezstd}])
    end.

compress(Data) -> iolist_to_binary(zstd:compress(Data)).

decompress(Data) -> iolist_to_binary(zstd:decompress(Data)).

commits(Port, Group, Topic, Wanted) ->
    as_admin(Port, fun(C) -> commits(C, Group, Topic, Wanted, 0, []) end).

commits(C, Group, Topic, Wanted, From, Before) ->
    {ok, {_End, Messages}} = brod:fetch(C, <<"__consumer_offsets">>, 0, From, #{max_wait_time => ?LONG_MS}),
    Commits = Before ++ [Commit || M <- Messages, Commit <- commit(M, Group, Topic)],
    case lists:sort(maps:to_list(maps:from_list(Commits))) of
        Wanted -> Commits;
        _ -> commits(C, Group, Topic, Wanted, lists:max([From | [M#kafka_message.offset + 1 || M <- Messages]]), Commits)
    end.

commit(#kafka_message{key = <<1:16, N:16, Group:N/binary, L:16, Topic:L/binary, Partition:32>>, value = <<_:16, Offset:64, _/binary>>}, Group, Topic) ->
    [{Partition, Offset}];
commit(_Message, _Group, _Topic) ->
    [].

members(Port, Group) ->
    as_admin(Port, fun(C) ->
        [Described] = kpro:find(groups, ask(C, kpro:make_request(describe_groups, 0, [{groups, [Group]}]))),
        no_error = kpro:find(error_code, Described),
        [kpro:find(member_id, Member) || Member <- kpro:find(members, Described)]
    end).

expel(Port, Group, Member) ->
    as_admin(Port, fun(C) ->
        Request = kpro:make_request(leave_group, 0, [{group_id, Group}, {member_id, Member}]),
        true = lists:member(kpro:find(error_code, ask(C, Request)), [no_error, unknown_member_id]),
        nil
    end).

said(Container, Lines) ->
    Since = string:trim(shell(<<"docker inspect --format '{{.State.StartedAt}}' ", Container/binary>>)),
    Port = open_port({spawn_executable, os:find_executable("docker")}, [
        {args, [<<"logs">>, <<"--follow">>, <<"--since">>, Since, Container]},
        {line, 10000}, binary, stderr_to_stdout
    ]),
    heard(Port, Lines).

heard(_Port, []) ->
    nil;
heard(Port, Lines) ->
    receive
        {Port, {data, {_, Said}}} ->
            heard(Port, [Line || Line <- Lines, binary:match(Said, Line) =:= nomatch])
    end.

shell(Command) ->
    unicode:characters_to_binary(os:cmd(binary_to_list(Command))).

unique() ->
    iolist_to_binary([os:getpid(), "-", integer_to_binary(erlang:unique_integer([positive]))]).

quiet() ->
    logger:set_primary_config(level, critical),
    nil.

atoms() -> erlang:system_info(atom_count).

names_since(Atoms) ->
    Since = [atom_to_binary(binary_to_term(<<131, $K, Atom:24>>)) || Atom <- lists:seq(Atoms, atoms() - 1)],
    [Name || Name <- Since, re:run(Name, "\\$[0-9]") =/= nomatch].

coordinator_of(Membership) ->
    [Coordinator] = [P || P <- linked(Membership), initial(P) =:= {brod_group_coordinator, init, 1}],
    Coordinator.

readers_of(Membership) ->
    [P || P <- linked(Membership), lists:any(fun is_fetcher/1, linked(P))].

fetcher_of(Reader) ->
    [Fetcher] = [P || P <- linked(Reader), is_fetcher(P)],
    Fetcher.

connections_below(Membership) ->
    Connected = [coordinator_of(Membership) | [fetcher_of(R) || R <- readers_of(Membership)]],
    [C || P <- Connected, C <- linked(P), initial(C) =:= {kpro_connection, init, 4}].

linked(Pid) ->
    case process_info(Pid, links) of
        {links, Links} -> [P || P <- Links, is_pid(P)];
        undefined -> []
    end.

is_fetcher(Pid) ->
    initial(Pid) =:= {prague_fetcher, run, 6}.

initial(Pid) ->
    case process_info(Pid, dictionary) of
        {dictionary, D} -> proplists:get_value('$initial_call', D);
        undefined -> undefined
    end.

state(Pid) -> sys:get_state(Pid, infinity).

commit(Membership) ->
    lists:foreach(fun state/1, readers_of(Membership) ++ [Membership]),
    ok = brod_group_coordinator:commit_offsets(coordinator_of(Membership)),
    nil.

suspend(Pid) ->
    true = erlang:suspend_process(Pid),
    nil.

watch(Watcher) ->
    1 = erlang:trace(self(), true, [send, {tracer, Watcher}]),
    nil.

fetches() ->
    fetches(erlang:trace_delivered(all)).

fetches(Delivered) ->
    receive
        {trace, _Reader, send, {fetch, {some, Offset}}, _Fetcher} -> [Offset | fetches(Delivered)];
        {trace_delivered, all, Delivered} -> []
    end.

fetched(Sends, Again) ->
    Server = spawn_link(fun() -> serve(Sends) end),
    After = fun(500, Ring) -> Ring() end,
    Fetched =
        case prague_fetcher:fetch_from({Server, <<"trains">>, 0, After}, 5, 1000, Again) of
            {fetched, Next, Messages} ->
                {ok, {Next, [{Offset, Body} || {message, <<"trains">>, 0, Offset, {some, _At}, <<"k">>, [], Body} <- Messages]}};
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
sent(part) ->
    binary:part(sent(message), 0, 30);
sent(transaction_end) ->
    batch(16#20, #{key => <<0:16, 0:16>>, value => <<0:16, 0:32>>, headers => []}).

batch(Attributes, Message) ->
    {Size, Encoded} = kpro_batch:encode(2, [Message], no_compression),
    <<0:64, Length:32, Epoch:32, 2:8, _Crc:32, 0:16, Rest/binary>> = iolist_to_binary(Encoded),
    Size = Length + 12,
    Body = <<Attributes:16, Rest/binary>>,
    <<5:64, Length:32, Epoch:32, 2:8, (crc32cer:nif(Body)):32, Body/binary>>.

counter() -> atomics:new(1, []).

counted(Counter) -> atomics:add_get(Counter, 1, 1).
