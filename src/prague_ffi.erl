-module(prague_ffi).
-behaviour(brod_group_member).

-export([tell/2, derived/2, exit_as/1]).
-export([connection/3, check/3, start_client/2, ended/1]).
-export([start_coordinator/4, ack/5, let_go/1]).
-export([new_in_hand/0, put_in_hand/2, count_in_hand/1]).
-export([leave/2, stop/2]).
-export([message/3, topic_problem/2, leader_problem/2, lost/1, unreadable/2]).
-export([auth/7]).
-export([assignments_received/4, assignments_revoked/1, get_committed_offsets/2]).

-include_lib("brod/include/brod.hrl").
-include_lib("kafka_protocol/include/kpro.hrl").

-define(CONNECT_MS, 10000).
-define(REQUEST_MS, 10000).
-define(SILENT_MS, 90000).

tell(Name, Signal) ->
    case whereis(Name) of
        undefined ->
            nil;
        Pid ->
            Pid ! {Name, Signal},
            nil
    end.

derived(Name, Suffix) ->
    binary_to_atom(<<(atom_to_binary(Name))/binary, Suffix/binary>>).

%% What's linked to a process goes with it, but not when it ends normally.
exit_as(normal) -> exit(shutdown);
exit_as(killed) -> exit(killed);
exit_as({abnormal, Reason}) -> exit(Reason).

connection(Servers, Login, Security) ->
    Endpoints = [{binary_to_list(Host), Port} || {server, Host, Port} <- Servers],
    Config = [
        {connect_timeout, ?CONNECT_MS},
        {request_timeout, ?SILENT_MS},
        {extra_sock_opts, [{keepalive, true}]}
    ],
    {Endpoints, login(Login) ++ security(Security) ++ Config}.

login(none) -> [];
login({some, Login}) -> [{sasl, {callback, ?MODULE, Login}}].

security(unencrypted) ->
    [];
security({tls, Trust}) ->
    [
        {ssl, [
            {cacertfile, authorities(Trust)},
            {verify, verify_peer},
            {depth, 10},
            {customize_hostname_check, [
                {match_fun, public_key:pkix_verify_hostname_match_fun(https)}
            ]}
        ]}
    ].

%% A file, and not `public_key:cacerts_get()`, as a process that crashes logs its options.
authorities({certificate_file, Path}) ->
    binary_to_list(Path);
authorities(system_certificates) ->
    [Usual | _] = Files = [
        "/etc/ssl/cert.pem",
        "/etc/ssl/certs/ca-certificates.crt",
        "/etc/pki/tls/certs/ca-bundle.crt",
        "/etc/ssl/ca-bundle.pem"
    ],
    case lists:search(fun filelib:is_regular/1, Files) of
        {value, File} -> File;
        false -> Usual
    end.

auth(Host, Socket, Version, Transport, ClientName, Timeout, Login) ->
    {Username, Password} = Login(),
    Plain = {plain, Username, Password},
    kpro_sasl:auth(Host, Socket, Transport, ClientName, Timeout, Plain, Version).

check({Endpoints, Config}, Group, Topics) ->
    case kpro:connect_any(Endpoints, Config) of
        {error, Reasons} ->
            {error, unreachable(Reasons)};
        {ok, Connection} ->
            try
                maybe
                    {ok, nil} ?= check_topics(Connection, Topics),
                    check_group(Connection, Group)
                end
            after
                kpro:close_connection(Connection)
            end
    end.

check_topics(Connection, Topics) ->
    maybe
        {ok, {_Oldest, Newest}} ?= kpro:get_api_vsn_range(Connection, metadata),
        Request = kpro_req_lib:metadata(Newest, Topics),
        {ok, #kpro_rsp{msg = Metadata}} ?= kpro:request_sync(Connection, Request, ?REQUEST_MS),
        Codes = [{kpro:find(name, T), kpro:find(error_code, T)} || T <- kpro:find(topics, Metadata)],
        case [topic_problem(Name, Code) || {Name, Code} <- Codes, Code =/= no_error] of
            [] -> {ok, nil};
            [Problem | _] -> {error, Problem}
        end
    else
        {error, Reason} -> {error, lost(Reason)}
    end.

check_group(Connection, Group) ->
    case kpro:discover_coordinator(Connection, group, Group, ?REQUEST_MS) of
        {ok, _} -> {ok, nil};
        {error, [{error_code, Code} | _]} -> {error, group_problem(Group, Code)};
        {error, Code} when is_atom(Code) -> {error, group_problem(Group, Code)};
        {error, Reason} -> {error, lost(Reason)}
    end.

group_problem(Group, group_authorization_failed) -> {group_forbidden, Group};
group_problem(_Group, Code) -> {refused, text(Code)}.

topic_problem(Topic, unknown_topic_or_partition) -> {no_such_topic, Topic};
topic_problem(Topic, topic_authorization_failed) -> {topic_forbidden, Topic};
topic_problem(_Topic, Code) -> {refused, text(Code)}.

leader_problem(Topic, Code) when is_atom(Code) -> topic_problem(Topic, Code);
leader_problem(_Topic, Reason) -> unreachable(Reason).

unreachable(Reasons) when is_list(Reasons) ->
    case [Said || {_Server, {{sasl_auth_error, Said}, _Stack}} <- Reasons] of
        [Said | _] ->
            {login_refused, text(Said)};
        [] ->
            {unreachable, [{{server, list_to_binary(Host), Port}, reason(Reason)} || {{Host, Port}, Reason} <- Reasons]}
    end;
unreachable(Reason) ->
    lost(Reason).

lost(Reason) -> {lost, reason(Reason)}.

reason({Reason, Stack}) when is_list(Stack) -> reason(Reason);
reason({failed_to_upgrade_to_ssl, {tls_alert, {Alert, _Text}}}) -> <<"TLS ", (text(Alert))/binary>>;
reason({failed_to_upgrade_to_ssl, Reason}) -> <<"TLS ", (text(Reason))/binary>>;
reason({Request, Reason}) when is_tuple(Request), is_atom(Reason) -> text(Reason);
reason(Reason) -> text(Reason).

text(Text) when is_binary(Text) -> Text;
text(Atom) when is_atom(Atom) -> atom_to_binary(Atom);
text(Term) -> unicode:characters_to_binary(io_lib:format("~0P", [Term, 8])).

start_client(Name, {Endpoints, Config}) ->
    started(brod_client:start_link(Endpoints, Name, Config)).

started({ok, Pid}) -> {ok, Pid};
started({error, Reason}) -> {error, text(Reason)}.

ended({abnormal, [{{_Host, Port}, _Reason} | _] = Reasons}) when is_integer(Port) ->
    unreachable(Reasons);
ended({abnormal, {shutdown, Reason}}) ->
    {lost, reason_kind(Reason)};
ended({abnormal, {Reason, Stack}}) when is_list(Stack) ->
    {lost, reason_kind(Reason)};
ended({abnormal, Reason}) ->
    {lost, reason_kind(Reason)};
ended(Reason) ->
    {lost, atom_to_binary(Reason)}.

start_coordinator(Client, Group, Topics, SessionMs) ->
    Session = max(SessionMs div 1000, 1),
    Heartbeat = max(Session div 9, 1),
    started(
        brod_group_coordinator:start_link(
            Client,
            Group,
            Topics,
            [
                {session_timeout_seconds, Session},
                {rebalance_timeout_seconds, min(30, Session)},
                {heartbeat_rate_seconds, Heartbeat},
                {offset_commit_interval_seconds, 1},
                {rejoin_delay_seconds, Heartbeat},
                {max_rejoin_attempts, 1000000},
                {group_instance_id, null}
            ],
            ?MODULE,
            self()
        )
    ).

ack(Coordinator, Generation, Topic, Partition, Offset) ->
    ok = brod_group_coordinator:ack(Coordinator, Generation, Topic, Partition, Offset),
    nil.

assignments_received(Member, _MemberId, Generation, Assignments) ->
    Member ! {coordinator_said, self(), {given, Generation, [partition(A) || A <- Assignments]}},
    ok.

partition(#brod_received_assignment{topic = Topic, partition = Partition, begin_offset = From}) ->
    {partition, Topic, Partition, option(From)}.

assignments_revoked(Member) ->
    Reference = monitor(process, Member),
    Member ! {coordinator_said, self(), {taken, {self(), Reference}}},
    receive
        {Reference, let_go} ->
            demonitor(Reference, [flush]),
            ok;
        {'DOWN', Reference, process, Member, Reason} ->
            exit({shutdown, {member_down, Reason}})
    end.

let_go({Coordinator, Reference}) ->
    Coordinator ! {Reference, let_go},
    nil.

get_committed_offsets(_Member, _Partitions) ->
    {ok, []}.

new_in_hand() ->
    atomics:new(1, []).

put_in_hand(InHand, Messages) ->
    ok = atomics:put(InHand, 1, Messages),
    nil.

count_in_hand(InHand) ->
    atomics:get(InHand, 1).

message(Topic, Partition, #kafka_message{offset = Offset, key = Key, value = Value, ts = At, headers = Headers}) ->
    {message, Topic, Partition, Offset, option(At), Key, Headers, Value}.

option(Number) when is_integer(Number), Number >= 0 -> {some, Number};
option(_) -> none.

unreadable(Reason, [{Module, _Function, _Arity, _Where} | _]) ->
    {unreadable, <<(reason_kind(Reason))/binary, " in ", (text(Module))/binary>>};
unreadable(Reason, _Stack) ->
    {unreadable, reason_kind(Reason)}.

reason_kind(Reason) when is_atom(Reason) -> atom_to_binary(Reason);
reason_kind(Reason) when is_atom(element(1, Reason)) -> atom_to_binary(element(1, Reason));
reason_kind(_Reason) -> <<"a crash">>.

leave(Coordinator, Ms) ->
    stopped(Coordinator, Ms) =:= shutdown.

stop(Pid, Ms) ->
    stopped(Pid, Ms),
    nil.

stopped(Pid, Ms) ->
    Reference = monitor(process, Pid),
    unlink(Pid),
    exit(Pid, shutdown),
    stopped(Pid, Reference, erlang:monotonic_time(millisecond) + Ms).

stopped(Pid, Reference, Deadline) ->
    receive
        {'DOWN', Reference, process, Pid, Reason} ->
            Reason;
        %% It doesn't stop before its partitions are let go.
        {coordinator_said, Pid, {taken, From}} ->
            let_go(From),
            stopped(Pid, Reference, Deadline)
    after max(0, Deadline - erlang:monotonic_time(millisecond)) ->
        exit(Pid, kill),
        receive
            {'DOWN', Reference, process, Pid, Reason} -> Reason
        end
    end.
