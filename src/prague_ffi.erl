-module(prague_ffi).
-behaviour(brod_group_member).

-export([derived/2, coerce/1]).
-export([connection/3, check/3, start_client/2, ended/1]).
-export([start_coordinator/4, ack/5, answer/1, leave/2]).
-export([stop/2]).
-export([message/3, topic/2, not_led/2, lost/1, unreadable/2]).
-export([auth/7]).
-export([assignments_received/4, assignments_revoked/1, get_committed_offsets/2]).

-include_lib("brod/include/brod.hrl").
-include_lib("kafka_protocol/include/kpro.hrl").

-define(CONNECT_MS, 10000).
-define(REQUEST_MS, 10000).

coerce(Term) ->
    Term.

derived(Name, Suffix) ->
    binary_to_atom(<<(atom_to_binary(Name))/binary, Suffix/binary>>).

connection(Servers, Login, Security) ->
    Endpoints = [{binary_to_list(Host), Port} || {server, Host, Port} <- Servers],
    Config = [
        {connect_timeout, ?CONNECT_MS},
        {request_timeout, 90000},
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
            authorities(Trust),
            {verify, verify_peer},
            {depth, 10},
            {customize_hostname_check, [
                {match_fun, public_key:pkix_verify_hostname_match_fun(https)}
            ]}
        ]}
    ].

authorities({certificate_file, Path}) ->
    {cacertfile, binary_to_list(Path)};
authorities(system_certificates) ->
    Files = [
        "/etc/ssl/cert.pem",
        "/etc/ssl/certs/ca-certificates.crt",
        "/etc/pki/tls/certs/ca-bundle.crt",
        "/etc/ssl/ca-bundle.pem"
    ],
    {cacertfile, hd(lists:filter(fun filelib:is_regular/1, Files) ++ Files)}.

auth(Host, Socket, Version, Transport, ClientName, Timeout, Login) ->
    {Username, Password} = Login(),
    Plain = {plain, Username, Password},
    kpro_sasl:auth(Host, Socket, Transport, ClientName, Timeout, Plain, Version).

check({Endpoints, Config}, Group, Topics) ->
    started(),
    case kpro:connect_any(Endpoints, Config) of
        {error, Reasons} ->
            {error, unreached(Reasons)};
        {ok, Connection} ->
            try
                case topics(Connection, Topics) of
                    {ok, nil} -> coordinator(Connection, Group);
                    {error, Trouble} -> {error, Trouble}
                end
            after
                kpro:close_connection(Connection)
            end
    end.

topics(Connection, Topics) ->
    maybe
        {ok, {Oldest, Newest}} ?= kpro:get_api_vsn_range(Connection, metadata),
        true ?= Oldest =< Newest,
        Request = kpro_req_lib:metadata(Newest, Topics),
        {ok, #kpro_rsp{msg = Metadata}} ?= kpro:request_sync(Connection, Request, ?REQUEST_MS),
        there(kpro:find(topics, Metadata))
    else
        {error, Reason} -> {error, lost(Reason)};
        false -> {error, {refused, <<"unsupported_version">>}}
    end.

there([]) ->
    {ok, nil};
there([Topic | Topics]) ->
    case kpro:find(error_code, Topic) of
        no_error -> there(Topics);
        Code -> {error, topic(kpro:find(name, Topic), Code)}
    end.

coordinator(Connection, Group) ->
    case kpro:discover_coordinator(Connection, group, Group, ?REQUEST_MS) of
        {ok, {Host, Port}} when Host =/= <<>>, is_integer(Port) ->
            {ok, nil};
        {error, [{error_code, group_authorization_failed} | Said]} when is_list(Said) ->
            {error, {group_forbidden, Group}};
        {error, [{error_code, Code} | Said]} when is_list(Said) ->
            {error, {refused, code(Code)}};
        {error, group_authorization_failed} ->
            {error, {group_forbidden, Group}};
        {error, Code} when is_atom(Code) ->
            {error, {refused, code(Code)}};
        {error, Reason} ->
            {error, lost(Reason)}
    end.

topic(Name, unknown_topic_or_partition) -> {no_such_topic, Name};
topic(Name, topic_authorization_failed) -> {topic_forbidden, Name};
topic(Name, Code) when is_binary(Name) -> {refused, code(Code)}.

code(Code) when is_atom(Code) -> atom_to_binary(Code);
code(Code) -> text("~0P", [Code, 8]).

unreached(Reasons) when is_list(Reasons) ->
    Refusals = [Said || {{Host, Port}, {{sasl_auth_error, Said}, Stack}} <- Reasons, is_list(Host), is_integer(Port), is_list(Stack)],
    case Refusals of
        [Said | More] when is_list(More) ->
            {login_refused, said(Said)};
        [] ->
            {unreachable, [{{server, list_to_binary(Host), Port}, why(Reason)} || {{Host, Port}, Reason} <- Reasons]}
    end;
unreached(Reason) ->
    lost(Reason).

said(Said) when is_binary(Said) -> Said;
said(Said) -> text("~0P", [Said, 8]).

why({Reason, Stack}) when is_list(Stack) -> why(Reason);
why({failed_to_upgrade_to_ssl, {tls_alert, {Alert, Text}}}) when is_list(Text) -> text("TLS ~ts", [Alert]);
why({failed_to_upgrade_to_ssl, Reason}) -> text("TLS ~0P", [Reason, 8]);
why(Reason) when is_atom(Reason) -> atom_to_binary(Reason);
why({Request, Reason}) when is_tuple(Request), is_atom(Reason) -> atom_to_binary(Reason);
why(Reason) -> text("~0P", [Reason, 8]).

lost(Reason) -> {lost, why(Reason)}.

text(Format, Arguments) ->
    unicode:characters_to_binary(io_lib:format(Format, Arguments)).

started() ->
    {ok, Started} = application:ensure_all_started(brod),
    {started, Started}.

start_client(Name, {Endpoints, Config}) ->
    started(),
    result(brod_client:start_link(Endpoints, Name, Config)).

result({ok, Pid}) -> {ok, Pid};
result({error, Reason}) -> {error, text("~0P", [Reason, 8])}.

ended({abnormal, [{{Host, Port}, Reason} | More]}) when is_integer(Port) ->
    unreached([{{Host, Port}, Reason} | More]);
ended({abnormal, {shutdown, Reason}}) ->
    {lost, kind(Reason)};
ended({abnormal, {Reason, Stack}}) when is_list(Stack) ->
    {lost, kind(Reason)};
ended({abnormal, Reason}) ->
    {lost, kind(Reason)};
ended(Reason) when is_atom(Reason) ->
    {lost, atom_to_binary(Reason)}.

start_coordinator(Client, Group, Topics, SessionMs) ->
    Seconds = max(SessionMs div 1000, 1),
    Often = max(Seconds div 9, 1),
    result(
        brod_group_coordinator:start_link(
            Client,
            Group,
            Topics,
            [
                {session_timeout_seconds, Seconds},
                {rebalance_timeout_seconds, min(30, Seconds)},
                {heartbeat_rate_seconds, Often},
                {offset_commit_interval_seconds, 1},
                {rejoin_delay_seconds, Often},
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

assignments_received(Member, Id, Generation, Assignments) when is_binary(Id) ->
    Member ! {kafka_assigned, self(), Generation, [assignment(A) || A <- Assignments]},
    ok.

assignment(#brod_received_assignment{topic = Topic, partition = Partition, begin_offset = Begin}) ->
    {partition, Topic, Partition, offset(Begin)}.

offset(Offset) when is_integer(Offset), Offset >= 0 -> {some, Offset};
offset(Offset) when is_atom(Offset); is_tuple(Offset); is_integer(Offset) -> none.

assignments_revoked(Member) ->
    Reference = monitor(process, Member),
    Member ! {kafka_revoked, self(), {self(), Reference}},
    receive
        {Reference, ok} ->
            demonitor(Reference, [flush]),
            ok;
        {'DOWN', Reference, process, Member, Reason} ->
            exit({shutdown, {member_down, Reason}})
    end.

answer({Coordinator, Reference}) ->
    Coordinator ! {Reference, ok},
    nil.

get_committed_offsets(Member, Partitions) when is_pid(Member), is_list(Partitions) ->
    {ok, []}.

leave(Coordinator, Ms) ->
    Reference = monitor(process, Coordinator),
    unlink(Coordinator),
    exit(Coordinator, shutdown),
    Timer = erlang:send_after(Ms, self(), {kafka_waited, Reference}),
    Left = leaving(Coordinator, Reference),
    case erlang:cancel_timer(Timer) of
        false ->
            receive
                {kafka_waited, Reference} -> Left
            after 0 -> Left
            end;
        Ahead when is_integer(Ahead) ->
            Left
    end.

leaving(Coordinator, Reference) ->
    receive
        {'DOWN', Reference, process, Coordinator, Reason} ->
            Reason =:= shutdown;
        {kafka_revoked, Coordinator, From} ->
            answer(From),
            leaving(Coordinator, Reference);
        {kafka_waited, Reference} ->
            exit(Coordinator, kill),
            receive
                {'DOWN', Reference, process, Coordinator, Reason} -> Reason =:= shutdown
            end
    end.

message(Topic, Partition, #kafka_message{offset = Offset, key = Key, value = Value, ts = At, headers = Headers}) ->
    {message, Topic, Partition, Offset, at(At), Key, Headers, Value}.

at(At) when is_integer(At), At >= 0 -> {some, At};
at(At) when is_integer(At); is_atom(At) -> none.

not_led(Topic, Code) when is_atom(Code) -> topic(Topic, Code);
not_led(Topic, Reasons) when is_list(Reasons), is_binary(Topic) -> unreached(Reasons);
not_led(Topic, Reason) when is_binary(Topic) -> lost(Reason).

unreadable(Reason, Stack) ->
    case [element(1, Frame) || Frame <- Stack, is_tuple(Frame)] of
        [] -> {unreadable, kind(Reason)};
        [Module | Outer] when is_list(Outer) -> {unreadable, text("~ts in ~ts", [kind(Reason), Module])}
    end.

kind(Reason) when is_atom(Reason) -> atom_to_binary(Reason);
kind(Reason) when is_tuple(Reason), is_atom(element(1, Reason)) -> atom_to_binary(element(1, Reason));
kind(Reason) when is_tuple(Reason); is_list(Reason); is_binary(Reason); is_map(Reason); is_number(Reason) ->
    <<"a crash">>.

stop(Pid, Ms) ->
    Reference = monitor(process, Pid),
    unlink(Pid),
    exit(Pid, shutdown),
    receive
        {'DOWN', Reference, process, Pid, Reason} -> gone(Reason)
    after Ms ->
        exit(Pid, kill),
        receive
            {'DOWN', Reference, process, Pid, Reason} -> gone(Reason)
        end
    end.

gone(Reason) when Reason =/= nil -> nil.
