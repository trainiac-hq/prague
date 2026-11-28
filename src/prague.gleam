//// Reads Kafka topics as a member of a consumer group.
////
//// A group has a place in each partition, which moves on past a message once that
//// one is done and all those before it are. So no message is lost, and one can come
//// twice: what isn't done comes again after a crash or a lost connection, and when
//// the group shares its partitions out again.

import exception
import gleam/bit_array
import gleam/bool
import gleam/dict.{type Dict}
import gleam/dynamic.{type Dynamic}
import gleam/erlang/atom
import gleam/erlang/process.{type Name, type Pid, type Subject}
import gleam/erlang/reference.{type Reference}
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/otp/static_supervisor as supervisor
import gleam/otp/supervision
import gleam/result
import gleam/string
import prague/internal/ledger.{type Ledger}

/// A consumer and its settings. `consumer` makes one, and `supervised` runs it.
pub opaque type Consumer {
  Consumer(
    name: Name(Signal),
    servers: List(Server),
    login: Option(fn() -> #(String, String)),
    group: String,
    topics: List(String),
    on_message: fn(Message) -> Next,
    on_event: fn(Event) -> Nil,
    backlog: Int,
    security: Security,
    retry_first_ms: Int,
    retry_longest_ms: Int,
    session_ms: Int,
  )
}

/// Describe a consumer.
///
/// Make its `name` once, when your program starts. Each call of `process.new_name`
/// makes an atom, which is never freed.
///
/// Any of its `servers` will do, because they say where the others are.
///
/// `on_message` is called with a partition's messages one at a time and in order,
/// and with those of different partitions at the same time.
///
/// `on_event` is called by whichever of the consumer's processes has the news. Have
/// it do little.
pub fn consumer(
  name name: Name(Signal),
  servers servers: List(Server),
  login login: Login,
  group group: String,
  topics topics: List(String),
  on_message on_message: fn(Message) -> Next,
  on_event on_event: fn(Event) -> Nil,
) -> Consumer {
  Consumer(
    name:,
    servers:,
    // A function, so that printing a consumer doesn't print its password.
    login: case login {
      Anonymous -> None
      Plain(username:, password:) -> Some(fn() { #(username, password) })
    },
    group:,
    topics:,
    on_message:,
    on_event:,
    backlog: 8_000_000,
    security: Tls(SystemCertificates),
    retry_first_ms: 1000,
    retry_longest_ms: 60_000,
    session_ms: 45_000,
  )
}

/// Where a server listens.
pub type Server {
  Server(host: String, port: Int)
}

/// Who the servers are told it is.
pub type Login {
  /// It doesn't log in.
  Anonymous
  /// It logs in with SASL PLAIN.
  Plain(username: String, password: String)
}

/// Set how many bytes of a partition's messages may wait to be done before no more of
/// them is read. It's 8 MB unless you say.
pub fn backlog(consumer: Consumer, bytes bytes: Int) -> Consumer {
  Consumer(..consumer, backlog: bytes)
}

/// Set whether what's sent is encrypted. It's `Tls(SystemCertificates)` unless you
/// say.
pub fn security(consumer: Consumer, security: Security) -> Consumer {
  Consumer(..consumer, security:)
}

/// Whether what's sent is encrypted.
pub type Security {
  Tls(trust: Trust)
  /// Anyone on the way can read it, and the password.
  Unencrypted
}

/// Which certificates are accepted from servers, whose names are checked as well.
pub type Trust {
  /// They're signed by an authority that the system trusts.
  SystemCertificates
  /// They're signed by an authority in this PEM file.
  CertificateFile(path: String)
}

/// Set how long to wait before what failed is tried again. It's `first_ms`, and twice
/// as long each time after that, up to `longest_ms`. They're a second and a minute
/// unless you say.
pub fn reconnect(
  consumer: Consumer,
  first_ms first_ms: Int,
  longest_ms longest_ms: Int,
) -> Consumer {
  let first_ms = int.max(first_ms, 1)
  Consumer(
    ..consumer,
    retry_first_ms: first_ms,
    retry_longest_ms: int.max(longest_ms, first_ms),
  )
}

/// Set how long the group keeps the partitions of a consumer that has gone silent. It's
/// 45 seconds unless you say, and is counted in whole ones.
pub fn session_timeout(
  consumer: Consumer,
  milliseconds milliseconds: Int,
) -> Consumer {
  Consumer(..consumer, session_ms: milliseconds)
}

/// A message as Kafka has it.
pub type Message {
  Message(
    topic: String,
    partition: Int,
    /// Where it is in the partition.
    offset: Int,
    /// When it was written, in milliseconds since 1970.
    at_ms: Option(Int),
    /// Empty when it has none.
    key: BitArray,
    headers: List(#(String, BitArray)),
    body: BitArray,
  )
}

/// What `on_message` says of a message.
pub type Next {
  /// It's done.
  Done
  /// It isn't yet. Call `done` when it is.
  Later
}

/// Say that a message that was to be done `Later` is done. Messages can be done in any
/// order, and by any process. One whose partition has gone to another consumer comes
/// again there all the same.
pub fn done(name: Name(Signal), message: Message) -> Nil {
  tell(name, Finished(message.topic, message.partition, message.offset))
}

@external(erlang, "prague_ffi", "tell")
fn tell(name: Name(signal), signal: signal) -> Nil

/// News of a consumer.
pub type Event {
  /// The servers were reached, and let it in.
  Connected
  /// They weren't or didn't, or it has lost them. It tries again in this long.
  Disconnected(problem: Problem, retry_in_ms: Int)
  /// The group gave it these partitions.
  Assigned(partitions: List(Partition))
  /// It has let its partitions go. This many messages weren't done, and come again.
  Released(unfinished: Int)
  /// Nothing is read from a partition for this long.
  Interrupted(topic: String, partition: Int, problem: Problem, retry_in_ms: Int)
  /// The messages at the group's place in a partition aren't kept any more. It goes on
  /// from the oldest there is.
  Skipped(topic: String, partition: Int, place: Option(Int))
}

/// A partition, and the group's place in it if it has one.
pub type Partition {
  Partition(topic: String, number: Int, from: Option(Int))
}

/// What went wrong.
pub type Problem {
  /// None of the servers could be reached, each for its own reason.
  Unreachable(servers: List(#(Server, String)))
  /// The servers don't take the login, and say why.
  LoginRefused(said: String)
  /// There's no such topic, or the login may not know of it.
  NoSuchTopic(topic: String)
  /// The login may not read the topic.
  TopicForbidden(topic: String)
  /// The login may not be in the group.
  GroupForbidden(group: String)
  /// The servers refuse, with this error of Kafka's.
  Refused(code: String)
  /// What was read makes no sense. It's read again, and not passed over.
  Unreadable(why: String)
  /// `on_message` crashed. It's given the message again.
  HandlerCrashed(exception: exception.Exception)
  /// A connection ended, or a process that the consumer needs.
  Lost(why: String)
}

/// What became of a consumer that was stopped.
pub type Stopped {
  /// It left its group. This many messages weren't done, and come again.
  Left(unfinished: Int)
  /// It couldn't tell its group in time, which keeps its partitions for as long as
  /// `session_timeout` says.
  Abandoned(unfinished: Int)
  /// It crashed before it had stopped.
  Crashed(reason: process.ExitReason)
  /// No consumer has this name.
  NotRunning
}

/// A child for a supervisor of yours. It leaves its group when the supervisor stops it,
/// as it does with `stop`.
pub fn supervised(
  consumer: Consumer,
) -> supervision.ChildSpecification(supervisor.Supervisor) {
  supervisor.new(supervisor.RestForOne)
  |> supervisor.restart_tolerance(intensity: 5, period: 60)
  |> supervisor.add(supervision.worker(fn() { start_connection(consumer) }))
  |> supervisor.add(
    supervision.worker(fn() { start_membership(consumer) })
    |> supervision.timeout(
      ms: settle_ms + overdue_ms + leaving_ms + stopping_ms,
    ),
  )
  |> supervisor.supervised
}

/// Have the consumer with this name read no more, wait a few seconds for what's in hand
/// to be done, and leave its group. It stays stopped for as long as its supervisor runs.
pub fn stop(name: Name(Signal)) -> Stopped {
  let subject = process.named_subject(name)
  case process.subject_owner(subject) {
    Error(Nil) -> NotRunning
    Ok(owner) -> {
      let monitor = process.monitor(owner)
      let reply = process.new_subject()
      tell(name, Stop(reply))
      let stopped =
        process.new_selector()
        |> process.select(reply)
        |> process.select_specific_monitor(monitor, fn(down) {
          Crashed(down.reason)
        })
        |> process.selector_receive_forever
      process.demonitor_process(monitor)
      stopped
    }
  }
}

type Connection

@external(erlang, "prague_ffi", "connection")
fn connection(
  servers: List(Server),
  login: Option(fn() -> #(String, String)),
  security: Security,
) -> Connection

fn connection_of(consumer: Consumer) -> Connection {
  connection(consumer.servers, consumer.login, consumer.security)
}

@external(erlang, "prague_ffi", "check")
fn check(
  connection: Connection,
  group: String,
  topics: List(String),
) -> Result(Nil, Problem)

@external(erlang, "prague_ffi", "derived")
fn derived(name: Name(signal), suffix: String) -> Name(other)

fn client_name(consumer: Consumer) -> Name(Dynamic) {
  derived(consumer.name, "_client")
}

@external(erlang, "prague_ffi", "start_client")
fn start_client(
  name: Name(Dynamic),
  connection: Connection,
) -> Result(Pid, String)

@external(erlang, "prague_ffi", "ended")
fn ended(reason: process.ExitReason) -> Problem

@external(erlang, "prague_ffi", "start_coordinator")
fn start_coordinator(
  client: Name(Dynamic),
  group: String,
  topics: List(String),
  session_ms: Int,
) -> Result(Pid, String)

type Word {
  Given(generation: Int, partitions: List(Partition))
  Taken(from: From)
}

type From

@external(erlang, "gleam@function", "identity")
fn coordinators_signal(message: Dynamic) -> Signal

@external(erlang, "prague_ffi", "let_go")
fn let_go(from: From) -> Nil

@external(erlang, "prague_ffi", "ack")
fn ack(
  coordinator: Pid,
  generation: Int,
  topic: String,
  partition: Int,
  offset: Int,
) -> Nil

@external(erlang, "prague_ffi", "leave")
fn leave(coordinator: Pid, within_ms: Int) -> Bool

@external(erlang, "prague_fetcher", "start")
fn start_fetcher(
  connection: Connection,
  topic: String,
  partition: Int,
  bytes_at_once: Int,
  tell: fn(Answer) -> Nil,
) -> Pid

@external(erlang, "prague_fetcher", "fetch")
fn fetch(fetcher: Pid, from: Option(Int)) -> Nil

type Answer {
  Fetched(next: Int, messages: List(Message))
  Gone
  Failed(problem: Problem)
}

type InHand

@external(erlang, "prague_ffi", "new_in_hand")
fn new_in_hand() -> InHand

@external(erlang, "prague_ffi", "put_in_hand")
fn put_in_hand(in_hand: InHand, messages: Int) -> Nil

@external(erlang, "prague_ffi", "count_in_hand")
fn count_in_hand(in_hand: InHand) -> Int

@external(erlang, "prague_ffi", "stop")
fn stop_process(pid: Pid, within_ms: Int) -> Nil

@external(erlang, "prague_ffi", "exit_as")
fn end(reason: process.ExitReason) -> anything

const settle_ms = 5000

const leaving_ms = 3000

const stopping_ms = 2000

const overdue_ms = 1000

type Link {
  Link(
    consumer: Consumer,
    connection: Connection,
    self: Subject(LinkSignal),
    parent: Pid,
    checker: Option(Pid),
    client: Option(Pid),
    awaited: Bool,
    retry_ms: Int,
    retired: Bool,
  )
}

type LinkSignal {
  Connect
  Checked(Result(Nil, Problem))
  Awaiting
  Retire
  LinkExited(process.ExitMessage)
}

fn link_name(consumer: Consumer) -> Name(LinkSignal) {
  derived(consumer.name, "_connection")
}

fn start_connection(consumer: Consumer) -> actor.StartResult(Nil) {
  let parent = process.self()
  actor.new_with_initialiser(5000, fn(self) {
    process.trap_exits(True)
    process.send(self, Connect)
    actor.initialised(Link(
      consumer:,
      connection: connection_of(consumer),
      self:,
      parent:,
      checker: None,
      client: None,
      awaited: False,
      retry_ms: consumer.retry_first_ms,
      retired: False,
    ))
    |> actor.selecting(
      process.new_selector()
      |> process.select(self)
      |> process.select_trapped_exits(LinkExited),
    )
    |> actor.returning(Nil)
    |> Ok
  })
  |> actor.named(link_name(consumer))
  |> actor.on_message(fn(link, signal) {
    actor.continue(handle_link(link, signal))
  })
  |> actor.start
}

fn handle_link(link: Link, signal: LinkSignal) -> Link {
  case signal {
    Connect -> check_servers(link)
    Checked(checked) -> connect(Link(..link, checker: None), checked)
    Awaiting -> announce(Link(..link, awaited: True))
    Retire -> {
      stop_client(link)
      Link(..link, client: None, retired: True)
    }
    LinkExited(exit) -> link_exited(link, exit)
  }
}

fn check_servers(link: Link) -> Link {
  let checking = option.is_some(link.checker)
  use <- bool.guard(checking || link.retired, link)
  let self = link.self
  let connection = link.connection
  let consumer = link.consumer
  let checker =
    process.spawn(fn() {
      let checked = check(connection, consumer.group, consumer.topics)
      process.send(self, Checked(checked))
    })
  Link(..link, checker: Some(checker))
}

fn connect(link: Link, checked: Result(Nil, Problem)) -> Link {
  use <- bool.guard(link.retired, link)
  let started = {
    use Nil <- result.try(checked)
    start_client(client_name(link.consumer), link.connection)
    |> result.map_error(Lost)
  }
  case started {
    Error(problem) -> disconnected(link, problem)
    Ok(client) -> {
      link.consumer.on_event(Connected)
      let retry_ms = link.consumer.retry_first_ms
      announce(Link(..link, client: Some(client), retry_ms:))
    }
  }
}

fn announce(link: Link) -> Link {
  use <- bool.guard(!link.awaited || option.is_none(link.client), link)
  tell(link.consumer.name, Ready)
  Link(..link, awaited: False)
}

fn disconnected(link: Link, problem: Problem) -> Link {
  process.send_after(link.self, link.retry_ms, Connect)
  link.consumer.on_event(Disconnected(problem, retry_in_ms: link.retry_ms))
  Link(..link, retry_ms: doubled(link.retry_ms, link.consumer))
}

fn doubled(retry_ms: Int, consumer: Consumer) -> Int {
  int.min(retry_ms * 2, consumer.retry_longest_ms)
}

fn link_exited(link: Link, exit: process.ExitMessage) -> Link {
  use <- bool.lazy_guard(exit.pid == link.parent, fn() {
    stop_client(link)
    end(exit.reason)
  })
  use <- bool.lazy_guard(Some(exit.pid) == link.client, fn() {
    disconnected(Link(..link, client: None), ended(exit.reason))
  })
  let was_checking = Some(exit.pid) == link.checker
  use <- bool.guard(!was_checking || link.retired, link)
  disconnected(Link(..link, checker: None), ended(exit.reason))
}

fn stop_client(link: Link) -> Nil {
  case link.client {
    Some(client) -> stop_process(client, stopping_ms)
    None -> Nil
  }
}

type Membership {
  Membership(
    consumer: Consumer,
    connection: Connection,
    self: Subject(Signal),
    parent: Pid,
    coordinator: Option(Pid),
    generation: Int,
    readers: Dict(#(String, Int), Reader),
    settling: Option(Settling),
    retry_ms: Int,
    stopped: Bool,
  )
}

type Reader {
  Reader(pid: Pid, subject: Subject(ReaderSignal), in_hand: InHand)
}

type Settling {
  Settling(
    wait: Reference,
    unfinished: Int,
    askers: List(From),
    then: List(Then),
  )
}

type Then {
  Leave(reply: Subject(Stopped))
  End(reason: process.ExitReason)
}

/// What a consumer is sent.
pub opaque type Signal {
  Join
  Ready
  CoordinatorSaid(coordinator: Pid, word: Word)
  Finished(topic: String, partition: Int, offset: Int)
  MovedOn(topic: String, partition: Int, offset: Int)
  Settled(topic: String, partition: Int)
  Overdue(wait: Reference)
  Stop(reply: Subject(Stopped))
  Exited(process.ExitMessage)
}

fn start_membership(consumer: Consumer) -> actor.StartResult(Nil) {
  let parent = process.self()
  actor.new_with_initialiser(5000, fn(self) {
    process.trap_exits(True)
    process.send(self, Join)
    actor.initialised(Membership(
      consumer:,
      connection: connection_of(consumer),
      self:,
      parent:,
      coordinator: None,
      generation: 0,
      readers: dict.new(),
      settling: None,
      retry_ms: consumer.retry_first_ms,
      stopped: False,
    ))
    |> actor.selecting(
      process.new_selector()
      |> process.select(self)
      |> process.select_trapped_exits(Exited)
      |> process.select_record(
        atom.create("coordinator_said"),
        2,
        coordinators_signal,
      ),
    )
    |> actor.returning(Nil)
    |> Ok
  })
  |> actor.named(consumer.name)
  |> actor.on_message(fn(membership, signal) {
    actor.continue(handle(membership, signal))
  })
  |> actor.start
}

fn handle(membership: Membership, signal: Signal) -> Membership {
  case signal {
    Join -> {
      tell(link_name(membership.consumer), Awaiting)
      membership
    }
    Ready -> join(membership)
    CoordinatorSaid(coordinator:, word:) -> {
      let left = membership.coordinator != Some(coordinator)
      case word {
        Given(generation:, partitions:) -> {
          use <- bool.guard(left, membership)
          assigned(membership, generation, partitions)
        }
        Taken(from:) -> {
          use <- bool.lazy_guard(left, fn() {
            let_go(from)
            membership
          })
          settle(membership, askers: [from], then: [])
        }
      }
    }
    Finished(topic:, partition:, offset:) -> {
      case dict.get(membership.readers, #(topic, partition)) {
        Ok(reader) -> process.send(reader.subject, IsDone(offset))
        Error(Nil) -> Nil
      }
      membership
    }
    MovedOn(topic:, partition:, offset:) -> {
      let ours = dict.has_key(membership.readers, #(topic, partition))
      use <- bool.guard(!ours, membership)
      case membership.coordinator {
        Some(coordinator) ->
          ack(coordinator, membership.generation, topic, partition, offset)
        None -> Nil
      }
      membership
    }
    Settled(topic:, partition:) -> settled(membership, #(topic, partition))
    Overdue(wait:) -> overdue(membership, wait)
    Stop(reply:) -> settle(membership, askers: [], then: [Leave(reply)])
    Exited(exit) -> exited(membership, exit)
  }
}

fn join(membership: Membership) -> Membership {
  let joined = option.is_some(membership.coordinator)
  use <- bool.guard(membership.stopped || joined, membership)
  let consumer = membership.consumer
  case
    start_coordinator(
      client_name(consumer),
      consumer.group,
      consumer.topics,
      consumer.session_ms,
    )
  {
    Ok(coordinator) -> Membership(..membership, coordinator: Some(coordinator))
    Error(why) -> rejoin_later(membership, Lost(why))
  }
}

fn rejoin_later(membership: Membership, problem: Problem) -> Membership {
  use <- bool.guard(membership.stopped, membership)
  let retry_ms = membership.retry_ms
  process.send_after(membership.self, retry_ms, Join)
  membership.consumer.on_event(Disconnected(problem, retry_in_ms: retry_ms))
  Membership(..membership, retry_ms: doubled(retry_ms, membership.consumer))
}

fn assigned(
  membership: Membership,
  generation: Int,
  partitions: List(Partition),
) -> Membership {
  membership.consumer.on_event(Assigned(partitions))
  let readers =
    list.map(partitions, fn(partition) {
      let in_hand = new_in_hand()
      let assert Ok(started) = start_reader(membership, partition, in_hand)
        as "prague: a reader didn't start"
      #(
        #(partition.topic, partition.number),
        Reader(pid: started.pid, subject: started.data, in_hand:),
      )
    })
  Membership(
    ..membership,
    generation:,
    readers: dict.from_list(readers),
    retry_ms: membership.consumer.retry_first_ms,
  )
}

fn settle(
  membership: Membership,
  askers askers: List(From),
  then then: List(Then),
) -> Membership {
  let settling =
    option.lazy_unwrap(membership.settling, fn() { close_readers(membership) })
  let settling =
    Settling(
      ..settling,
      askers: list.append(settling.askers, askers),
      then: list.append(settling.then, then),
    )
  let membership = Membership(..membership, settling: Some(settling))
  case dict.is_empty(membership.readers) {
    True -> finish(membership, settling)
    False -> membership
  }
}

fn close_readers(membership: Membership) -> Settling {
  let settling = new_settling()
  list.each(dict.values(membership.readers), fn(reader) {
    process.send(reader.subject, Close)
  })
  process.send_after(
    membership.self,
    settle_ms + overdue_ms,
    Overdue(settling.wait),
  )
  settling
}

fn new_settling() -> Settling {
  Settling(wait: reference.new(), unfinished: 0, askers: [], then: [])
}

fn settled(membership: Membership, partition: #(String, Int)) -> Membership {
  let settled = {
    use settling <- result.try(option.to_result(membership.settling, Nil))
    use reader <- result.map(dict.get(membership.readers, partition))
    let readers = dict.delete(membership.readers, partition)
    let unfinished = settling.unfinished + count_in_hand(reader.in_hand)
    let settling = Settling(..settling, unfinished:)
    let membership =
      Membership(..membership, readers:, settling: Some(settling))
    case dict.is_empty(readers) {
      True -> released(membership, settling)
      False -> membership
    }
  }
  result.unwrap(settled, membership)
}

fn overdue(membership: Membership, wait: Reference) -> Membership {
  case membership.settling {
    None -> membership
    Some(settling) -> {
      use <- bool.guard(settling.wait != wait, membership)
      release(membership, settling, within_ms: 0)
    }
  }
}

fn release(
  membership: Membership,
  settling: Settling,
  within_ms within_ms: Int,
) -> Membership {
  let unfinished =
    list.fold(
      dict.values(membership.readers),
      settling.unfinished,
      fn(sum, reader) {
        stop_process(reader.pid, within_ms)
        sum + count_in_hand(reader.in_hand)
      },
    )
  Membership(..membership, readers: dict.new())
  |> released(Settling(..settling, unfinished:))
}

fn released(membership: Membership, settling: Settling) -> Membership {
  membership.consumer.on_event(Released(settling.unfinished))
  finish(membership, settling)
}

fn finish(membership: Membership, settling: Settling) -> Membership {
  list.each(settling.askers, let_go)
  let membership = Membership(..membership, settling: None)
  use <- bool.guard(list.is_empty(settling.then), membership)
  let stopped = leave_group(membership, settling.unfinished)
  list.each(settling.then, fn(then) {
    case then {
      Leave(reply:) -> process.send(reply, stopped)
      End(reason:) -> end(reason)
    }
  })
  tell(link_name(membership.consumer), Retire)
  Membership(..membership, coordinator: None, stopped: True)
}

fn leave_group(membership: Membership, unfinished: Int) -> Stopped {
  case membership.coordinator {
    None -> Left(unfinished)
    Some(coordinator) ->
      case leave(coordinator, leaving_ms) {
        True -> Left(unfinished)
        False -> Abandoned(unfinished)
      }
  }
}

fn exited(membership: Membership, exit: process.ExitMessage) -> Membership {
  use <- bool.lazy_guard(exit.pid == membership.parent, fn() {
    settle(membership, askers: [], then: [End(exit.reason)])
  })
  use <- bool.lazy_guard(Some(exit.pid) == membership.coordinator, fn() {
    coordinator_ended(membership, ended(exit.reason))
  })
  let crashed =
    list.any(dict.values(membership.readers), fn(reader) {
      reader.pid == exit.pid
    })
  use <- bool.lazy_guard(crashed, fn() { end(exit.reason) })
  membership
}

fn coordinator_ended(membership: Membership, problem: Problem) -> Membership {
  let membership = Membership(..membership, coordinator: None)
  case dict.is_empty(membership.readers) {
    True -> membership
    False ->
      option.lazy_unwrap(membership.settling, new_settling)
      |> release(membership, _, within_ms: stopping_ms)
  }
  |> rejoin_later(problem)
}

type Reading {
  Reading(
    consumer: Consumer,
    connection: Connection,
    topic: String,
    partition: Int,
    membership: Subject(Signal),
    self: Subject(ReaderSignal),
    parent: Pid,
    fetcher: Option(Pid),
    ahead: Option(Int),
    asked: Bool,
    next: Option(Int),
    queue: List(Message),
    queued: Int,
    ledger: Ledger,
    in_hand: InHand,
    retry_ms: Int,
    closing: Bool,
    late: Bool,
  )
}

type ReaderSignal {
  Begin
  Answered(by: Pid, answer: Answer)
  Work
  IsDone(offset: Int)
  Close
  TooLate
  ReaderExited(process.ExitMessage)
}

fn start_reader(
  membership: Membership,
  partition: Partition,
  in_hand: InHand,
) -> actor.StartResult(Subject(ReaderSignal)) {
  let parent = process.self()
  actor.new_with_initialiser(5000, fn(self) {
    process.trap_exits(True)
    process.send(self, Begin)
    actor.initialised(Reading(
      consumer: membership.consumer,
      connection: membership.connection,
      topic: partition.topic,
      partition: partition.number,
      membership: membership.self,
      self:,
      parent:,
      fetcher: None,
      ahead: None,
      asked: False,
      next: partition.from,
      queue: [],
      queued: 0,
      ledger: ledger.new(),
      in_hand:,
      retry_ms: membership.consumer.retry_first_ms,
      closing: False,
      late: False,
    ))
    |> actor.selecting(
      process.new_selector()
      |> process.select(self)
      |> process.select_trapped_exits(ReaderExited),
    )
    |> actor.returning(self)
    |> Ok
  })
  |> actor.on_message(handle_reader)
  |> actor.start
}

fn handle_reader(
  reading: Reading,
  signal: ReaderSignal,
) -> actor.Next(Reading, ReaderSignal) {
  let reading = read(reading, signal) |> fetch_more
  let unfinished = ledger.unfinished(reading.ledger)
  put_in_hand(reading.in_hand, unfinished)
  let settled = reading.closing && { reading.late || unfinished == 0 }
  use <- bool.guard(!settled, actor.continue(reading))
  process.send(reading.membership, Settled(reading.topic, reading.partition))
  actor.stop()
}

fn read(reading: Reading, signal: ReaderSignal) -> Reading {
  case signal {
    Begin -> begin(reading)
    Answered(by:, answer:) -> answered(reading, by, answer)
    Work -> work(reading)
    IsDone(offset:) -> is_done(reading, offset)
    Close -> {
      process.send_after(reading.self, settle_ms, TooLate)
      Reading(..stop_fetching(reading), closing: True)
    }
    TooLate -> Reading(..reading, late: True)
    ReaderExited(exit) -> reader_exited(reading, exit)
  }
}

fn begin(reading: Reading) -> Reading {
  let fetching = option.is_some(reading.fetcher)
  use <- bool.guard(reading.closing || fetching, reading)
  let self = reading.self
  let fetcher =
    start_fetcher(
      reading.connection,
      reading.topic,
      reading.partition,
      bytes_at_once(reading.consumer.backlog),
      fn(answer) { process.send(self, Answered(by: process.self(), answer:)) },
    )
  Reading(..reading, fetcher: Some(fetcher), ahead: reading.next)
}

fn bytes_at_once(backlog: Int) -> Int {
  int.clamp(backlog / 8, min: 65_536, max: 1_048_576)
}

fn fetch_more(reading: Reading) -> Reading {
  case reading.fetcher {
    None -> reading
    Some(fetcher) -> {
      let waits = reading.asked || over_backlog(reading)
      use <- bool.guard(waits, reading)
      fetch(fetcher, reading.ahead)
      Reading(..reading, asked: True)
    }
  }
}

fn over_backlog(reading: Reading) -> Bool {
  ledger.bytes(reading.ledger) + reading.queued > reading.consumer.backlog
}

fn size(message: Message) -> Int {
  list.fold(message.headers, 0, fn(sum, header) {
    sum + string.byte_size(header.0) + bit_array.byte_size(header.1)
  })
  + bit_array.byte_size(message.key)
  + bit_array.byte_size(message.body)
}

fn stop_fetching(reading: Reading) -> Reading {
  stop_fetcher(reading)
  Reading(..reading, fetcher: None, asked: False, queue: [], queued: 0)
}

fn stop_fetcher(reading: Reading) -> Nil {
  case reading.fetcher {
    Some(fetcher) -> stop_process(fetcher, stopping_ms)
    None -> Nil
  }
}

fn interrupted(reading: Reading, problem: Problem) -> Reading {
  use <- bool.guard(reading.closing, reading)
  let retry_ms = reading.retry_ms
  reading.consumer.on_event(Interrupted(
    topic: reading.topic,
    partition: reading.partition,
    problem:,
    retry_in_ms: retry_ms,
  ))
  process.send_after(reading.self, retry_ms, Begin)
  Reading(..reading, retry_ms: doubled(retry_ms, reading.consumer))
  |> stop_fetching
}

fn answered(reading: Reading, fetcher: Pid, answer: Answer) -> Reading {
  let stopped = reading.fetcher != Some(fetcher)
  use <- bool.guard(stopped, reading)
  let reading = Reading(..reading, asked: False)
  case answer {
    Fetched(next:, messages:) -> {
      case list.is_empty(reading.queue) {
        True -> process.send(reading.self, Work)
        False -> Nil
      }
      let bytes =
        list.fold(messages, 0, fn(sum, message) { sum + size(message) })
      Reading(
        ..reading,
        ahead: Some(next),
        queue: list.append(reading.queue, messages),
        queued: reading.queued + bytes,
      )
    }
    Gone -> {
      reading.consumer.on_event(Skipped(
        topic: reading.topic,
        partition: reading.partition,
        place: reading.ahead,
      ))
      Reading(..reading, ahead: None, next: None)
    }
    Failed(problem:) -> interrupted(reading, problem)
  }
}

fn work(reading: Reading) -> Reading {
  case reading.queue {
    [] -> reading
    [message, ..queue] -> {
      let reading =
        Reading(..reading, queue:, queued: reading.queued - size(message))
        |> hand_over(message)
      use <- bool.guard(list.is_empty(reading.queue), reading)
      process.send(reading.self, Work)
      reading
    }
  }
}

fn hand_over(reading: Reading, message: Message) -> Reading {
  let handed = case reading.next {
    Some(next) -> message.offset < next
    None -> False
  }
  use <- bool.guard(handed, reading)
  let with_it = ledger.hand_over(reading.ledger, message.offset, size(message))
  put_in_hand(reading.in_hand, ledger.unfinished(with_it))
  case exception.rescue(fn() { reading.consumer.on_message(message) }) {
    Error(exception) ->
      Reading(..reading, next: Some(message.offset))
      |> interrupted(HandlerCrashed(exception))
    Ok(next) -> {
      let reading =
        Reading(
          ..reading,
          next: Some(message.offset + 1),
          ledger: with_it,
          retry_ms: reading.consumer.retry_first_ms,
        )
      case next {
        Done -> is_done(reading, message.offset)
        Later -> reading
      }
    }
  }
}

fn is_done(reading: Reading, offset: Int) -> Reading {
  let #(ledger, moved_on) = ledger.finish(reading.ledger, offset)
  case moved_on {
    Ok(offset) ->
      process.send(
        reading.membership,
        MovedOn(reading.topic, reading.partition, offset),
      )
    Error(Nil) -> Nil
  }
  Reading(..reading, ledger:)
}

fn reader_exited(reading: Reading, exit: process.ExitMessage) -> Reading {
  use <- bool.lazy_guard(exit.pid == reading.parent, fn() {
    stop_fetcher(reading)
    end(exit.reason)
  })
  use <- bool.guard(Some(exit.pid) != reading.fetcher, reading)
  Reading(..reading, fetcher: None) |> interrupted(ended(exit.reason))
}
