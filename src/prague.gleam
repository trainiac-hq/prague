import exception
import gleam/bit_array
import gleam/bool
import gleam/dict.{type Dict}
import gleam/dynamic.{type Dynamic}
import gleam/erlang/atom
import gleam/erlang/process.{type Name, type Pid, type Subject}
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/otp/static_supervisor as supervisor
import gleam/otp/supervision
import gleam/result
import prague/internal/ledger.{type Ledger}
import prague/internal/otp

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
    login: case login {
      Nobody -> None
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

pub type Server {
  Server(host: String, port: Int)
}

pub type Login {
  Nobody
  Plain(username: String, password: String)
}

pub fn backlog(consumer: Consumer, bytes bytes: Int) -> Consumer {
  Consumer(..consumer, backlog: bytes)
}

pub fn security(consumer: Consumer, security: Security) -> Consumer {
  Consumer(..consumer, security:)
}

pub type Security {
  Tls(trust: Trust)
  Unencrypted
}

pub type Trust {
  SystemCertificates
  CertificateFile(path: String)
}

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

pub fn session_timeout(consumer: Consumer, milliseconds: Int) -> Consumer {
  Consumer(..consumer, session_ms: milliseconds)
}

pub type Message {
  Message(
    topic: String,
    partition: Int,
    offset: Int,
    at_ms: Option(Int),
    key: BitArray,
    headers: List(#(String, BitArray)),
    body: BitArray,
  )
}

pub type Next {
  Done
  Later
}

pub fn done(name: Name(Signal), message: Message) -> Nil {
  tell(name, Finished(message.topic, message.partition, message.offset))
}

fn tell(name: Name(signal), signal: signal) -> Nil {
  exception.rescue(fn() { process.send(process.named_subject(name), signal) })
  |> result.unwrap(Nil)
}

pub type Event {
  Connected
  Disconnected(problem: Problem, retry_in_ms: Int)
  Assigned(partitions: List(Partition))
  Revoked(unfinished: Int)
  Interrupted(topic: String, partition: Int, problem: Problem, retry_in_ms: Int)
  Skipped(topic: String, partition: Int, place: Option(Int))
}

pub type Partition {
  Partition(topic: String, number: Int, from: Option(Int))
}

pub type Problem {
  Unreachable(servers: List(#(Server, String)))
  LoginRefused(said: String)
  NoSuchTopic(topic: String)
  TopicForbidden(topic: String)
  GroupForbidden(group: String)
  Refused(code: String)
  Unreadable(why: String)
  HandlerCrashed(exception: exception.Exception)
  Lost(why: String)
}

pub type Stopped {
  Left(unfinished: Int)
  Abandoned(unfinished: Int)
  Crashed(reason: process.ExitReason)
  NotRunning
}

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

type Coordinating {
  KafkaAssigned(coordinator: Pid, generation: Int, partitions: List(Partition))
  KafkaRevoked(coordinator: Pid, from: From)
}

type From

@external(erlang, "prague_ffi", "coerce")
fn coordinating(message: Dynamic) -> Coordinating

@external(erlang, "prague_ffi", "answer")
fn answer(from: From) -> Nil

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

@external(erlang, "prague_fetcher", "start_link")
fn start_fetcher(
  connection: Connection,
  topic: String,
  partition: Int,
  at_once: Int,
) -> Pid

@external(erlang, "prague_fetcher", "fetch")
fn fetch(fetcher: Pid, from: Option(Int)) -> Nil

type Received {
  KafkaFetched(fetcher: Pid, next: Int, messages: List(Message))
  KafkaGone(fetcher: Pid)
  KafkaFailed(fetcher: Pid, problem: Problem)
}

@external(erlang, "prague_ffi", "coerce")
fn received(message: Dynamic) -> Received

@external(erlang, "prague_ffi", "stop")
fn stop_process(pid: Pid, within_ms: Int) -> Nil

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
    failures: Int,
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
      failures: 0,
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
    Connect -> look(link)
    Checked(checked) -> checked_link(Link(..link, checker: None), checked)
    Awaiting -> ready(Link(..link, awaited: True))
    Retire -> {
      stop_client(link)
      Link(..link, client: None, retired: True)
    }
    LinkExited(exit) -> link_exited(link, exit)
  }
}

fn look(link: Link) -> Link {
  let looking = option.is_some(link.checker)
  use <- bool.guard(looking || link.retired, link)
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

fn checked_link(link: Link, checked: Result(Nil, Problem)) -> Link {
  use <- bool.guard(link.retired, link)
  let started = {
    use Nil <- result.try(checked)
    start_client(client_name(link.consumer), link.connection)
    |> result.map_error(Lost)
  }
  case started {
    Error(problem) -> unreached(link, problem)
    Ok(client) -> {
      link.consumer.on_event(Connected)
      Link(..link, client: Some(client), failures: 0) |> ready
    }
  }
}

fn ready(link: Link) -> Link {
  use <- bool.guard(!link.awaited || option.is_none(link.client), link)
  tell(link.consumer.name, Ready)
  Link(..link, awaited: False)
}

fn unreached(link: Link, problem: Problem) -> Link {
  let failures = link.failures + 1
  let delay = retry_delay(link.consumer, failures)
  process.send_after(link.self, delay, Connect)
  link.consumer.on_event(Disconnected(problem, retry_in_ms: delay))
  Link(..link, failures:)
}

fn retry_delay(consumer: Consumer, failures: Int) -> Int {
  doubled(consumer.retry_first_ms, consumer.retry_longest_ms, failures)
}

fn doubled(delay: Int, longest: Int, failures: Int) -> Int {
  use <- bool.guard(failures <= 1 || delay >= longest, int.min(delay, longest))
  doubled(delay * 2, longest, failures - 1)
}

fn link_exited(link: Link, exit: process.ExitMessage) -> Link {
  use <- bool.lazy_guard(exit.pid == link.parent, fn() {
    stop_client(link)
    end(exit.reason)
  })
  use <- bool.lazy_guard(Some(exit.pid) == link.client, fn() {
    unreached(Link(..link, client: None), ended(exit.reason))
  })
  let found = Some(exit.pid) != link.checker
  use <- bool.guard(found || link.retired, link)
  unreached(Link(..link, checker: None), ended(exit.reason))
}

fn stop_client(link: Link) -> Nil {
  case link.client {
    Some(client) -> stop_process(client, stopping_ms)
    None -> Nil
  }
}

fn end(reason: process.ExitReason) -> anything {
  case reason {
    process.Normal -> otp.exit(otp.Shutdown)
    process.Killed -> otp.exit(process.Killed)
    process.Abnormal(reason:) -> otp.exit(reason)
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
    waits: Int,
    failures: Int,
    stopped: Bool,
  )
}

type Reader {
  Reader(pid: Pid, subject: Subject(ReaderSignal))
}

type Settling {
  Settling(wait: Int, unfinished: Int, answers: List(From), then: List(Then))
}

type Then {
  Leave(reply: Subject(Stopped))
  End(reason: process.ExitReason)
}

pub opaque type Signal {
  Join
  Ready
  Coordinating(Coordinating)
  Finished(topic: String, partition: Int, offset: Int)
  MovedOn(topic: String, partition: Int, offset: Int)
  Settled(topic: String, partition: Int, unfinished: Int)
  Overdue(wait: Int)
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
      waits: 0,
      failures: 0,
      stopped: False,
    ))
    |> actor.selecting(
      process.new_selector()
      |> process.select(self)
      |> process.select_trapped_exits(Exited)
      |> process.select_record(atom.create("kafka_assigned"), 3, told)
      |> process.select_record(atom.create("kafka_revoked"), 2, told),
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

fn told(message: Dynamic) -> Signal {
  Coordinating(coordinating(message))
}

fn handle(membership: Membership, signal: Signal) -> Membership {
  case signal {
    Join -> {
      tell(link_name(membership.consumer), Awaiting)
      membership
    }
    Ready -> join(membership)
    Coordinating(KafkaAssigned(coordinator:, generation:, partitions:)) -> {
      let left = membership.coordinator != Some(coordinator)
      use <- bool.guard(left, membership)
      assigned(membership, generation, partitions)
    }
    Coordinating(KafkaRevoked(coordinator:, from:)) -> {
      let left = membership.coordinator != Some(coordinator)
      use <- bool.lazy_guard(left, fn() {
        answer(from)
        membership
      })
      settle(membership, answers: [from], then: [])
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
    Settled(topic:, partition:, unfinished:) ->
      settled(membership, #(topic, partition), unfinished)
    Overdue(wait:) -> overdue(membership, wait)
    Stop(reply:) -> settle(membership, answers: [], then: [Leave(reply)])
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
    Error(why) -> out(membership, Lost(why))
  }
}

fn out(membership: Membership, problem: Problem) -> Membership {
  use <- bool.guard(membership.stopped, membership)
  let failures = membership.failures + 1
  let delay = retry_delay(membership.consumer, failures)
  process.send_after(membership.self, delay, Join)
  membership.consumer.on_event(Disconnected(problem, retry_in_ms: delay))
  Membership(..membership, failures:)
}

fn assigned(
  membership: Membership,
  generation: Int,
  partitions: List(Partition),
) -> Membership {
  membership.consumer.on_event(Assigned(partitions))
  let readers =
    list.map(partitions, fn(partition) {
      let assert Ok(started) = start_reader(membership, partition)
        as "prague: a reader didn't start"
      #(
        #(partition.topic, partition.number),
        Reader(pid: started.pid, subject: started.data),
      )
    })
  Membership(
    ..membership,
    generation:,
    readers: dict.from_list(readers),
    failures: 0,
  )
}

fn settle(
  membership: Membership,
  answers answers: List(From),
  then then: List(Then),
) -> Membership {
  let settling = case membership.settling {
    Some(settling) ->
      Settling(
        ..settling,
        answers: list.append(settling.answers, answers),
        then: list.append(settling.then, then),
      )
    None -> {
      let wait = membership.waits + 1
      list.each(dict.values(membership.readers), fn(reader) {
        process.send(reader.subject, Close)
      })
      process.send_after(membership.self, settle_ms + overdue_ms, Overdue(wait))
      Settling(wait:, unfinished: 0, answers:, then:)
    }
  }
  let membership =
    Membership(
      ..membership,
      waits: int.max(membership.waits, settling.wait),
      settling: Some(settling),
    )
  case dict.is_empty(membership.readers) {
    True -> finish(membership, settling)
    False -> membership
  }
}

fn settled(
  membership: Membership,
  reader: #(String, Int),
  unfinished: Int,
) -> Membership {
  let readers = dict.delete(membership.readers, reader)
  let membership = Membership(..membership, readers:)
  case membership.settling {
    None -> membership
    Some(settling) -> {
      let unfinished = settling.unfinished + unfinished
      let settling = Settling(..settling, unfinished:)
      case dict.is_empty(readers) {
        True -> all_settled(membership, settling)
        False -> Membership(..membership, settling: Some(settling))
      }
    }
  }
}

fn overdue(membership: Membership, wait: Int) -> Membership {
  case membership.settling {
    Some(settling) if settling.wait == wait -> {
      let late = stop_readers(membership, 0)
      all_settled(
        Membership(..membership, readers: dict.new()),
        Settling(..settling, unfinished: settling.unfinished + late),
      )
    }
    Some(settling) -> Membership(..membership, settling: Some(settling))
    None -> membership
  }
}

fn stop_readers(membership: Membership, within_ms: Int) -> Int {
  let readers = dict.values(membership.readers)
  list.each(readers, fn(reader) { stop_process(reader.pid, within_ms) })
  list.length(readers)
}

fn all_settled(membership: Membership, settling: Settling) -> Membership {
  membership.consumer.on_event(Revoked(settling.unfinished))
  finish(membership, settling)
}

fn finish(membership: Membership, settling: Settling) -> Membership {
  list.each(settling.answers, answer)
  let membership = Membership(..membership, settling: None)
  use membership, then <- list.fold(settling.then, membership)
  case then {
    Leave(reply:) -> {
      let #(membership, left) = leave_group(membership)
      process.send(reply, case left {
        True -> Left(settling.unfinished)
        False -> Abandoned(settling.unfinished)
      })
      tell(link_name(membership.consumer), Retire)
      Membership(..membership, stopped: True)
    }
    End(reason:) ->
      case membership.coordinator {
        Some(coordinator) ->
          case leave(coordinator, leaving_ms) {
            True | False -> end(reason)
          }
        None -> end(reason)
      }
  }
}

fn leave_group(membership: Membership) -> #(Membership, Bool) {
  case membership.coordinator {
    None -> #(membership, True)
    Some(coordinator) -> #(
      Membership(..membership, coordinator: None),
      leave(coordinator, leaving_ms),
    )
  }
}

fn exited(membership: Membership, exit: process.ExitMessage) -> Membership {
  use <- bool.lazy_guard(exit.pid == membership.parent, fn() {
    settle(membership, answers: [], then: [End(exit.reason)])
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
  let unfinished = stop_readers(membership, stopping_ms)
  let membership =
    Membership(..membership, coordinator: None, readers: dict.new())
  case membership.settling {
    Some(settling) ->
      all_settled(
        membership,
        Settling(..settling, unfinished: settling.unfinished + unfinished),
      )
    None -> membership
  }
  |> out(problem)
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
    failures: Int,
    closing: Bool,
    late: Bool,
  )
}

type ReaderSignal {
  Begin
  Came(Received)
  Work
  IsDone(offset: Int)
  Close
  TooLate
  ReaderExited(process.ExitMessage)
}

fn start_reader(
  membership: Membership,
  partition: Partition,
) -> actor.StartResult(Subject(ReaderSignal)) {
  let parent = process.self()
  let came = fn(message) { Came(received(message)) }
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
      failures: 0,
      closing: False,
      late: False,
    ))
    |> actor.selecting(
      process.new_selector()
      |> process.select(self)
      |> process.select_trapped_exits(ReaderExited)
      |> process.select_record(atom.create("kafka_fetched"), 3, came)
      |> process.select_record(atom.create("kafka_gone"), 1, came)
      |> process.select_record(atom.create("kafka_failed"), 2, came),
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
  let reading = read(reading, signal) |> ask
  let unfinished = ledger.unfinished(reading.ledger)
  let settled = reading.closing && { reading.late || unfinished == 0 }
  use <- bool.guard(!settled, actor.continue(reading))
  process.send(
    reading.membership,
    Settled(reading.topic, reading.partition, unfinished),
  )
  actor.stop()
}

fn read(reading: Reading, signal: ReaderSignal) -> Reading {
  case signal {
    Begin -> begin(reading)
    Came(message) -> came(reading, message)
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
  let fetcher =
    start_fetcher(
      reading.connection,
      reading.topic,
      reading.partition,
      at_once(reading.consumer.backlog),
    )
  Reading(..reading, fetcher: Some(fetcher), ahead: reading.next)
}

fn at_once(backlog: Int) -> Int {
  int.clamp(backlog / 8, min: 65_536, max: 1_048_576)
}

fn ask(reading: Reading) -> Reading {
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
  bit_array.byte_size(message.key) + bit_array.byte_size(message.body)
}

fn stop_fetching(reading: Reading) -> Reading {
  case reading.fetcher {
    Some(fetcher) -> stop_process(fetcher, stopping_ms)
    None -> Nil
  }
  Reading(..reading, fetcher: None, asked: False, queue: [], queued: 0)
}

fn interrupted(reading: Reading, problem: Problem) -> Reading {
  use <- bool.guard(reading.closing, reading)
  let failures = reading.failures + 1
  let delay = retry_delay(reading.consumer, failures)
  reading.consumer.on_event(Interrupted(
    topic: reading.topic,
    partition: reading.partition,
    problem:,
    retry_in_ms: delay,
  ))
  process.send_after(reading.self, delay, Begin)
  Reading(..reading, failures:) |> stop_fetching
}

fn came(reading: Reading, message: Received) -> Reading {
  let stopped = reading.fetcher != Some(message.fetcher)
  use <- bool.guard(stopped, reading)
  let reading = Reading(..reading, asked: False)
  case message {
    KafkaFetched(fetcher:, next:, messages:) -> {
      case list.is_empty(reading.queue) {
        True -> process.send(reading.self, Work)
        False -> Nil
      }
      let bytes =
        list.fold(messages, 0, fn(sum, message) { sum + size(message) })
      Reading(
        ..reading,
        fetcher: Some(fetcher),
        ahead: Some(next),
        queue: list.append(reading.queue, messages),
        queued: reading.queued + bytes,
      )
    }
    KafkaGone(fetcher:) -> {
      reading.consumer.on_event(Skipped(
        topic: reading.topic,
        partition: reading.partition,
        place: reading.ahead,
      ))
      Reading(..reading, fetcher: Some(fetcher), ahead: None, next: None)
    }
    KafkaFailed(fetcher:, problem:) ->
      Reading(..reading, fetcher: Some(fetcher)) |> interrupted(problem)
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
  let after = fn() {
    Reading(
      ..reading,
      next: Some(message.offset + 1),
      ledger: ledger.hand_over(reading.ledger, message.offset, size(message)),
      failures: 0,
    )
  }
  let before = Reading(..reading, next: Some(message.offset))
  case exception.rescue(fn() { reading.consumer.on_message(message) }) {
    Ok(Done) -> is_done(after(), message.offset)
    Ok(Later) -> after()
    Error(exception) -> interrupted(before, HandlerCrashed(exception))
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
    case reading.fetcher {
      Some(fetcher) -> stop_process(fetcher, stopping_ms)
      None -> Nil
    }
    end(exit.reason)
  })
  use <- bool.guard(Some(exit.pid) != reading.fetcher, reading)
  Reading(..reading, fetcher: None) |> interrupted(ended(exit.reason))
}
