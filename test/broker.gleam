import envoy
import exception
import gleam/bit_array
import gleam/bool
import gleam/erlang/process.{type Pid, type Subject}
import gleam/int
import gleam/list
import gleam/otp/static_supervisor as supervisor
import gleam/otp/supervision
import gleam/string
import prague.{type Consumer, type Event, type Message}
import prague/internal/pace.{Pace}

pub type Broker {
  Broker(port: Int, tls_port: Int, authority: String, container: String)
}

pub fn with_broker(run: fn(Broker) -> Nil) -> Nil {
  let assert Ok(port) = int.parse(setting("KAFKA_TEST_PORT"))
  let assert Ok(tls_port) = int.parse(setting("KAFKA_TEST_TLS_PORT"))
  run(Broker(
    port:,
    tls_port:,
    authority: setting("KAFKA_TEST_AUTHORITY"),
    container: setting("KAFKA_TEST_CONTAINER"),
  ))
}

fn setting(name: String) -> String {
  let assert Ok(value) = envoy.get(name)
    as "There's no Kafka to test with: run scripts/with-kafka.sh"
  value
}

pub type Kind {
  Topic
  Group
}

pub type Codec {
  Plain
  Gzip
  Zstd
}

@external(erlang, "prague_test_ffi", "create_topic")
fn create_topic_on(
  port: Int,
  topic: String,
  partitions: Int,
  settings: List(#(String, String)),
) -> Nil

@external(erlang, "prague_test_ffi", "allow")
fn allow_on(port: Int, user: String, kind: Kind, name: String) -> Nil

@external(erlang, "prague_test_ffi", "delete_records")
fn delete_records_on(
  port: Int,
  topic: String,
  partition: Int,
  before: Int,
) -> Nil

@external(erlang, "prague_test_ffi", "produce")
fn produce_on(
  port: Int,
  topic: String,
  partition: Int,
  messages: List(#(BitArray, List(#(String, BitArray)), BitArray)),
  codec: Codec,
) -> Int

@external(erlang, "prague_test_ffi", "committed")
fn committed_on(port: Int, group: String) -> List(#(String, Int, Int))

@external(erlang, "prague_test_ffi", "members")
fn members_on(port: Int, group: String) -> Int

@external(erlang, "prague_test_ffi", "system_time_ms")
pub fn now_ms() -> Int

@external(erlang, "prague_test_ffi", "stop_tree")
pub fn stop_tree(pid: Pid) -> String

@external(erlang, "prague_test_ffi", "kill")
pub fn kill(pid: Pid) -> Nil

@external(erlang, "prague_test_ffi", "atoms")
pub fn atoms() -> Int

@external(erlang, "erlang", "external_size")
pub fn size(done: fn() -> Nil) -> Int

@external(erlang, "prague_test_ffi", "named")
fn find_named(name: process.Name(message), suffix: String) -> Result(Pid, Nil)

pub fn named(name: process.Name(message), suffix: String) -> Pid {
  named_by(name, suffix, now_ms() + 10_000)
}

fn named_by(name: process.Name(message), suffix: String, until: Int) -> Pid {
  case find_named(name, suffix) {
    Ok(pid) -> pid
    Error(Nil) -> {
      assert now_ms() < until as { "nobody is called " <> suffix }
      process.sleep(20)
      named_by(name, suffix, until)
    }
  }
}

@external(erlang, "prague_test_ffi", "coordinator_of")
pub fn coordinator_of(membership: Pid) -> Result(Pid, Nil)

@external(erlang, "prague_test_ffi", "readers_of")
pub fn readers_of(membership: Pid) -> List(Pid)

@external(erlang, "prague_test_ffi", "fetcher_of")
pub fn fetcher_of(reader: Pid) -> Result(Pid, Nil)

@external(erlang, "prague_test_ffi", "connections_below")
pub fn connections_below(membership: Pid) -> List(Pid)

pub fn paused(broker: Broker, run: fn() -> Nil) -> Nil {
  let said = shell("docker pause " <> broker.container)
  assert said == broker.container <> "\n"
  let ran = exception.rescue(run)
  let said = shell("docker unpause " <> broker.container)
  assert said == broker.container <> "\n"
  await_up(broker.port)
  assert ran == Ok(Nil)
}

@external(erlang, "prague_test_ffi", "await_up")
fn await_up(port: Int) -> Nil

@external(erlang, "prague_test_ffi", "with_zstd")
pub fn with_zstd(run: fn() -> Nil) -> Nil

pub fn restart(broker: Broker) -> String {
  let stopped = shell("docker stop -t 5 " <> broker.container)
  process.sleep(2000)
  let started = shell("docker start " <> broker.container)
  await_up(broker.port)
  [stopped, started]
  |> list.filter(fn(said) { said != broker.container <> "\n" })
  |> string.concat
}

@external(erlang, "prague_test_ffi", "shell")
pub fn shell(command: String) -> String

@external(erlang, "prague_test_ffi", "quiet")
pub fn quiet() -> Nil

pub fn unique(prefix: String) -> String {
  prefix <> "-" <> int.to_string(now_ms()) <> int.to_string(int.random(9999))
}

pub fn topic(broker: Broker, partitions: Int) -> String {
  let topic = unique("topic")
  create_topic_on(broker.port, topic, partitions, [])
  allow_on(broker.port, "reader", Topic, topic)
  topic
}

pub fn topic_for(broker: Broker, partitions: Int, bytes: String) -> String {
  let topic = unique("topic")
  create_topic_on(broker.port, topic, partitions, [
    #("max.message.bytes", bytes),
  ])
  allow_on(broker.port, "reader", Topic, topic)
  topic
}

pub fn create_topic(broker: Broker, topic: String, partitions: Int) -> Nil {
  create_topic_on(broker.port, topic, partitions, [])
}

pub fn group(broker: Broker) -> String {
  let group = unique("group")
  allow_on(broker.port, "reader", Group, group)
  group
}

pub fn write(
  broker: Broker,
  topic: String,
  partition: Int,
  bodies: List(String),
) -> Int {
  let messages = list.map(bodies, fn(body) { #(<<>>, [], <<body:utf8>>) })
  produce_on(broker.port, topic, partition, messages, Plain)
}

pub fn write_with(
  broker: Broker,
  topic: String,
  partition: Int,
  messages: List(#(BitArray, List(#(String, BitArray)), BitArray)),
  codec: Codec,
) -> Int {
  produce_on(broker.port, topic, partition, messages, codec)
}

pub fn delete_before(
  broker: Broker,
  topic: String,
  partition: Int,
  offset: Int,
) -> Nil {
  delete_records_on(broker.port, topic, partition, offset)
}

pub fn places(
  broker: Broker,
  group: String,
  topic: String,
  wanted: List(#(Int, Int)),
) -> List(#(Int, Int)) {
  places_by(broker, group, topic, wanted, now_ms() + 10_000)
}

fn places_by(
  broker: Broker,
  group: String,
  topic: String,
  wanted: List(#(Int, Int)),
  until: Int,
) -> List(#(Int, Int)) {
  let found =
    committed_on(broker.port, group)
    |> list.filter_map(fn(each) {
      case each.0 == topic {
        True -> Ok(#(each.1, each.2))
        False -> Error(Nil)
      }
    })
  case found == wanted || now_ms() > until {
    True -> found
    False -> {
      process.sleep(200)
      places_by(broker, group, topic, wanted, until)
    }
  }
}

pub fn members(broker: Broker, group: String) -> Int {
  members_on(broker.port, group)
}

pub type Inbox {
  Inbox(
    name: process.Name(prague.Signal),
    messages: Subject(Message),
    dones: Subject(fn() -> Nil),
    events: Subject(Event),
  )
}

pub fn inbox() -> Inbox {
  Inbox(
    name: process.new_name("test_consumer"),
    messages: process.new_subject(),
    dones: process.new_subject(),
    events: process.new_subject(),
  )
}

pub fn consumer(
  broker: Broker,
  inbox: Inbox,
  group: String,
  topics: List(String),
) -> Consumer {
  handling(broker, inbox, group, topics, deliver(inbox))
}

fn deliver(inbox: Inbox) -> fn(Message) -> prague.Next {
  fn(message) {
    process.send(inbox.messages, message)
    prague.Done
  }
}

pub fn handling(
  broker: Broker,
  inbox: Inbox,
  group: String,
  topics: List(String),
  on_message: fn(Message) -> prague.Next,
) -> Consumer {
  let server = prague.Server("localhost", broker.port)
  reading(inbox, server, "reader", "reader", group, topics, on_message)
  |> prague.security(prague.Unencrypted)
}

pub fn logged_in(
  broker: Broker,
  inbox: Inbox,
  username: String,
  password: String,
  group: String,
  topic: String,
) -> Consumer {
  let server = prague.Server("localhost", broker.port)
  reading(inbox, server, username, password, group, [topic], deliver(inbox))
  |> prague.security(prague.Unencrypted)
}

pub fn over_tls(
  broker: Broker,
  inbox: Inbox,
  group: String,
  topic: String,
  host: String,
  trust: prague.Trust,
) -> Consumer {
  let server = prague.Server(host, broker.tls_port)
  reading(inbox, server, "reader", "reader", group, [topic], deliver(inbox))
  |> prague.security(prague.Tls(trust))
}

fn reading(
  inbox: Inbox,
  server: prague.Server,
  username: String,
  password: String,
  group: String,
  topics: List(String),
  on_message: fn(Message) -> prague.Next,
) -> Consumer {
  prague.consumer(
    name: inbox.name,
    servers: [server],
    login: prague.Plain(username:, password:),
    group:,
    topics:,
    on_message:,
    on_event: process.send(inbox.events, _),
  )
}

const quick =
  Pace(retry_first_ms: 100, retry_longest_ms: 1000, session_seconds: 3)

pub fn start(consumer: Consumer) -> Pid {
  start_child(prague.supervised_at(consumer, quick))
}

pub fn start_as_usual(consumer: Consumer) -> Pid {
  start_child(prague.supervised(consumer))
}

fn start_child(
  child: supervision.ChildSpecification(supervisor.Supervisor),
) -> Pid {
  let assert Ok(root) =
    supervisor.new(supervisor.OneForOne)
    |> supervisor.add(child)
    |> supervisor.start
  root.pid
}

pub fn bodies(inbox: Inbox, count: Int) -> List(String) {
  list.map(messages(inbox, count), body)
}

pub fn body(message: Message) -> String {
  let assert Ok(text) = bit_array.to_string(message.body)
  text
}

pub fn messages(inbox: Inbox, count: Int) -> List(Message) {
  take(inbox.messages, count)
}

pub fn dones(inbox: Inbox, count: Int) -> List(fn() -> Nil) {
  take(inbox.dones, count)
}

fn take(subject: Subject(a), count: Int) -> List(a) {
  case count {
    0 -> []
    more ->
      case process.receive(subject, 20_000) {
        Ok(one) -> [one, ..take(subject, more - 1)]
        Error(Nil) -> []
      }
  }
}

pub fn finish(inbox: Inbox, count: Int) -> Int {
  case count {
    0 -> 0
    more ->
      case process.receive(inbox.dones, 20_000) {
        Ok(done) -> {
          done()
          1 + finish(inbox, more - 1)
        }
        Error(Nil) -> 0
      }
  }
}

pub fn bodies_now(inbox: Inbox) -> List(String) {
  list.map(messages_until_quiet(inbox, 500), body)
}

pub fn messages_until_quiet(inbox: Inbox, quiet_ms: Int) -> List(Message) {
  case process.receive(inbox.messages, quiet_ms) {
    Ok(message) -> [message, ..messages_until_quiet(inbox, quiet_ms)]
    Error(Nil) -> []
  }
}

pub fn messages_until(
  inbox: Inbox,
  enough: fn(List(Message)) -> Bool,
) -> List(Message) {
  gather(inbox, enough, now_ms() + 30_000, [])
}

fn gather(
  inbox: Inbox,
  enough: fn(List(Message)) -> Bool,
  until: Int,
  so_far: List(Message),
) -> List(Message) {
  use <- bool.guard(enough(so_far), list.reverse(so_far))
  case process.receive(inbox.messages, int.max(until - now_ms(), 0)) {
    Ok(message) -> gather(inbox, enough, until, [message, ..so_far])
    Error(Nil) -> list.reverse(so_far)
  }
}

pub type Counter

@external(erlang, "prague_test_ffi", "counter")
pub fn counter() -> Counter

@external(erlang, "prague_test_ffi", "counted")
pub fn count(counter: Counter) -> Int

pub fn nothing_more(inbox: Inbox, for_ms: Int) -> Bool {
  process.receive(inbox.messages, for_ms) == Error(Nil)
}

pub fn next(inbox: Inbox, kind: String) -> Event {
  next_by(inbox, kind, now_ms() + 20_000, [])
}

fn next_by(
  inbox: Inbox,
  kind: String,
  until: Int,
  passed: List(Event),
) -> Event {
  case process.receive(inbox.events, int.max(until - now_ms(), 0)) {
    Error(Nil) ->
      panic as {
        "no " <> kind <> ", only " <> string.inspect(list.reverse(passed))
      }
    Ok(event) ->
      case string.starts_with(string.inspect(event), kind) {
        True -> event
        False -> next_by(inbox, kind, until, [event, ..passed])
      }
  }
}

pub fn events(inbox: Inbox) -> List(Event) {
  case process.receive(inbox.events, 0) {
    Ok(event) -> [event, ..events(inbox)]
    Error(Nil) -> []
  }
}
