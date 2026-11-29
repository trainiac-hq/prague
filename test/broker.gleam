import envoy
import gleam/bit_array
import gleam/bool
import gleam/erlang/atom
import gleam/erlang/process.{type Pid, type Selector, type Subject}
import gleam/int
import gleam/list
import gleam/otp/static_supervisor as supervisor
import gleam/otp/supervision
import gleam/string
import prague.{type Consumer, type Event, type Message, Consumer}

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

const patience_ms = 40_000

const an_hour_ms = 3_600_000

pub fn await(selector: Selector(a), what: String) -> a {
  let assert Ok(came) = process.selector_receive(selector, patience_ms)
    as { "waited for " <> what }
  came
}

pub fn receive(subject: Subject(a), what: String) -> a {
  process.new_selector() |> process.select(subject) |> await(what)
}

pub fn rest(subject: Subject(a)) -> List(a) {
  case process.receive(subject, 0) {
    Ok(one) -> [one, ..rest(subject)]
    Error(Nil) -> []
  }
}

pub fn meanwhile(run: fn() -> a) -> Selector(a) {
  let ran = process.new_subject()
  let helper = process.spawn_unlinked(fn() { process.send(ran, run()) })
  process.new_selector()
  |> process.select(ran)
  |> process.select_specific_monitor(process.monitor(helper), fn(down) {
    panic as { "it crashed: " <> string.inspect(down) }
  })
}

fn within(what: String, run: fn() -> a) -> a {
  meanwhile(run) |> await(what)
}

pub type Codec {
  Plain
  Gzip
  Zstd
}

pub type Written {
  Written(
    at_ms: Int,
    key: BitArray,
    headers: List(#(String, BitArray)),
    body: BitArray,
  )
}

@external(erlang, "prague_test_ffi", "create_topic")
fn create_topic_on(
  port: Int,
  topic: String,
  partitions: Int,
  settings: List(#(String, String)),
) -> Nil

@external(erlang, "prague_test_ffi", "prepare")
fn prepare_on(port: Int) -> Nil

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
  messages: List(Written),
  codec: Codec,
) -> Int

@external(erlang, "prague_test_ffi", "commits")
fn commits_on(
  port: Int,
  group: String,
  topic: String,
  wanted: List(#(Int, Int)),
) -> List(#(Int, Int))

@external(erlang, "prague_test_ffi", "members")
fn members_on(port: Int, group: String) -> List(String)

@external(erlang, "prague_test_ffi", "expel")
fn expel_on(port: Int, group: String, member: String) -> Nil

@external(erlang, "prague_test_ffi", "said")
fn said_by(container: String, lines: List(String)) -> Nil

@external(erlang, "prague_test_ffi", "shell")
fn shell(command: String) -> String

@external(erlang, "prague_test_ffi", "unique")
fn unique_number() -> String

@external(erlang, "prague_test_ffi", "quiet")
pub fn quiet() -> Nil

@external(erlang, "prague_test_ffi", "with_zstd")
pub fn with_zstd(run: fn() -> Nil) -> Nil

@external(erlang, "prague_test_ffi", "atoms")
pub fn atoms() -> Int

@external(erlang, "prague_test_ffi", "names_since")
pub fn names_since(atoms: Int) -> List(String)

@external(erlang, "erlang", "external_size")
pub fn size(done: fn() -> Nil) -> Int

pub fn prepare() -> Nil {
  use <- bool.guard(envoy.get("KAFKA_TEST_PORT") == Error(Nil), Nil)
  use broker <- with_broker
  within("the reader to be allowed", fn() { prepare_on(broker.port) })
  said(broker, ["Finished loading of metadata from __consumer_offsets-0"])
  create_topic(broker, unique("topic"), 1, [])
}

fn said(broker: Broker, lines: List(String)) -> Nil {
  use <- within("the broker to say " <> string.join(lines, " and "))
  said_by(broker.container, lines)
}

pub fn unique(prefix: String) -> String {
  prefix <> "-" <> unique_number()
}

pub fn topic(broker: Broker, partitions: Int) -> String {
  topic_with(broker, partitions, [])
}

pub fn topic_with(
  broker: Broker,
  partitions: Int,
  settings: List(#(String, String)),
) -> String {
  let topic = unique("topic")
  create_topic(broker, topic, partitions, settings)
  topic
}

pub fn create_topic(
  broker: Broker,
  topic: String,
  partitions: Int,
  settings: List(#(String, String)),
) -> Nil {
  within("topic " <> topic, fn() {
    create_topic_on(broker.port, topic, partitions, settings)
  })
  said(broker, loaded(topic, partitions))
}

fn loaded(topic: String, partitions: Int) -> List(String) {
  list.repeat(topic, partitions)
  |> list.index_map(fn(topic, partition) {
    "Log loaded for partition " <> topic <> "-" <> int.to_string(partition)
  })
}

pub fn group() -> String {
  unique("group")
}

pub fn write(
  broker: Broker,
  topic: String,
  partition: Int,
  bodies: List(String),
) -> Int {
  list.map(bodies, fn(body) {
    Written(at_ms: 0, key: <<>>, headers: [], body: <<body:utf8>>)
  })
  |> write_with(broker, topic, partition, _, Plain)
}

pub fn write_with(
  broker: Broker,
  topic: String,
  partition: Int,
  messages: List(Written),
  codec: Codec,
) -> Int {
  use <- within("a write to " <> topic)
  produce_on(broker.port, topic, partition, messages, codec)
}

pub fn delete_before(
  broker: Broker,
  topic: String,
  partition: Int,
  offset: Int,
) -> Nil {
  use <- within("messages of " <> topic <> " to be deleted")
  delete_records_on(broker.port, topic, partition, offset)
}

pub fn commits(
  broker: Broker,
  group: String,
  topic: String,
  wanted: List(#(Int, Int)),
) -> List(#(Int, Int)) {
  use <- within(group <> " to be at " <> string.inspect(wanted))
  commits_on(broker.port, group, topic, wanted)
}

pub fn placed(
  broker: Broker,
  group: String,
  topic: String,
  places: List(#(Int, Int)),
) -> Nil {
  let commits = commits(broker, group, topic, places)
  assert list.length(commits) >= list.length(places)
}

pub fn members(broker: Broker, group: String) -> List(String) {
  use <- within("the members of " <> group)
  members_on(broker.port, group)
}

pub fn expel(broker: Broker, group: String, member: String) -> Nil {
  use <- within(member <> " to be out of " <> group)
  expel_on(broker.port, group, member)
}

pub fn left(broker: Broker, group: String, member: String) -> Nil {
  said(broker, [
    "[Group "
    <> group
    <> "] Member "
    <> member
    <> " has left group through explicit `LeaveGroup` request",
  ])
}

pub fn restart(broker: Broker, topic: String, partitions: Int) -> Nil {
  let command = "docker restart -t 1 " <> broker.container
  assert within(command, fn() { shell(command) }) == broker.container <> "\n"
  said(broker, [
    "Kafka Server started",
    "Finished loading of metadata from __consumer_offsets-0",
    ..loaded(topic, partitions)
  ])
}

pub type Timer {
  Timer(ms: Int, ring: fn() -> Nil)
}

pub type Inbox {
  Inbox(
    name: process.Name(prague.Signal),
    messages: Subject(Message),
    dones: Subject(fn() -> Nil),
    connection: Subject(Event),
    group: Subject(Event),
    reading: Subject(Event),
    timers: Subject(Timer),
  )
}

pub fn inbox() -> Inbox {
  Inbox(
    name: process.new_name("test_consumer"),
    messages: process.new_subject(),
    dones: process.new_subject(),
    connection: process.new_subject(),
    group: process.new_subject(),
    reading: process.new_subject(),
    timers: process.new_subject(),
  )
}

pub fn hear(inbox: Inbox, event: Event) -> Nil {
  case event {
    prague.Connected | prague.Disconnected(..) ->
      process.send(inbox.connection, event)
    prague.Assigned(..) | prague.Released(..) ->
      process.send(inbox.group, event)
    prague.Interrupted(..) | prague.Skipped(..) ->
      process.send(inbox.reading, event)
  }
}

pub fn next(events: Subject(Event), kind: String) -> Event {
  receive(events, kind)
}

pub fn timer(inbox: Inbox, ms: Int) -> Timer {
  let asked = receive(inbox.timers, "a timer of " <> int.to_string(ms) <> " ms")
  case asked.ms == ms {
    True -> asked
    False -> timer(inbox, ms)
  }
}

pub fn asked(inbox: Inbox, ms: Int) -> Nil {
  assert timer(inbox, ms).ms == ms
}

pub fn ring(inbox: Inbox, ms: Int) -> Nil {
  let timer = timer(inbox, ms)
  timer.ring()
}

pub fn consumer(
  broker: Broker,
  inbox: Inbox,
  group: String,
  topics: List(String),
) -> Consumer {
  Consumer(
    name: inbox.name,
    servers: [prague.Server("localhost", broker.port)],
    login: prague.Plain(fn() { #("reader", "reader") }),
    security: prague.Unencrypted,
    group:,
    topics:,
    backlog_bytes: 8_000_000,
    on_message: fn(message) {
      process.send(inbox.messages, message)
      prague.Done
    },
    on_event: hear(inbox, _),
  )
}

pub fn handling(
  broker: Broker,
  inbox: Inbox,
  group: String,
  topics: List(String),
  on_message: fn(Message) -> prague.Next,
) -> Consumer {
  Consumer(..consumer(broker, inbox, group, topics), on_message:)
}

pub fn logged_in(
  broker: Broker,
  inbox: Inbox,
  name: String,
  password: String,
  group: String,
  topic: String,
) -> Consumer {
  Consumer(
    ..consumer(broker, inbox, group, [topic]),
    login: prague.Plain(fn() { #(name, password) }),
  )
}

pub fn over_tls(
  broker: Broker,
  inbox: Inbox,
  group: String,
  topic: String,
  host: String,
  trust: prague.Trust,
) -> Consumer {
  Consumer(
    ..consumer(broker, inbox, group, [topic]),
    servers: [prague.Server(host, broker.tls_port)],
    security: prague.Tls(trust),
  )
}

pub fn start(inbox: Inbox, consumer: Consumer) -> Pid {
  let after = fn(ms, ring) { process.send(inbox.timers, Timer(ms, ring)) }
  prague.supervised_with(consumer, after, stop_within_ms: an_hour_ms)
  |> start_child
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

pub fn ending(pid: Pid) -> Selector(process.ExitReason) {
  let monitor = process.monitor(pid)
  process.new_selector()
  |> process.select_specific_monitor(monitor, fn(down) { down.reason })
}

pub fn kill(pids: List(Pid)) -> Nil {
  let endings = list.map(pids, ending)
  list.each(pids, process.kill)
  list.each(endings, await(_, "it to be killed"))
}

pub fn stopping(root: Pid) -> Selector(process.ExitReason) {
  let ending = ending(root)
  process.unlink(root)
  process.send_abnormal_exit(root, atom.create("shutdown"))
  ending
}

pub fn stopped(stopping: Selector(process.ExitReason)) -> Nil {
  assert await(stopping, "the tree to stop")
    == process.Abnormal(atom.to_dynamic(atom.create("shutdown")))
}

pub fn stop_tree(root: Pid) -> Nil {
  stopped(stopping(root))
}

pub fn bodies(inbox: Inbox, count: Int) -> List(String) {
  list.map(messages(inbox, count), body)
}

pub fn body(message: Message) -> String {
  let assert Ok(text) = bit_array.to_string(message.body)
  text
}

pub fn messages(inbox: Inbox, count: Int) -> List(Message) {
  take(inbox.messages, count, "a message")
}

pub fn dones(inbox: Inbox, count: Int) -> List(fn() -> Nil) {
  take(inbox.dones, count, "a done")
}

fn take(subject: Subject(a), count: Int, what: String) -> List(a) {
  case count {
    0 -> []
    more -> {
      let one = receive(subject, what)
      [one, ..take(subject, more - 1, what)]
    }
  }
}

pub fn finish(inbox: Inbox, count: Int) -> Nil {
  case count {
    0 -> Nil
    more -> {
      let done = receive(inbox.dones, "a done")
      done()
      finish(inbox, more - 1)
    }
  }
}

pub type Counter

@external(erlang, "prague_test_ffi", "counter")
pub fn counter() -> Counter

@external(erlang, "prague_test_ffi", "counted")
pub fn count(counter: Counter) -> Int

@external(erlang, "prague_ffi", "derived")
pub fn derived(
  name: process.Name(prague.Signal),
  suffix: String,
) -> process.Name(message)

pub fn named(inbox: Inbox, suffix: String) -> Pid {
  let assert Ok(pid) = process.named(derived(inbox.name, suffix))
  pid
}

pub fn membership(inbox: Inbox) -> Pid {
  named(inbox, "")
}

@external(erlang, "prague_test_ffi", "coordinator_of")
pub fn coordinator_of(membership: Pid) -> Pid

@external(erlang, "prague_test_ffi", "readers_of")
pub fn readers_of(membership: Pid) -> List(Pid)

@external(erlang, "prague_test_ffi", "fetcher_of")
pub fn fetcher_of(reader: Pid) -> Pid

@external(erlang, "prague_test_ffi", "connections_below")
pub fn connections_below(membership: Pid) -> List(Pid)

@external(erlang, "prague_test_ffi", "commit")
fn commit_of(membership: Pid) -> Nil

pub fn commit(inbox: Inbox) -> Nil {
  use <- within("what is done to be committed")
  commit_of(membership(inbox))
}

@external(erlang, "prague_test_ffi", "suspend")
pub fn suspend(pid: Pid) -> Nil

@external(erlang, "prague_test_ffi", "watch")
pub fn watch(watcher: Pid) -> Nil

@external(erlang, "prague_test_ffi", "fetches")
pub fn fetches() -> List(Int)
