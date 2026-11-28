# prague

Read Kafka topics in Gleam, as a member of a consumer group.

```toml
# gleam.toml
[dependencies]
prague = { git = "https://github.com/trainiac-hq/prague.git", ref = "master" }
```

```gleam
import gleam/erlang/process
import gleam/otp/static_supervisor as supervisor
import prague

pub fn consumer(name: process.Name(prague.Signal)) -> prague.Consumer {
  prague.consumer(
    name:,
    servers: [prague.Server("kafka.example.com", 9092)],
    login: prague.Plain(username: "me", password: "secret"),
    group: "departure-board",
    topics: ["trains"],
    on_message: store,
    on_event: log,
  )
}

fn store(message: prague.Message) -> prague.Next {
  let assert Ok(Nil) = database.insert(message.body)
  prague.Done
}

pub fn start() {
  supervisor.new(supervisor.OneForOne)
  |> supervisor.add(prague.supervised(consumer(process.new_name("trains"))))
  |> supervisor.start
}
```

## When a message is done

Kafka keeps a group's place in each partition. The place moves on past a message
only once it's done and every message before it in the partition is. So none is
lost, and one can come twice. What wasn't done comes again after a crash, a lost
connection or a rebalance, and so does what was done in the second before. None is
passed over either: what can't be read is news, and is asked for again.

To store messages in batches, say `Later`, and call `done` once they're stored:

```gleam
fn store(message: prague.Message) -> prague.Next {
  batcher.add(message.body, stored: fn() { prague.done(trains, message) })
  prague.Later
}
```

`trains` is the consumer's name. Messages can be done in any order and by any
process. While more of them than the `backlog` aren't, no more is read.

## Stopping

`prague.stop(trains)` reads no more, waits a few seconds for what's in hand to be
done, commits and leaves the group, whose other consumers then have its partitions
at once. Stopping its supervisor does the same.

## What goes wrong

`on_event` is told, with what's wrong as a value. The consumer tries again by
itself, later and later up to a minute, and nothing restarts:

- servers that can't be reached, or whose certificate isn't trusted
- a login they refuse
- a topic that isn't there, or a topic or a group the login may not use
- a partition that can't be read, or messages that aren't kept any more
- an `on_message` that crashes. It's handed the message again, and those after it
  in the partition wait.

## Under a supervisor

`supervised` is one child: a supervisor of the connection and, after it, of the
membership of the group, which has a process for each partition. All of it is
linked below yours. Whichever of them crashes, those that depend on it start again
from the group's place.

The only atoms it makes come from its name, so restarting makes none.

## Certificates

Servers prove who they are with certificates from the authorities the system
trusts, or from your own with `security(Tls(CertificateFile(path)))`. Their names
are checked against the host. A certificate for `*.example.com` is good for
`kafka.example.com`, which is what hosted Kafka has:
[RFC 6125, 6.4.3](https://www.rfc-editor.org/rfc/rfc6125#section-6.4.3) lets names
be like that, and Erlang does only when it's told to. No certificate is pinned, so
servers can have new ones.

## What it needs

It speaks Kafka's protocol, and joins groups, with
[brod](https://hex.pm/packages/brod) (Apache-2.0). One part of that, the checksum, is
native, so building it needs CMake, a C compiler and a C++ compiler:

| Where  | What to install                                |
| ------ | ---------------------------------------------- |
| macOS  | `xcode-select --install`, `brew install cmake` |
| Alpine | `apk add cmake make gcc g++ musl-dev`          |
| Debian | `apt-get install cmake make gcc g++`           |

Running it needs none of them. Batches may be compressed with gzip. What's compressed
in another way is news, and isn't passed over.

It logs in with a name and a password (SASL PLAIN), or not at all. It only reads.
When a topic gets more partitions, they're read from the next time the group shares
its partitions out, as when a consumer starts.

## Testing

`gleam test` runs the tests that need no broker. With
`scripts/with-kafka.sh` the others run too, against a Kafka in Docker: they kill
each of its processes, its connections and the broker, and check that no message is
lost and which come twice.
