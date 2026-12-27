# Wisp wire protocol

The contract between brokers, clients, and bindings. Everything here is
observable on the wire; internals (queues, threads, timeouts that only affect
one side) are out of scope. Source of truth for the encodings:
[common/wireframe.h](common/wireframe.h) and
[common/proto/broker.proto](common/proto/broker.proto).

## Transport and framing

Clients connect a ZeroMQ **DEALER** socket to the broker's **ROUTER** endpoint
(any ZeroMQ transport; the stock broker binds `tcp://127.0.0.1:5555` and
`ipc:///tmp/broker.sock` by default). The DEALER's ZeroMQ routing id is the client's
identity — set it to a unique, stable client id. ZeroMQ silently ignores a
second client whose id is already connected.

A message is one ZeroMQ multipart group of up to two application frames:

| Frame | Content |
|---|---|
| header | 1 format byte + encoded `broker.MessageHeader` (see below) |
| payload | opaque bytes; **omitted entirely** when the payload is empty |

On the ROUTER side ZeroMQ prepends the sender's identity frame; DEALER-side
traffic carries no identity frame. Frames beyond the payload are discarded.
Frames larger than **16 MiB** are rejected at the transport (`ZMQ_MAXMSGSIZE`);
both sides set this.

## Header frame

Byte 0 identifies the header encoding; the rest of the frame is that codec's
output. A receiver that does not recognize the format byte drops the message.

| Format byte | Encoding |
|---|---|
| `1` | serialized `broker.MessageHeader` (protobuf) — the default |
| `2` | reserved: fixed binary layout (experimental, `header-codec` branch) |

`broker.MessageHeader`:

```proto
message MessageHeader {
  string handler_key = 1;      // control key or application handler name
  string sender_id = 2;        // client id of the original sender
  string topic = 3;            // routing topic; "*" in a SUBSCRIBE = wildcard
  string origin_broker_id = 4; // stamped by the first broker; loop detection
  bytes  message_uuid = 5;     // stamped by the first broker; 16 raw UUIDv4 bytes
  string reply_topic = 6;      // request/reply: where to publish the answer
}
```

Senders leave `message_uuid` and `origin_broker_id` empty; the first broker to
route a message stamps both. Any non-empty `message_uuid` value is treated as
opaque for dedup, so its exact form is not part of the contract.

## Payload frame

The broker never parses the payload. The C++/binding client library uses these
conventions (a custom client may use anything):

- Protobuf messages travel packed in a `google.protobuf.Any`
  (`type.googleapis.com/<full.type.name>` type url), so receivers can verify
  the type before parsing.
- Strings and raw bytes travel as-is.
- Trivially-copyable structs travel as raw memory (same-ABI endpoints only).

## Session lifecycle

**Sessions.** A client leads with `__CONNECT__` — the first message it sends
on a fresh socket. The broker registers a CONNECT-first identity silently;
the client then sends whatever `__SUBSCRIBE__`s it wants. No reply is defined
for `__CONNECT__` itself; the first `__HEARTBEAT_ACK__` doubles as evidence
the broker is there.

When the broker receives a *non*-CONNECT message from an identity it does not
know, the sender believes in a session the broker has lost — the broker
restarted, or it timed the client out. The broker answers `__RESET__`: the
session is gone, re-send `__CONNECT__` and every `__SUBSCRIBE__`.
Re-subscribing is idempotent, so reacting to a spurious `__RESET__` is
harmless. Either way the triggering message is still **processed normally** —
a publish routes, a heartbeat is acknowledged; nothing is lost along with the
session.

**Liveness.** Clients send `__HEARTBEAT__` on an interval (default 3 s; keep
it under the broker's timeout) and the broker answers `__HEARTBEAT_ACK__`.
The broker forgets clients that have been silent for **10 s** (checked every
2 s); a forgotten client is treated as an unknown session on its next message
and drawn a `__RESET__` (see Sessions). Any received traffic counts as
liveness in both directions.

**Goodbye.** `__DISCONNECT__` removes the client's state immediately;
otherwise the zombie timeout cleans up.

**Broker identity.** A broker names itself in the `sender_id` of its own
control answers — `__HEARTBEAT_ACK__` and `__RESET__` — and nothing else does.
Since a client is only online once the broker has answered something, it knows
which `origin_broker_id` is its own before any routed message can reach it,
which is what lets it tell local traffic from what the mesh carried in (see
Subscription scope). An older broker leaves the field empty; a client must read
that as "unknown", not "remote".

## Control keys

The `__KEY__` handler-key namespace (any key starting with `__`) is
**reserved for the protocol**: the broker acts on the keys it knows and
**drops** any `__`-prefixed key it does not recognize, so control traffic can
never leak into subscribers. Applications must not use handler keys starting
with `__`. Sent by the client unless noted:

| Key | Meaning |
|---|---|
| `__CONNECT__` | session start — the first message on a fresh socket; harmless keep-alive thereafter |
| `__DISCONNECT__` | immediate goodbye |
| `__HEARTBEAT__` | liveness probe; broker answers `__HEARTBEAT_ACK__` |
| `__HEARTBEAT_ACK__` | broker → client answer |
| `__RESET__` | broker → client: your state is gone; send `__CONNECT__` and every `__SUBSCRIBE__` again |
| `__SUBSCRIBE__` | subscribe to `topic`; `topic = "*"` is the wildcard (every topic). Payload, when present, is the one-byte origin scope — see Subscription scope. An empty, over-long, or over-cap topic is rejected — see Subscription limits |
| `__UNSUBSCRIBE__` | remove one subscription |
| `__SET_CLUSTER__` | payload = new discovery cluster name (1–64 bytes, no `\|`); handled by the receiving broker only |
| `__SYS_STATS__` | broker → subscribers, every 1 s: payload is an Any-packed `broker.SystemStats` |
| `__INTEREST__` | broker → a broker that dialed it: the topics wanted on this side of the link — see Broker meshing |
| `__UNLINK__` | broker → a broker that dialed it: stop linking to me. Sent when leaving a cluster, so the peer stops at once instead of missing beacons until its timeout |

`SystemStats.connected_clients` is costly to build, so it is filled in only while
some client subscribes to `__SYS_STATS__`, and otherwise every 5 s for a tool on
the inspector tap. An empty list with a non-zero `clients_count` means it was
left out.

Stats are delivered only to clients that subscribed to `__SYS_STATS__`
*exactly* — wildcard subscribers do not receive them (this keeps per-broker
stats off the peer mesh). Brokers also never carry interest in the `__KEY__`
namespace across a link (see Broker meshing).

## Subscription limits

A subscription is broker state that lives until the subscribing client
disconnects or times out, so brokers bound how much of it one client can
create:

| Limit | Value |
|---|---|
| topic length in a `__SUBSCRIBE__` | 512 bytes |
| subscriptions per client | 10000 |

A `__SUBSCRIBE__` breaching either limit is **dropped silently** — no error is
returned, and the client will simply never receive that topic. Brokers count
the refusals in `SystemStats.total_rejected_subs`. Re-subscribing to a topic
already held is always accepted, so a client sitting at the cap still recovers
its full subscription set after a `__RESET__`.

## Subscription scope

A `__SUBSCRIBE__` may carry a payload frame of exactly one byte, a bitmask
naming which origins the subscriber wants:

| Value | Meaning |
|---|---|
| `1` | local — published by a client of the receiving broker |
| `2` | mesh — arrived across a peer link, whichever broker dialed it |
| `3` | both |

An **absent payload means both**, which is what every client sent before this
existed. So does a byte of `0`, or one whose extra bits a broker does not
recognize: an unreadable scope widens a subscription, never narrows it. A broker
that predates scopes ignores the payload and subscribes to everything, so
against one the reduction is simply not applied — a client asking for less is
sent more, never less.

The scope rides in the payload rather than in `MessageHeader` because it is
meaningful on one control key, while the header is parsed for every message a
broker routes; `__SET_CLUSTER__` carries its argument the same way.

A broker applies it twice. On delivery, a subscriber is skipped for messages
whose origin its scope excludes. And in the mesh: a topic **only** wanted
locally is never carried into the broker's interest set, so a peer link is not
asked for it at all (see Broker meshing) — including the wildcard, so a tool
watching one broker with a local-scoped `"*"` does not widen the mesh for as
long as it runs.

Scope is per (client, topic): a client wanting one topic two ways subscribes
with the union and tells the two apart itself.

## Routing

A non-control message is delivered, one copy per client, to every subscriber
of its exact `topic` plus every wildcard (`"*"`) subscriber — but never echoed
back to its local sender. Delivery is **best-effort**: there are no acks, no
retries, and a receiver that falls far enough behind loses messages. Ordering
is ZeroMQ's per-connection FIFO; there is no cross-client ordering guarantee.

**Request/reply** is a convention on top of pub/sub: the requester subscribes
to a freshly generated unique topic, sends its request with `reply_topic` set
to that topic, and the responder publishes its answer there. The broker is not
involved beyond normal routing.

## Broker meshing

Brokers link to each other over the same DEALER/ROUTER protocol: a peer link is
a client whose identity is `BrokerLink-`, the first 8 characters of its broker's
id, `-`, and a suffix. One link carries traffic both ways, whichever broker
dialed it.

**Interest.** Each end of a link tells the other which topics are wanted on its
side, and is sent only those. What a broker tells a peer covers its own clients'
subscriptions that accept mesh traffic (see Subscription scope) plus whatever its
*other* links asked for, so interest crosses the mesh one link at a time. What a
broker asked for is never told back to it: both ends compare the 8-character
broker id prefix, so that holds even when two brokers have dialed each other.

- **The dialing end** uses ordinary `__SUBSCRIBE__` and `__UNSUBSCRIBE__`: a
  link is a client, so what it subscribes to is what it is sent. Its payload is
  the scope byte followed by a **distance** byte.
- **The dialed end** sends `__INTEREST__`. Its payload is one kind byte, then
  entries of a distance byte, a big-endian 16-bit topic length, and the topic.
  Kind `S` is a snapshot: whatever it does not list is not wanted. Kind `A` adds
  to what was sent before. A snapshot is sent when a link starts its session,
  when topics stop being wanted, and every 5 s in case one was lost.

**Distance** is the number of links to the nearest subscriber: 1 for a client of
the broker sending it, otherwise one more than it was told. Meshes have loops, so
brokers can keep hearing from each other that a topic is wanted after its last
subscriber left; each pass raises the distance, and past **16** the topic is
dropped. The same limit means interest reaches at most 16 links. A topic becoming
wanted, or closer, is passed on at once; anything else is batched every 250 ms.
A topic nobody wants is therefore forgotten within a few seconds.

The `__KEY__` namespace is never propagated: it is not routed as application
traffic, and would pull each broker's `__SYS_STATS__` across the mesh. Past a
bounded number of topics (1000 in the stock build) a link asks for `"*"` instead
until the number has halved, so saturation costs efficiency, never correctness.

**Mixed versions.** A dialed broker that never sends `__INTEREST__` predates it
and is sent every message. Nor can its peers learn what it wants, so topics
wanted only there are not requested from further away on its behalf: a broker
that dials several such peers does not connect them to each other. A link whose
`__SUBSCRIBE__` has no distance byte counts as distance 1.

Forwarding is best-effort, like every other delivery: a link that falls behind —
or one that is down, and so never drains at all — has further messages dropped
rather than being allowed to slow the broker down. Those drops are counted in
`SystemStats.total_dropped`.

Loop protection: the stamped `message_uuid` is remembered by each broker
(roughly the last 10–20K ids) and repeats are dropped, so a message crosses
each broker once regardless of mesh shape.

Control keys are never relayed across the mesh as application traffic: a broker
does not forward `__`-prefixed keys to its peers, and a control key it receives
*back* over a link it dialed is dropped rather than re-routed — except
`__RESET__`, which prompts it to re-send its subscriptions, `__INTEREST__`, and
`__UNLINK__`. The two ends
of a link are not symmetric, though. Only the dialing broker sees its peer
through this "arrived over a link I dialed" path; the broker on the *dialed* end
has no such link object — its peer connected as an ordinary DEALER client, so it
runs normal session handling on that traffic (`__CONNECT__`, `__SUBSCRIBE__`,
`__HEARTBEAT__`, `__DISCONNECT__`), which is exactly what keeps the link alive. A
`__SET_CLUSTER__` is likewise acted on by whichever broker receives it directly,
just as it would be from any other client — it is never carried across a link.

## Discovery

Brokers find each other with UDP broadcast beacons on port **5670** (default),
sent every **1 s**:

```
WISP|1|<cluster>|<uuid>|<router_port>|<tap_port>
```

`1` is the beacon format version. `tap_port` is the broker's remote inspector
tap (see below), or `0` when it exposes none. Brokers ignore beacons from
other clusters and their own uuid; monitoring tools listen without filtering
so they can see every mesh.

A broker that only listens on its own machine neither beacons nor dials the
brokers it could hear.

Tools that consume beacons must **listen only, never transmit**: a broker that
hears a beacon treats the sender as a peer broker and may dial it. For each same-cluster pair, exactly one side
dials: the broker with the **smaller uuid** (string comparison) connects to
`tcp://<beacon sender ip>:<router_port>`. A dialed peer whose beacons stop
for **5 beacon intervals** (5 s) is dropped — a multiple of the interval, so a
peer is never dropped between two of its own beacons. A broker leaving a cluster
says so with `__UNLINK__` rather than letting its peers time it out, so this
bounds only how long a peer that vanished *without* a word lingers. Cluster names
must not contain `|` and fit within the
beacon's 512-byte read buffer.

A broker dials at most a bounded number of discovered peers (64 in the stock
build) and ignores further beacons once full, so an unauthenticated flood of
beacons cannot make it open links without limit. Peers added explicitly (not
via discovery) do not count against this.

A running broker leaves its mesh and joins another when it receives
`__SET_CLUSTER__`: beacons switch immediately and links *it* dialed drop at
once. The links dialed *by* old-mesh peers are ordinary client sessions it
cannot reach into, so it sends each of them an `__UNLINK__` and forgets them;
they stop flooding to it immediately, and the swap converges without waiting on
discovery. Until it returns to that cluster it ignores those links, apart from
acknowledging their heartbeats: answering one with `__RESET__` would have the
peer subscribe again. Once it is back, that `__RESET__` is what resumes them. A
link that sends `__CONNECT__` was dialed anew and is accepted at once. A peer too
old to know the key falls back to its beacon timeout, so a mixed mesh still
converges — just at the old pace.

## Inspector tap

The broker republishes every message it processes — control traffic included —
on a PUB socket at `ipc:///tmp/broker_inspector.sock` (overridable with
`WISP_INSPECTOR_SOCK`), as the same header + payload frames (no identity
frame).

Because ZeroMQ's `ipc://` bind unlinks and takes over an existing path rather
than failing, brokers sharing a tap path steal it from each other: all of them
bind successfully, but only the last one to start is reachable at the path.
Each broker on a host therefore needs its own tap endpoint.

A broker started with `--inspector-port N` binds the same PUB socket to
`tcp://*:N` as well and advertises `N` in its beacons, so a tool anywhere on
the network can find and attach to it. This is **off by default and has no
access control**: the tap carries every message including payloads, so binding
it to TCP makes all broker traffic readable by anyone who can reach the port.
The `ipc://` tap, restricted by filesystem permissions, is always available.

Either way this is plain ZeroMQ PUB/SUB,
not a Wisp session: attach a SUB socket and set an **empty ZeroMQ
subscription** (`ZMQ_SUBSCRIBE`, ""), which is ZeroMQ's own match-everything
prefix filter — Wisp's `*` wildcard topic plays no role here. The tap is
lossy by design: a slow inspector drops messages rather than slowing the
broker.

## Compatibility rules

- New `MessageHeader` fields are appended with fresh field numbers; receivers
  ignore unknown fields (protobuf semantics). Removing or renumbering fields
  is a breaking change.
- New header encodings take a fresh format byte; every previously shipped
  encoding stays decodable.
- New control keys follow the `__NAME__` shape. Brokers drop `__`-prefixed
  keys they do not recognize, so introducing a new control key is forward-safe
  on a mixed mesh: older brokers ignore it (the feature simply does not work
  there until they upgrade).
